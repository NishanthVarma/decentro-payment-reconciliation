# Payment Reconciliation Pipeline — Decentro Assignment

An event-driven data pipeline that reconciles the internal transaction ledger against bank settlement reports and UPI/NPCI response logs, orchestrated via Airflow on a 15-minute schedule, with dead-letter handling for malformed records and idempotent reprocessing at the Silver tier.

---

## Part 1: Design & Architecture

### Data sources

| Source | File | Represents |
|---|---|---|
| Internal transaction ledger | `raw/transactions.csv` | Batch extract from PostgreSQL/MySQL |
| Bank settlement report | `raw/settlements.csv` | Daily batch file from S3/GCS |
| UPI/NPCI response log | `raw/upi_responses.json` | Read as a static JSON file in this build. In production this source would be a Kafka topic/webhook consumer — that integration isn't implemented here; the file is a stand-in for what a Kafka consumer would land. |

### Requirements addressed

- **Near-real-time latency**: the Airflow DAG (`decentro_payment_reconciliation`) runs on a `*/15 * * * *` schedule with 3 sequential tasks (Bronze → Silver → Gold), each with 2 retries and a 1-minute retry delay.
- **Idempotent processing**: Silver-tier views deduplicate on `txn_id` using `QUALIFY ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY <timestamp col> DESC) = 1` — `timestamp` for transactions/UPI, `settlement_date` for settlements. Combined with Bronze and Gold both being `CREATE OR REPLACE TABLE` (full rebuild every run, not an incremental merge), re-running the pipeline over the same raw inputs produces an identical Gold table rather than duplicate or double-counted rows.
- **Data quality checks**: rows with `amount < 0` (transactions) or `settled_amount < 0` (settlements) are routed to `dlq_schema_violations.csv` instead of failing the run. Separately, rows with a null `txn_id` are silently excluded from the Silver views (filtered, not logged to the DLQ) — worth noting as a current limitation, not something the DLQ currently catches.
- **Auditability**: every Bronze record is stamped with `_source_system`, `_ingestion_timestamp`, and `_pipeline_version` (currently `"1.0.0"`) at ingestion, giving lineage back to source and pipeline version for any row.

### Architecture

```text
┌────────────────────────────────────────────────────────────────────────────────┐
│ 1. RAW INGESTION                                                               │
│    raw/transactions.csv     raw/settlements.csv     raw/upi_responses.json     │
└───────────────────────────────────────┬────────────────────────────────────────┘
                                        │
                                        ▼
┌────────────────────────────────────────────────────────────────────────────────┐
│ 2. BRONZE LAYER (Data Lake Ingestion)                                          │
│    ingest_to_bronze_lake()                                                     │
│    └─► Attaches: _source_system | _ingestion_timestamp | _pipeline_version     │
│                                                                                │
│    Output Files:                                                               │
│    ├── data_lake/bronze_transactions.parquet                                   │
│    ├── data_lake/bronze_settlements.parquet                                    │
│    └── data_lake/bronze_upi.parquet                                            │
└───────────────────────────────────────┬────────────────────────────────────────┘
                                        │
                                        ▼
┌────────────────────────────────────────────────────────────────────────────────┐
│ 3. SILVER LAYER (Data Quality, DLQ & Staging)                                  │
│    process_silver_and_dlq()                                                    │
│    ├── Schema Violations (Negative amounts) ──► output/dlq_schema_violations.csv│
│    └── Deduplicated Staging Views (QUALIFY ROW_NUMBER OVER txn_id)             │
│        ├── silver_transactions                                                 │
│        ├── silver_settlements                                                  │
│        └── silver_upi                                                          │
└───────────────────────────────────────┬────────────────────────────────────────┘
                                        │
                                        ▼
┌────────────────────────────────────────────────────────────────────────────────┐
│ 4. GOLD LAYER (Reconciliation & Serving Warehouse)                             │
│    reconcile_and_serve_gold()                                                  │
│    └─► LEFT JOIN: silver_transactions ──► silver_settlements ──► silver_upi    │
│                                                                                │
│    Persistent Artifacts:                                                       │
│    ├── output/reconciled_transactions.parquet                                  │
│    ├── output/reconciled_transactions.csv                                      │
│    └── output/warehouse.duckdb (Stores gold tables & analytical views)         │
└───────────────────────────────────────┬────────────────────────────────────────┘
                                        │
                                        ▼
┌────────────────────────────────────────────────────────────────────────────────┐
│ 5. ORCHESTRATION & INFRASTRUCTURE                                              │
│    Airflow DAG (3 PythonOperator Tasks):                                       │
│    ingest_to_bronze_lake -> process_silver_and_dlq -> reconcile_and_serve_gold │
│                                                                                │
│    Deployment & Schedule:                                                      │
│    ├── Stack: Docker (Postgres DB + Airflow Webserver + Scheduler)             │
│    ├── Executor: LocalExecutor                                                 │
│    └── Schedule: */15 * * * * (Runs every 15 minutes)                          │
└────────────────────────────────────────────────────────────────────────────────┘
```

**Failure handling**: negative-amount records are isolated to the DLQ rather than aborting the batch. Airflow's per-task retries (2 retries, 1-minute delay) handle transient failures at each of the three DAG nodes independently — if `reconcile_and_serve_gold` fails, Bronze and Silver output from that run are retained and the task simply retries.

**Auditability**: lineage columns are stamped once at Bronze and don't currently propagate into `gold_reconciled_transactions` — Gold carries `ingestion_timestamp` (a fresh `CURRENT_TIMESTAMP` at reconciliation time) but not `_source_system` or `_pipeline_version`. Full lineage-per-row is traceable by joining back to Bronze/Silver, not directly from the Gold table alone.

### Scalability — 10x volume spike (festival sales)

- **DuckDB vectorized/out-of-core execution**: the Gold-layer joins are set-based hash joins on `txn_id` in DuckDB, which spills to disk rather than failing when working-set size exceeds memory — this absorbs larger batch sizes without a re-architecture.
- **Kafka buffering upstream (production assumption)**: for the UPI source specifically, a real Kafka topic would absorb burst traffic before it ever reaches Bronze ingestion — not exercised in this build since the source is a static file, but this is the intended production design.
- **Airflow executor scaling**: the current Docker Compose setup uses `LocalExecutor`; under sustained 10x load, this would move to `CeleryExecutor`/`KubernetesExecutor` with multiple workers so the 15-minute DAG cadence doesn't fall behind.
- **Full-rebuild tables become the bottleneck at scale**: because Bronze and Gold are `CREATE OR REPLACE TABLE` (full rebuild each run) rather than incremental MERGE/upsert, a 10x data volume increases each run's full-rebuild cost linearly. At genuine production scale this would need to move to incremental/merge-based writes keyed on `txn_id` rather than full-table replacement — a known evolution point, not something the current code does.

---

## Part 2: Implementation — how to run

### Prerequisites

- Python 3.10+
- Docker + Docker Compose (only needed for the orchestrated/Airflow run)

### Setup

```bash
pip install -r requirements.txt
```

`requirements.txt`:
```
pandas
duckdb
pyarrow
```


### Option 1 — Local direct execution

```bash
python pipeline.py
```

This instantiates `PaymentReconciliationEngine()` and calls `.run()`, which executes all three stages in sequence:

```python
engine.ingest_to_bronze_lake()
engine.process_silver_and_dlq()
engine.reconcile_and_serve_gold()
```

Outputs:
- `data_lake/bronze_transactions.parquet`, `bronze_settlements.parquet`, `bronze_upi.parquet`
- `output/dlq_schema_violations.csv`
- `output/reconciled_transactions.parquet`, `output/reconciled_transactions.csv`
- `output/warehouse.duckdb` — persistent DuckDB file holding `stg_*` tables, `dlq_schema_violations`, `silver_*` views, `gold_reconciled_transactions`, and `vw_reconciled_analytics`

Verified: runs end-to-end successfully.

### Option 2 — Containerized orchestration (Airflow)

```bash
docker compose up -d
```

Spins up three containers: `postgres` (Airflow metadata DB), `airflow-webserver`, `airflow-scheduler` — both Airflow containers built from the local `Dockerfile` (`apache/airflow:2.8.1-python3.10` base, with `requirements.txt` installed on top).

1. Open `http://localhost:8081`
2. Log in (`admin` / `admin` — created automatically by the webserver's startup command)
3. Locate the `decentro_payment_reconciliation` DAG
4. Trigger it manually, or let it run on its `*/15 * * * *` schedule
5. Confirm all 3 tasks succeed in order: `ingest_to_bronze_lake → process_silver_and_dlq → reconcile_and_serve_gold`

Verified: DAG runs successfully in Docker.

### Querying the output

```bash
duckdb output/warehouse.duckdb
```
```sql
SELECT status, COUNT(*) FROM gold_reconciled_transactions GROUP BY status;
SELECT * FROM vw_reconciled_analytics;
```

### Reconciliation logic

| Status | Rule |
|---|---|
| `matched` | settlement exists, `ABS(internal_amount - settled_amount) <= 1.0` |
| `mismatch` | settlement exists, difference exceeds `1.0` |
| `missing_in_settlement` | no matching settlement row (`s.txn_id IS NULL`) |

Note: `difference` is computed as `COALESCE(ABS(t.amount - s.settled_amount), 0)` — so `missing_in_settlement` rows show `difference = 0` in the output, not null. This is a known quirk of the current query, not a data error.

### DLQ (`output/dlq_schema_violations.csv`)

Two violation types, unioned into one table:

| Column | Description |
|---|---|
| `txn_id` | transaction ID |
| `amount` | the negative value that triggered the flag |
| `source_table` | `_source_system` of the originating record |
| `violation_reason` | `NEGATIVE_INTERNAL_AMOUNT` or `NEGATIVE_SETTLED_AMOUNT` |
| `_ingestion_timestamp` | Bronze ingestion time of the offending record |

### Issues resolved during build

- **DLQ `UNION ALL` column mismatch** — `stg_transactions` and `stg_settlements` have different schemas, so `SELECT *` failed under `UNION ALL`. Fixed by explicitly projecting matching columns (`txn_id, amount, source_table, violation_reason, _ingestion_timestamp`) from both sides before the union.
- **`QUALIFY` clause ordering** — DuckDB requires `QUALIFY` after `FROM`/`WHERE`, not before; this was corrected in the Silver view definitions.
- **Airflow `ModuleNotFoundError: pipeline`** — the DAG at `/opt/airflow/dags/` couldn't import `pipeline.py` mounted at `/opt/airflow/`. Fixed with `sys.path.append("/opt/airflow")` at the top of `reconciliation_dag.py`.

---

## Part 3: Operational Thinking

### 1. Monitoring — metrics to alert on

- **Airflow task duration and retry count** on all 3 DAG tasks — direct signal on whether the 15-minute cadence is being met, and early warning (via retries) before an outright SLA breach.
- **DLQ row count per run** (`dlq_schema_violations.csv`) — a spike in negative-amount records signals an upstream data-quality problem, not isolated bad rows.
- **Mismatch rate** (`status = 'mismatch'` share of `gold_reconciled_transactions`) — a sudden jump usually points to a systemic issue (rounding logic, bank fee change) rather than individual bad transactions.
- **`missing_in_settlement` rate** — worth alerting on a rising trend, with one caveat: the current Gold schema doesn't carry the ledger's own transaction status (success/failed/pending) into `gold_reconciled_transactions`, so today there's no way to distinguish "missing because the transaction genuinely failed" (expected) from "missing because the bank feed is late" (a real problem). Carrying `status` from `transactions.csv` through to Gold would be a direct fix — currently a known gap, not implemented.
- **DAG failure/import health** — the `ModuleNotFoundError` hit during build is exactly the kind of failure that should page immediately, since it means the DAG isn't running at all, not just running late.

### 2. Backfill — reprocessing after a bug in last week's logic

- Because Bronze and Gold tables are rebuilt in full (`CREATE OR REPLACE TABLE`) on every run, and Silver dedup is idempotent (`QUALIFY ROW_NUMBER() ... = 1` per `txn_id`), backfilling is straightforward: re-run `pipeline.py` (or re-trigger the DAG) against the corrected raw files for the affected date range. There's no merge/upsert logic to reason about — a full rerun simply produces the corrected table.
- Bump `PIPELINE_VERSION` (currently `"1.0.0"` in `pipeline.py`) before the backfill run, so Bronze's `_pipeline_version` lineage column distinguishes rows produced by the buggy version from the corrected rerun.
- One consequence of the full-rebuild design: since `output/warehouse.duckdb` and `data_lake/*.parquet` are overwritten in place each run, the previous (buggy) output isn't preserved automatically. Before backfilling, the affected `output/` and `data_lake/` files should be copied/archived first, so the pre-fix and post-fix Gold tables can be diffed to confirm only the expected rows changed.

### 3. Security — handling PII (`payer_vpa`, `payee_vpa`, bank details)

- **Current state, stated plainly**: this pipeline does not implement PII hashing or masking. `silver_upi` is a `SELECT *` over `stg_upi`, so raw `payer_vpa`/`payee_vpa` values persist unmasked in `output/warehouse.duckdb`. They don't currently leak into `gold_reconciled_transactions` (only `response_code` is selected into Gold), but they are sitting in plain text in the Silver tier of the same warehouse file.
- **Recommended fix**: hash PII fields (e.g. SHA-256 + salt) on `payer_vpa`/`payee_vpa` at the point they're read into `silver_upi`, so no raw identifier exists past Bronze. This is a genuine near-term improvement to the current implementation, not something already built.
- **Access control**: if raw values are ever needed for dispute resolution, they should live in a separate, access-restricted table — not inline in the same `silver_upi` view that's queried for day-to-day reconciliation.
- **Logging**: pipeline logs currently use `txn_id` and counts only (via the `logging` module) — no PII is written to logs in the current implementation, which is correct as-is.
- **Retention**: hashed identifiers can be retained indefinitely for analytics; a raw-PII mapping table (if introduced) should have a materially shorter retention window than the reconciliation facts.