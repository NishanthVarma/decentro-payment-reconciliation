from pathlib import Path
import logging
import duckdb
import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

PIPELINE_VERSION = "1.0.0"

class PaymentReconciliationEngine:
    def __init__(self, raw_dir: str = "./raw", lake_dir: str = "./data_lake", output_dir: str = "./output"):
        self.raw_dir = Path(raw_dir)
        self.lake_dir = Path(lake_dir)
        self.output_dir = Path(output_dir)

        self.lake_dir.mkdir(parents=True, exist_ok=True)
        self.output_dir.mkdir(parents=True, exist_ok=True)

        self.db_path = self.output_dir / "warehouse.duckdb"
        self.con = duckdb.connect(str(self.db_path))

    def ingest_to_bronze_lake(self):
        
        logger.info("Ingesting raw sources to Bronze Data Lake...")

        df_tx = pd.read_csv(self.raw_dir / "transactions.csv", skiprows=1).dropna(how="all", axis=1)
        df_st = pd.read_csv(self.raw_dir / "settlements.csv", skiprows=1).dropna(how="all", axis=1)
        df_upi = pd.read_json(self.raw_dir / "upi_responses.json")

        now_utc = pd.Timestamp.now(tz="UTC")
        for df, source_name in [(df_tx, "internal_ledger_csv"), (df_st, "bank_settlement_csv"), (df_upi, "npci_upi_json")]:
            df["_source_system"] = source_name
            df["_ingestion_timestamp"] = now_utc
            df["_pipeline_version"] = PIPELINE_VERSION

        df_tx.to_parquet(self.lake_dir / "bronze_transactions.parquet", index=False)
        df_st.to_parquet(self.lake_dir / "bronze_settlements.parquet", index=False)
        df_upi.to_parquet(self.lake_dir / "bronze_upi.parquet", index=False)

    def process_silver_and_dlq(self):

        logger.info("Processing Silver Staging layer & routing DLQ records...")

        self.con.execute(f"""
            CREATE OR REPLACE TABLE stg_transactions AS SELECT * FROM read_parquet('{self.lake_dir}/bronze_transactions.parquet');
            CREATE OR REPLACE TABLE stg_settlements AS SELECT * FROM read_parquet('{self.lake_dir}/bronze_settlements.parquet');
            CREATE OR REPLACE TABLE stg_upi AS SELECT * FROM read_parquet('{self.lake_dir}/bronze_upi.parquet');
        """)

        self.con.execute("""
            CREATE OR REPLACE TABLE dlq_schema_violations AS
            SELECT 
                txn_id, 
                amount, 
                _source_system AS source_table, 
                'NEGATIVE_INTERNAL_AMOUNT' AS violation_reason,
                _ingestion_timestamp
            FROM stg_transactions 
            WHERE amount < 0
            
            UNION ALL
            
            SELECT 
                txn_id, 
                settled_amount AS amount, 
                _source_system AS source_table, 
                'NEGATIVE_SETTLED_AMOUNT' AS violation_reason,
                _ingestion_timestamp
            FROM stg_settlements 
            WHERE settled_amount < 0;
        """)

        dlq_df = self.con.execute("SELECT * FROM dlq_schema_violations").df()
        dlq_df.to_csv(self.output_dir / "dlq_schema_violations.csv", index=False)

        self.con.execute("""
            CREATE OR REPLACE VIEW silver_transactions AS
            SELECT * 
            FROM stg_transactions 
            WHERE amount >= 0 AND txn_id IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY timestamp DESC) = 1;

            CREATE OR REPLACE VIEW silver_settlements AS
            SELECT * 
            FROM stg_settlements 
            WHERE settled_amount >= 0 AND txn_id IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY settlement_date DESC) = 1;

            CREATE OR REPLACE VIEW silver_upi AS
            SELECT * 
            FROM stg_upi 
            WHERE txn_id IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY timestamp DESC) = 1;
        """)

    def reconcile_and_serve_gold(self):
        
        logger.info("Executing Gold reconciliation joins & loading warehouse...")

        recon_query = """
        CREATE OR REPLACE TABLE gold_reconciled_transactions AS
        SELECT 
            t.txn_id,
            t.amount AS internal_amount,
            s.settled_amount,
            COALESCE(ABS(t.amount - s.settled_amount), 0) AS difference,
            CASE 
                WHEN s.txn_id IS NULL THEN 'missing_in_settlement'
                WHEN ABS(t.amount - s.settled_amount) > 1.0 THEN 'mismatch'
                ELSE 'matched'
            END AS status,
            u.response_code AS upi_response_code,
            CURRENT_TIMESTAMP AS ingestion_timestamp
        FROM silver_transactions t
        LEFT JOIN silver_settlements s ON t.txn_id = s.txn_id
        LEFT JOIN silver_upi u ON t.txn_id = u.txn_id;
        """
        self.con.execute(recon_query)

        
        self.con.execute("""
            CREATE OR REPLACE VIEW vw_reconciled_analytics AS
            SELECT 
                status,
                COUNT(*) as total_transactions,
                ROUND(AVG(difference), 2) as avg_difference,
                SUM(internal_amount) as total_internal_volume
            FROM gold_reconciled_transactions
            GROUP BY status;
        """)

        
        df_out = self.con.execute("SELECT * FROM gold_reconciled_transactions").df()
        df_out.to_parquet(self.output_dir / "reconciled_transactions.parquet", index=False)
        df_out.to_csv(self.output_dir / "reconciled_transactions.csv", index=False)
        logger.info("Pipeline execution finished successfully.")

    def run(self):
        self.ingest_to_bronze_lake()
        self.process_silver_and_dlq()
        self.reconcile_and_serve_gold()

if __name__ == "__main__":
    engine = PaymentReconciliationEngine()
    engine.run()