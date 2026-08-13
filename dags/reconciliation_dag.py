import sys
import os

sys.path.append("/opt/airflow")

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from pipeline import PaymentReconciliationEngine

engine = PaymentReconciliationEngine()

default_args = {
    "owner": "decentro_data_eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="decentro_payment_reconciliation",
    default_args=default_args,
    description="Payment Reconciliation Pipeline (<15 min SLA schedule)",
    schedule_interval="*/15 * * * *",
    start_date=datetime(2026, 8, 13),
    catchup=False,
    tags=["payments", "reconciliation", "decentro"],
) as dag:

    bronze_ingestion = PythonOperator(
        task_id="ingest_to_bronze_lake",
        python_callable=engine.ingest_to_bronze_lake,
    )

    silver_processing = PythonOperator(
        task_id="process_silver_and_dlq",
        python_callable=engine.process_silver_and_dlq,
    )

    gold_reconciliation = PythonOperator(
        task_id="reconcile_and_serve_gold",
        python_callable=engine.reconcile_and_serve_gold,
    )

    bronze_ingestion >> silver_processing >> gold_reconciliation