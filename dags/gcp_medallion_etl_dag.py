"""
DAG de Apache Airflow / Google Cloud Composer para orquestar el pipeline Medallion en GCP.

Flujo:
  extract_source_to_bronze
    -> upload_bronze_to_gcs
    -> transform_silver_and_gold
    -> data_quality_gate
    -> load_gold_to_bigquery_merge
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
import os

from src.extract import generate_synthetic_events, write_bronze_csv
from src.quality import validate_silver_dataset
from src.transform import build_gold_mart, clean_bronze_to_silver

DAG_ID = "gcp_medallion_data_pipeline"
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "demo-data-platform")
GCS_BUCKET = os.getenv("GCS_BUCKET", "demo-medallion-lakehouse")
BQ_DATASET = os.getenv("BQ_DATASET", "analytics_gold")

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def task_extract_bronze(work_dir: str = "/tmp/medallion_etl", **_: object) -> str:
    bronze_path = Path(work_dir) / "bronze" / "events.csv"
    events = generate_synthetic_events()
    write_bronze_csv(events, bronze_path)
    return str(bronze_path)


def task_transform_medallion(work_dir: str = "/tmp/medallion_etl", **_: object) -> dict[str, object]:
    bronze_path = Path(work_dir) / "bronze" / "events.csv"
    silver_path = Path(work_dir) / "silver" / "events_clean.json"
    gold_path = Path(work_dir) / "gold" / "daily_revenue_mart.json"
    summary = clean_bronze_to_silver(bronze_path, silver_path)
    gold_rows = build_gold_mart(silver_path, gold_path)
    return {"silver_summary": summary, "gold_rows": len(gold_rows)}


def task_quality_gate(work_dir: str = "/tmp/medallion_etl", **_: object) -> dict[str, object]:
    silver_path = Path(work_dir) / "silver" / "events_clean.json"
    report = validate_silver_dataset(silver_path)
    if not report.passed:
        raise ValueError(f"QA Gate fallido: {report.errors}")
    return {"passed": report.passed, "row_count": report.row_count, "checks": report.checks}


try:
    from airflow import DAG
    from airflow.operators.empty import EmptyOperator
    from airflow.operators.python import PythonOperator

    with DAG(
        dag_id=DAG_ID,
        default_args=DEFAULT_ARGS,
        description="Orquestación ETL Medallion (Python/PySpark -> GCS -> BigQuery MERGE)",
        schedule="@daily",
        start_date=datetime(2026, 12, 1),
        catchup=False,
        max_active_runs=1,
        tags=["gcp", "bigquery", "gcs", "pyspark", "medallion"],
    ) as dag:
        start = EmptyOperator(task_id="start")

        extract_bronze = PythonOperator(
            task_id="extract_source_to_bronze",
            python_callable=task_extract_bronze,
        )

        # En Cloud Composer productivo, este paso usa LocalFilesystemToGCSOperator
        stage_gcs = EmptyOperator(task_id="upload_bronze_to_gcs")

        # En Cloud Composer productivo, se puede delegar a DataprocCreateBatchOperator (PySpark)
        transform_silver_gold = PythonOperator(
            task_id="transform_silver_and_gold",
            python_callable=task_transform_medallion,
        )

        qa_gate = PythonOperator(
            task_id="data_quality_gate",
            python_callable=task_quality_gate,
        )

        # En Cloud Composer productivo, usa BigQueryInsertJobOperator con sql/bigquery_merge_gold.sql
        load_bigquery = EmptyOperator(task_id="load_gold_to_bigquery_merge")

        start >> extract_bronze >> stage_gcs >> transform_silver_gold >> qa_gate >> load_bigquery

except ImportError:
    dag = None
