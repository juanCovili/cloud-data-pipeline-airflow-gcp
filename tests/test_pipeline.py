"""Suite de pruebas QA automatizadas (pytest) para el pipeline Medallion, SQL y DAG Airflow."""

from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest

from dags.gcp_medallion_etl_dag import (
    DAG_ID,
    task_extract_bronze,
    task_quality_gate,
    task_transform_medallion,
)
from src.extract import generate_synthetic_events, write_bronze_csv
from src.quality import validate_silver_dataset
from src.transform import build_gold_mart, clean_bronze_to_silver, run_sql_window_analytics

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_bronze_to_silver_deduplicates_and_filters_invalid_records(tmp_path: Path) -> None:
    bronze_csv = tmp_path / "bronze" / "events.csv"
    silver_json = tmp_path / "silver" / "events_clean.json"

    events = generate_synthetic_events(count=120)
    assert len(events) == 123  # 120 base + 3 duplicados intencionales
    write_bronze_csv(events, bronze_csv)

    summary = clean_bronze_to_silver(bronze_csv, silver_json)
    assert summary["rejected"]["duplicates"] == 3
    assert summary["rejected"]["non_completed"] > 0
    assert summary["rejected"]["invalid_amount"] > 0
    assert summary["valid_records"] > 0

    report = validate_silver_dataset(silver_json)
    assert report.passed is True
    assert report.errors == []
    assert report.row_count == summary["valid_records"]


def test_quality_gate_fails_on_negative_amount_and_duplicates(tmp_path: Path) -> None:
    bad_silver = tmp_path / "bad_silver.json"
    bad_rows = [
        {
            "event_id": "EVT-1",
            "customer_id": "CUST-1",
            "plan_tier": "Pro",
            "region": "RM",
            "amount_clp": -100.0,
            "event_ts": "2026-12-01T10:00:00",
            "partition_date": "2026-12-01",
        },
        {
            "event_id": "EVT-1",
            "customer_id": "CUST-1",
            "plan_tier": "Pro",
            "region": "RM",
            "amount_clp": 100.0,
            "event_ts": "2026-12-01T10:00:00",
            "partition_date": "2026-12-01",
        },
    ]
    bad_silver.write_text(json.dumps(bad_rows), encoding="utf-8")

    report = validate_silver_dataset(bad_silver)
    assert report.passed is False
    assert report.checks["unique_event_id"] is False
    assert report.checks["positive_amounts"] is False


def test_gold_mart_and_sql_window_analytics_consistency(tmp_path: Path) -> None:
    bronze_csv = tmp_path / "bronze.csv"
    silver_json = tmp_path / "silver.json"
    gold_json = tmp_path / "gold.json"

    write_bronze_csv(generate_synthetic_events(count=80), bronze_csv)
    clean_bronze_to_silver(bronze_csv, silver_json)

    gold_rows = build_gold_mart(silver_json, gold_json)
    silver_rows = json.loads(silver_json.read_text(encoding="utf-8"))

    total_silver_rev = round(sum(r["amount_clp"] for r in silver_rows), 2)
    total_gold_rev = round(sum(r["total_revenue_clp"] for r in gold_rows), 2)
    assert total_gold_rev == pytest.approx(total_silver_rev)

    top_customers = run_sql_window_analytics(silver_json)
    assert len(top_customers) > 0
    assert all(0 < row["region_share_pct"] <= 100 for row in top_customers)


def test_airflow_dag_callables_execute_end_to_end(tmp_path: Path) -> None:
    work_dir = str(tmp_path / "airflow_run")
    bronze_path = task_extract_bronze(work_dir=work_dir)
    assert Path(bronze_path).exists()

    transform_res = task_transform_medallion(work_dir=work_dir)
    assert transform_res["gold_rows"] > 0

    qa_res = task_quality_gate(work_dir=work_dir)
    assert qa_res["passed"] is True
    assert DAG_ID == "gcp_medallion_data_pipeline"


def test_pyspark_and_sql_artifacts_are_valid() -> None:
    spark_src = (REPO_ROOT / "src" / "spark_job.py").read_text(encoding="utf-8")
    ast.parse(spark_src)

    oracle_sql = (REPO_ROOT / "sql" / "oracle_sqlserver_analytics.sql").read_text(encoding="utf-8")
    assert "WITH deduplicated_events AS" in oracle_sql
    assert "ROW_NUMBER() OVER" in oracle_sql
    assert "CREATE INDEX" in oracle_sql

    bq_sql = (REPO_ROOT / "sql" / "bigquery_merge_gold.sql").read_text(encoding="utf-8")
    assert "PARTITION BY partition_date" in bq_sql
    assert "CLUSTER BY region, plan_tier" in bq_sql
    assert "MERGE" in bq_sql
