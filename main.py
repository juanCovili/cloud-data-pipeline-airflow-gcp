"""Punto de entrada local del pipeline Medallion (Bronze -> Silver -> Gold + QA + SQL Analytics)."""

from __future__ import annotations

import json
from pathlib import Path

from src.extract import generate_synthetic_events, write_bronze_csv
from src.quality import validate_silver_dataset
from src.transform import build_gold_mart, clean_bronze_to_silver, run_sql_window_analytics


def main() -> None:
    base_dir = Path("data")
    bronze_path = base_dir / "bronze" / "events.csv"
    silver_path = base_dir / "silver" / "events_clean.json"
    gold_path = base_dir / "gold" / "daily_revenue_mart.json"

    events = generate_synthetic_events()
    write_bronze_csv(events, bronze_path)

    silver_summary = clean_bronze_to_silver(bronze_path, silver_path)
    qa_report = validate_silver_dataset(silver_path)
    if not qa_report.passed:
        raise SystemExit(f"QA Gate fallido: {qa_report.errors}")

    gold_rows = build_gold_mart(silver_path, gold_path)
    top_customers = run_sql_window_analytics(silver_path)

    summary = {
        "bronze_rows_ingested": len(events),
        "silver_valid_rows": silver_summary["valid_records"],
        "silver_rejected": silver_summary["rejected"],
        "qa_passed": qa_report.passed,
        "gold_mart_rows": len(gold_rows),
        "top_customers_by_region_sample": top_customers[:4],
    }
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
