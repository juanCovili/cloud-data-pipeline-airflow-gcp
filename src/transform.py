"""Transformaciones Medallion (Bronze -> Silver -> Gold) en Python puro y SQLite analítico."""

from __future__ import annotations

import csv
import json
import sqlite3
from collections import defaultdict
from pathlib import Path
from typing import Any


def clean_bronze_to_silver(bronze_csv: Path, silver_json: Path) -> dict[str, Any]:
    """
    Limpia y deduplica eventos desde Bronze hacia Silver:
    - Elimina duplicados por event_id (idempotencia).
    - Descarta montos negativos o nulos y estados distintos a COMPLETED.
    - Normaliza strings y extrae partition_date (YYYY-MM-DD).
    """
    seen_ids: set[str] = set()
    clean_rows: list[dict[str, Any]] = []
    rejected = {"duplicates": 0, "invalid_amount": 0, "non_completed": 0}

    with bronze_csv.open("r", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            event_id = (row.get("event_id") or "").strip()
            if not event_id or event_id in seen_ids:
                rejected["duplicates"] += 1
                continue
            seen_ids.add(event_id)

            status = (row.get("status") or "").strip().upper()
            if status != "COMPLETED":
                rejected["non_completed"] += 1
                continue

            try:
                amount = float(row["amount_clp"])
            except (KeyError, TypeError, ValueError):
                rejected["invalid_amount"] += 1
                continue

            if amount <= 0:
                rejected["invalid_amount"] += 1
                continue

            event_ts = row["event_ts"].strip()
            clean_rows.append(
                {
                    "event_id": event_id,
                    "customer_id": row["customer_id"].strip(),
                    "plan_tier": row["plan_tier"].strip(),
                    "region": row["region"].strip(),
                    "amount_clp": round(amount, 2),
                    "event_ts": event_ts,
                    "partition_date": event_ts[:10],
                }
            )

    silver_json.parent.mkdir(parents=True, exist_ok=True)
    silver_json.write_text(json.dumps(clean_rows, indent=2, ensure_ascii=False), encoding="utf-8")
    return {"valid_records": len(clean_rows), "rejected": rejected, "silver_path": str(silver_json)}


def build_gold_mart(silver_json: Path, gold_json: Path) -> list[dict[str, Any]]:
    """Construye agregaciones Gold por fecha, región y plan (lista para BigQuery)."""
    rows: list[dict[str, Any]] = json.loads(silver_json.read_text(encoding="utf-8"))
    grouped: dict[tuple[str, str, str], dict[str, Any]] = defaultdict(
        lambda: {"transactions": 0, "total_revenue_clp": 0.0, "unique_customers": set()}
    )

    for r in rows:
        key = (r["partition_date"], r["region"], r["plan_tier"])
        bucket = grouped[key]
        bucket["transactions"] += 1
        bucket["total_revenue_clp"] += r["amount_clp"]
        bucket["unique_customers"].add(r["customer_id"])

    gold_rows = [
        {
            "partition_date": pdate,
            "region": region,
            "plan_tier": tier,
            "transactions": stats["transactions"],
            "unique_customers": len(stats["unique_customers"]),
            "total_revenue_clp": round(stats["total_revenue_clp"], 2),
            "avg_ticket_clp": round(stats["total_revenue_clp"] / stats["transactions"], 2),
        }
        for (pdate, region, tier), stats in sorted(grouped.items())
    ]

    gold_json.parent.mkdir(parents=True, exist_ok=True)
    gold_json.write_text(json.dumps(gold_rows, indent=2, ensure_ascii=False), encoding="utf-8")
    return gold_rows


def run_sql_window_analytics(silver_json: Path) -> list[dict[str, Any]]:
    """
    Ejecuta analítica SQL avanzada (CTEs + subconsultas + Window Functions)
    sobre una base SQLite en memoria para validar lógica portátil a Oracle/SQL Server/BigQuery.
    """
    rows: list[dict[str, Any]] = json.loads(silver_json.read_text(encoding="utf-8"))
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute(
        """
        CREATE TABLE fact_events (
            event_id TEXT PRIMARY KEY,
            customer_id TEXT NOT NULL,
            plan_tier TEXT NOT NULL,
            region TEXT NOT NULL,
            amount_clp REAL NOT NULL,
            event_ts TEXT NOT NULL,
            partition_date TEXT NOT NULL
        );
        """
    )
    cur.execute("CREATE INDEX idx_fact_events_region_date ON fact_events (region, partition_date);")
    cur.executemany(
        """
        INSERT INTO fact_events
        (event_id, customer_id, plan_tier, region, amount_clp, event_ts, partition_date)
        VALUES (:event_id, :customer_id, :plan_tier, :region, :amount_clp, :event_ts, :partition_date)
        """,
        rows,
    )

    query = """
    WITH customer_totals AS (
        SELECT
            region,
            customer_id,
            COUNT(*) AS tx_count,
            SUM(amount_clp) AS customer_revenue
        FROM fact_events
        GROUP BY region, customer_id
    ),
    ranked AS (
        SELECT
            region,
            customer_id,
            tx_count,
            customer_revenue,
            ROUND(
                customer_revenue * 100.0 / SUM(customer_revenue) OVER (PARTITION BY region),
                2
            ) AS region_share_pct,
            ROW_NUMBER() OVER (PARTITION BY region ORDER BY customer_revenue DESC, customer_id ASC) AS rn
        FROM customer_totals
    )
    SELECT region, customer_id, tx_count, customer_revenue, region_share_pct
    FROM ranked
    WHERE rn <= 2
    ORDER BY region, rn;
    """
    result = [dict(r) for r in cur.execute(query).fetchall()]
    conn.close()
    return result
