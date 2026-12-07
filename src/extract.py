"""Generación de datos sintéticos y extracción desde fuentes relacionales (Bronze)."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Iterable


@dataclass(frozen=True)
class RawEvent:
    event_id: str
    customer_id: str
    plan_tier: str
    region: str
    amount_clp: float
    event_ts: str
    status: str


def generate_synthetic_events(base_date: str = "2026-12-01", count: int = 120) -> list[RawEvent]:
    """Genera eventos sintéticos reproducibles incluyendo duplicados y casos borde para QA."""
    start = datetime.fromisoformat(f"{base_date}T08:00:00")
    tiers = ("Basic", "Standard", "Pro", "Enterprise")
    regions = ("RM", "Biobio", "Valparaiso", "Antofagasta")
    amounts = {"Basic": 14990.0, "Standard": 24990.0, "Pro": 39990.0, "Enterprise": 79990.0}

    events: list[RawEvent] = []
    for idx in range(1, count + 1):
        tier = tiers[idx % len(tiers)]
        region = regions[idx % len(regions)]
        ts = (start + timedelta(minutes=idx * 17)).isoformat()
        status = "FAILED" if idx % 19 == 0 else "COMPLETED"
        amount = -5000.0 if idx % 29 == 0 else amounts[tier]
        events.append(
            RawEvent(
                event_id=f"EVT-{idx:05d}",
                customer_id=f"CUST-{(idx % 35) + 1:04d}",
                plan_tier=tier,
                region=region,
                amount_clp=amount,
                event_ts=ts,
                status=status,
            )
        )

    # Inyecta 3 registros duplicados intencionales para validar idempotencia
    events.extend(events[:3])
    return events


def write_bronze_csv(events: Iterable[RawEvent], output_path: Path) -> Path:
    """Guarda la extracción cruda en capa Bronze (CSV)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = ["event_id", "customer_id", "plan_tier", "region", "amount_clp", "event_ts", "status"]
    with output_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for ev in events:
            writer.writerow(ev.__dict__)
    return output_path
