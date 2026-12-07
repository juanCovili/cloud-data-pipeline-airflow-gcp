"""Reglas de Data Quality (QA Gates) para validar capas Silver y Gold antes de publicar."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class QualityReport:
    passed: bool
    checks: dict[str, bool]
    row_count: int
    errors: list[str]


def validate_silver_dataset(silver_json: Path) -> QualityReport:
    """Valida integridad de esquema, unicidad de clave primaria y valores positivos en Silver."""
    rows: list[dict[str, Any]] = json.loads(silver_json.read_text(encoding="utf-8"))
    required_cols = {
        "event_id",
        "customer_id",
        "plan_tier",
        "region",
        "amount_clp",
        "event_ts",
        "partition_date",
    }

    errors: list[str] = []
    has_rows = len(rows) > 0
    if not has_rows:
        errors.append("Dataset Silver vacío.")

    schema_ok = all(required_cols.issubset(r.keys()) for r in rows)
    if not schema_ok:
        errors.append("Faltan columnas obligatorias en uno o más registros.")

    ids = [r.get("event_id") for r in rows]
    unique_ids = len(ids) == len(set(ids))
    if not unique_ids:
        errors.append("Se detectaron event_id duplicados en capa Silver.")

    no_nulls = all(
        r.get("event_id") and r.get("customer_id") and r.get("region") and r.get("partition_date")
        for r in rows
    )
    if not no_nulls:
        errors.append("Existen valores nulos o vacíos en columnas clave.")

    positive_amounts = all(isinstance(r.get("amount_clp"), (int, float)) and r["amount_clp"] > 0 for r in rows)
    if not positive_amounts:
        errors.append("Existen montos <= 0 en capa Silver.")

    checks = {
        "has_rows": has_rows,
        "schema_ok": schema_ok,
        "unique_event_id": unique_ids,
        "no_null_keys": no_nulls,
        "positive_amounts": positive_amounts,
    }
    return QualityReport(passed=all(checks.values()), checks=checks, row_count=len(rows), errors=errors)
