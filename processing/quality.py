"""Data-quality report for one Spark run, written to ``cfpb/quality/run_id=<id>.json``.

The report answers: how many rows came in, how many were kept, why rows were
rejected, how many duplicates were removed, and how complete each curated column is.
database/aggregates.py copies it into MongoDB (`quality_reports`) for the dashboard's
data-quality page.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.transform import REASON, VALIDATION_REASONS

# Fail the run (and keep the previous curated data) if more than this share is quarantined.
DEFAULT_MAX_QUARANTINE_SHARE = 0.05


def quarantine_counts(quarantine: DataFrame) -> dict[str, int]:
    """Rows per reason code. A row failing two rules counts under both."""
    exploded = quarantine.select(F.explode(F.split(F.col(REASON), ";")).alias("r"))
    counts = {row["r"]: row["count"] for row in exploded.groupBy("r").count().collect()}
    return {reason: int(counts.get(reason, 0)) for reason in VALIDATION_REASONS}


def null_rates(df: DataFrame, columns: list[str]) -> dict[str, float]:
    """Share of null values per column, in one pass."""
    total = df.count()
    if total == 0:
        return {c: 0.0 for c in columns}
    row = df.select(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in columns]).first()
    return {c: round((row[c] or 0) / total, 4) for c in columns}


def build_report(
    *,
    run_id: str,
    rows_read: dict[str, int],
    rows_product: int,
    quarantine: DataFrame,
    rows_valid: int,
    curated: DataFrame,
    rows_curated: int,
    max_quarantine_share: float = DEFAULT_MAX_QUARANTINE_SHARE,
) -> dict:
    rows_quarantined = quarantine.count()
    dates = curated.select(F.min("date_received").alias("lo"), F.max("date_received").alias("hi")).first()
    share = rows_quarantined / rows_product if rows_product else 0.0
    profile_cols = [c for c in curated.columns if c not in ("year", "month")]
    return {
        "run_id": run_id,
        "rows_read": rows_read,                    # per source, before the product filter
        "rows_product": rows_product,              # Debt collection rows
        "rows_quarantined": rows_quarantined,
        "quarantine_share": round(share, 4),
        "quarantined_by_reason": quarantine_counts(quarantine),
        "rows_valid": rows_valid,
        "duplicates_removed": rows_valid - rows_curated,
        "rows_curated": rows_curated,
        "date_received_min": str(dates["lo"]) if dates["lo"] else None,
        "date_received_max": str(dates["hi"]) if dates["hi"] else None,
        "null_rate": null_rates(curated, profile_cols),
        "max_quarantine_share": max_quarantine_share,
        "passed": share <= max_quarantine_share,
    }
