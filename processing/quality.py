"""Data-quality report for one Spark run, written to ``cfpb/quality/run_id=<id>.json``.

The report answers: how many rows came in, how many were kept, why rows were
rejected, how many duplicates were removed, how complete each curated column is, the
spread of the processing lag, and whether the monthly cube adds up to the curated rows.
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


def lag_summary(curated: DataFrame) -> dict:
    """processing_lag_days in the curated layer, in one pass.

    The lag is the CFPB routing lag (received -> sent to the company), not the time
    the company took to resolve the complaint. `negative` must be 0: rows sent
    before they were received are quarantined. Median and p90 are approximate
    (Spark percentile_approx, error < 0.1 %).
    """
    lag = F.col("processing_lag_days")
    row = curated.select(
        F.count(lag).alias("with_value"),
        F.sum(lag.isNull().cast("int")).alias("without_sent_date"),
        F.min(lag).alias("min"),
        F.percentile_approx(lag, [0.5, 0.9]).alias("p"),
        F.max(lag).alias("max"),
        F.round(F.avg(lag), 2).alias("mean"),
        F.sum((lag < 0).cast("int")).alias("negative"),
    ).first()
    p = row["p"] or [None, None]
    return {
        "with_value": int(row["with_value"] or 0),
        "without_sent_date": int(row["without_sent_date"] or 0),
        "min": row["min"],
        "median": p[0],
        "p90": p[1],
        "max": row["max"],
        "mean": float(row["mean"]) if row["mean"] is not None else None,
        "negative": int(row["negative"] or 0),
    }


def cube_summary(cube: DataFrame, rows_curated: int) -> dict:
    """Row count of the monthly cube and its reconciliation: sum(complaints) == curated rows."""
    row = cube.select(F.count(F.lit(1)).alias("rows"), F.sum("complaints").alias("complaints")).first()
    complaints = int(row["complaints"] or 0)
    return {
        "rows": int(row["rows"]),
        "complaints_sum": complaints,
        "reconciled": complaints == rows_curated,
    }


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
    cube: DataFrame | None = None,
) -> dict:
    """The report of one run. `passed` is the quality gate.

    The gate fails when more than `max_quarantine_share` of the product rows are
    quarantined, or (when a `cube` is given) when the cube does not add up to the
    curated row count.
    """
    rows_quarantined = quarantine.count()
    dates = curated.select(F.min("date_received").alias("lo"), F.max("date_received").alias("hi")).first()
    share = rows_quarantined / rows_product if rows_product else 0.0
    profile_cols = [c for c in curated.columns if c not in ("year", "month")]
    checks = {"quarantine_share_ok": share <= max_quarantine_share}
    extra = {"processing_lag_days": lag_summary(curated)}
    if cube is not None:
        extra["monthly_cube"] = cube_summary(cube, rows_curated)
        checks["cube_reconciled"] = extra["monthly_cube"]["reconciled"]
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
        **extra,
        "max_quarantine_share": max_quarantine_share,
        "checks": checks,
        "passed": all(checks.values()),
    }
