"""Pure DataFrame transformations: raw (CSV / API) -> curated contract.

Owner: Malak (data engineering lead).

Every function takes and returns DataFrames and touches no storage, so each rule
can be unit-tested on a few hand-made rows (tests/test_processing_transform.py).
The job that wires them together and does the I/O is processing/spark_job.py.

Order used by the job:
    from_raw_csv / from_api_pages   -> common snake_case columns, typed
    add_lineage                     -> _source, _run_id, _ingested_at
    filter_product                  -> Debt collection only
    standardize                     -> trim, "" -> null, STATE upper, Yes/No -> bool, tags -> array
    validate                        -> (valid rows, quarantined rows with `reason`)
    deduplicate                     -> one row per complaint_id (latest ingestion wins)
    to_curated                      -> exact contract columns + year/month partitions
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from processing.schema import (
    COLUMN_RENAMES,
    CORRUPT_RECORD_COLUMN,
    CURATED_COLUMNS,
    CURATED_SCHEMA,
    PARTITION_COLUMNS,
    STRING_COLUMNS,
    VALID_STATE_CODES,
)

COMMON_COLUMNS = list(COLUMN_RENAMES.values())  # snake_case source columns
REASON = "reason"
SOURCE_PRIORITY = {"api": 0, "historical": 1}  # tie-break: API is the fresher view of a complaint


# --------------------------------------------------------------------------- inputs
def from_raw_csv(df: DataFrame) -> DataFrame:
    """Bulk-CSV columns -> snake_case. Types already come from RAW_SCHEMA.

    Columns CFPB no longer exports (schema.RETIRED_COLUMN_RENAMES) become null columns.
    """
    cols = [
        F.col(f"`{raw}`").alias(new) if raw in df.columns else F.lit(None).cast("string").alias(new)
        for raw, new in COLUMN_RENAMES.items()
    ]
    if CORRUPT_RECORD_COLUMN in df.columns:
        cols.append(F.col(CORRUPT_RECORD_COLUMN))
    else:
        cols.append(F.lit(None).cast("string").alias(CORRUPT_RECORD_COLUMN))
    return df.select(*cols)


def _api_date(c: Column) -> Column:
    # API dates look like "2025-01-07T12:00:00-05:00" (or plain "2025-01-07").
    return F.to_date(F.substring(c, 1, 10), "yyyy-MM-dd")


def from_api_pages(pages: DataFrame, keep: list[str] | tuple[str, ...] = ()) -> DataFrame:
    """Raw API pages (read with API_PAGE_SCHEMA) -> one row per complaint, same types as the CSV.

    ``keep``: extra page-level columns to carry onto every complaint row (e.g. ``_run_id``).
    """
    keep = list(keep)
    src = pages.select(F.explode_outer("hits.hits").alias("hit"), *keep).select("hit._source.*", *keep)
    src = src.where(F.col("complaint_id").isNotNull() | F.col("date_received").isNotNull())
    out = src.select(
        *[
            (
                _api_date(F.col(c)).alias(c) if c in ("date_received", "date_sent_to_company")
                else F.col(c).cast("long").alias(c) if c == "complaint_id"
                else F.col(c)
            )
            for c in COMMON_COLUMNS
        ],
        # A value present in the API but unparseable is "malformed" (kept for the quarantine report).
        F.when(
            (F.col("complaint_id").isNotNull() & F.col("complaint_id").cast("long").isNull())
            | (F.col("date_received").isNotNull() & _api_date(F.col("date_received")).isNull()),
            F.to_json(F.struct(*[F.col(c) for c in COMMON_COLUMNS])),
        ).alias(CORRUPT_RECORD_COLUMN),
        *keep,
    )
    return out


def add_lineage(df: DataFrame, source: str, run_id: Column | str, ingested_at: Column) -> DataFrame:
    run_col = run_id if isinstance(run_id, Column) else F.lit(run_id)
    return (
        df.withColumn("_source", F.lit(source))
        .withColumn("_run_id", run_col)
        .withColumn("_ingested_at", ingested_at.cast("timestamp"))
    )


# --------------------------------------------------------------------------- cleaning
def filter_product(df: DataFrame, product: str) -> DataFrame:
    return df.where(F.trim(F.col("product")) == product)


def _clean_string(c: str) -> Column:
    trimmed = F.trim(F.col(c))
    return F.when(trimmed == "", None).otherwise(trimmed)


def standardize(df: DataFrame) -> DataFrame:
    """Trim strings, empty -> null, upper-case state, Yes/No -> boolean, tags -> array."""
    for c in STRING_COLUMNS:
        df = df.withColumn(c, _clean_string(c))
    timely = F.lower(F.trim(F.col("timely")))
    tags = _clean_string("tags")
    return (
        df.withColumn("state", F.upper(F.col("state")))
        .withColumn("timely", F.when(timely == "yes", True).when(timely == "no", False))
        .withColumn(
            "tags",
            F.when(tags.isNull(), F.array().cast("array<string>")).otherwise(
                F.filter(F.transform(F.split(tags, ","), F.trim), lambda t: t != "")
            ),
        )
    )


# --------------------------------------------------------------------------- validation
VALIDATION_REASONS = [
    "malformed_row", "missing_complaint_id", "missing_date_received",
    "sent_before_received", "unknown_state",
]


def validation_rules() -> dict[str, Column]:
    """reason code -> condition that makes a row INVALID (built lazily: needs an active SparkSession)."""
    return {
        "malformed_row": F.col(CORRUPT_RECORD_COLUMN).isNotNull(),
        "missing_complaint_id": F.col("complaint_id").isNull(),
        "missing_date_received": F.col("date_received").isNull(),
        "sent_before_received": F.col("date_sent_to_company") < F.col("date_received"),
        "unknown_state": F.col("state").isNotNull() & ~F.col("state").isin(*sorted(VALID_STATE_CODES)),
    }


def validate(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split into (valid, quarantine). Quarantined rows get `reason` = all failed rules, ';'-joined."""
    reasons = [F.when(cond, F.lit(name)) for name, cond in validation_rules().items()]
    flagged = df.withColumn(REASON, F.concat_ws(";", *reasons))  # concat_ws skips nulls
    valid = flagged.where(F.col(REASON) == "").drop(REASON)
    quarantine = flagged.where(F.col(REASON) != "")
    return valid, quarantine


# --------------------------------------------------------------------------- dedupe + output
def deduplicate(df: DataFrame) -> DataFrame:
    """One row per complaint_id: the most recently ingested version wins (API before historical on ties)."""
    priority = F.create_map(*[x for k, v in SOURCE_PRIORITY.items() for x in (F.lit(k), F.lit(v))])
    w = Window.partitionBy("complaint_id").orderBy(
        F.col("_ingested_at").desc_nulls_last(), priority[F.col("_source")].asc(), F.col("_run_id").desc()
    )
    return df.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")


def to_curated(df: DataFrame) -> DataFrame:
    """Exact contract columns and types (processing.schema.CURATED_SCHEMA) + partition columns."""
    types = {f.name: f.dataType for f in CURATED_SCHEMA.fields}
    out = df.select(*[F.col(c).cast(types[c]).alias(c) for c in CURATED_COLUMNS])
    return out.withColumn("year", F.year("date_received")).withColumn("month", F.month("date_received"))


__all__ = [
    "COMMON_COLUMNS", "PARTITION_COLUMNS", "REASON", "VALIDATION_REASONS", "validation_rules",
    "add_lineage", "deduplicate", "filter_product", "from_api_pages", "from_raw_csv",
    "standardize", "to_curated", "validate",
]
