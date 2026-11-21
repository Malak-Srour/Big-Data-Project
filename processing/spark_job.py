"""PySpark job: raw layer -> curated layer (+ quarantine and quality reports).

Owner: Malak (data engineering lead).

Runs in Spark LOCAL mode inside the pipeline container:
    docker compose exec pipeline python processing/spark_job.py

Planned steps (NOT implemented yet):
    1. Read raw historical CSV (processing.schema.RAW_SCHEMA + CSV_READ_OPTIONS)
       and raw API JSON pages; map both to one model (schema.COLUMN_RENAMES).
    2. Filter Product == "Debt collection".
    3. Standardise: trim strings, empty -> null, upper-case state codes,
       "Yes"/"No" -> boolean, keep ZIP code as string.
    4. Validate each row; failures go to  quarantine/run_id=<id>/  with a `reason` column:
         - missing/invalid Complaint ID or Date received
         - Date sent to company earlier than Date received
         - unknown state code
    5. Deduplicate on Complaint ID (keep the most recent ingestion).
    6. Write curated Parquet to  curated/complaints/  partitioned by year/month.
    7. Write a data-quality report (row counts in/out, null rates, duplicates removed,
       quarantined rows by reason) to  quality/run_id=<id>.json

Reading s3a://cfpb/... from MinIO will need the hadoop-aws package, e.g.
    spark.jars.packages = org.apache.hadoop:hadoop-aws:3.3.4
plus fs.s3a.endpoint=http://minio:9000, path.style.access=true and the MinIO keys.
"""

from __future__ import annotations

import os


def build_spark(app_name: str = "cfpb-spark-job"):
    """TODO: return a local SparkSession configured for MinIO (s3a) access."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        # TODO(Malak): s3a / hadoop-aws configuration for MinIO
        .getOrCreate()
    )


def read_raw(spark):
    """TODO: read raw CSV + API JSON into one DataFrame with the unified column names."""
    raise NotImplementedError


def validate(df):
    """TODO: return (valid_df, quarantine_df) with a `reason` column on quarantined rows."""
    raise NotImplementedError


def deduplicate(df):
    """TODO: keep one row per Complaint ID."""
    raise NotImplementedError


def main() -> int:
    raise NotImplementedError("spark_job is not implemented yet (see Roadmap)")


if __name__ == "__main__":
    raise SystemExit(main())
