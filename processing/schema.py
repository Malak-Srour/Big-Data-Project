"""Explicit PySpark schema for the CFPB Consumer Complaint Database bulk CSV.

Owner: Malak (data engineering).

Source: https://cfpb.github.io/api/ccdb/fields.html (field reference) and the
header of https://files.consumerfinance.gov/ccdb/complaints.csv.zip.

Why an explicit schema (instead of ``inferSchema``)?
  * inference scans the whole multi-GB file twice - slow;
  * inferred types change between files, which breaks incremental runs;
  * we want malformed rows to be *detected* (and quarantined), not silently cast.

Column order matters: Spark maps CSV columns to the schema BY POSITION, so this
list must follow the CSV header exactly. ``tests/test_smoke.py`` checks that.

Types:
  * "Date received" / "Date sent to company" are ISO dates (yyyy-MM-dd) in the CSV.
  * "Complaint ID" is a number -> LongType.
  * Everything else is categorical or free text -> StringType.
  * "Timely response?" and "Consumer disputed?" are "Yes"/"No"/"N/A" strings in the
    raw layer; converting them to booleans is a curated-layer decision (TODO).

Three CSV columns are not in the API field reference table but are in the bulk file:
"Consumer complaint narrative", "Consumer consent provided?", "Consumer disputed?".
"""

from __future__ import annotations

from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType

# Exact CSV header names (raw layer). Nullable everywhere: the raw file has gaps.
RAW_SCHEMA = StructType(
    [
        StructField("Date received", DateType(), True),
        StructField("Product", StringType(), True),
        StructField("Sub-product", StringType(), True),
        StructField("Issue", StringType(), True),
        StructField("Sub-issue", StringType(), True),
        StructField("Consumer complaint narrative", StringType(), True),
        StructField("Company public response", StringType(), True),
        StructField("Company", StringType(), True),
        StructField("State", StringType(), True),
        StructField("ZIP code", StringType(), True),  # string: leading zeros, "XXX" masks
        StructField("Tags", StringType(), True),
        StructField("Consumer consent provided?", StringType(), True),
        StructField("Submitted via", StringType(), True),
        StructField("Date sent to company", DateType(), True),
        StructField("Company response to consumer", StringType(), True),
        StructField("Timely response?", StringType(), True),
        StructField("Consumer disputed?", StringType(), True),
        StructField("Complaint ID", LongType(), True),
    ]
)

RAW_COLUMNS = [f.name for f in RAW_SCHEMA.fields]

# CSV header -> snake_case name used in the curated layer and MongoDB.
# Targets follow the CFPB API field names so CSV and API records share one model.
COLUMN_RENAMES = {
    "Date received": "date_received",
    "Product": "product",
    "Sub-product": "sub_product",
    "Issue": "issue",
    "Sub-issue": "sub_issue",
    "Consumer complaint narrative": "complaint_what_happened",
    "Company public response": "company_public_response",
    "Company": "company",
    "State": "state",
    "ZIP code": "zip_code",
    "Tags": "tags",
    "Consumer consent provided?": "consumer_consent_provided",
    "Submitted via": "submitted_via",
    "Date sent to company": "date_sent_to_company",
    "Company response to consumer": "company_response",
    "Timely response?": "timely",
    "Consumer disputed?": "consumer_disputed",
    "Complaint ID": "complaint_id",
}

# Options for spark.read.csv that match the CFPB file format.
# Narratives contain line breaks and quotes, hence multiLine + escape='"'.
CSV_READ_OPTIONS = {
    "header": "true",
    "multiLine": "true",
    "quote": '"',
    "escape": '"',
    "dateFormat": "yyyy-MM-dd",
    "mode": "PERMISSIVE",
    "encoding": "UTF-8",
}

# TODO(Malak): add CURATED_SCHEMA (snake_case, booleans, ingestion metadata columns
#              such as source, ingested_at, run_id) once the Spark job is designed.
# TODO(Malak): add a `_corrupt_record` column variant for quarantine handling.
