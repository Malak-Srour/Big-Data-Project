"""Explicit PySpark schema for the CFPB Consumer Complaint Database bulk CSV.

Source: https://cfpb.github.io/api/ccdb/fields.html (field reference) and the
header of https://files.consumerfinance.gov/ccdb/complaints.csv.zip.

Why an explicit schema (instead of ``inferSchema``)?
  * inference scans the whole multi-GB file twice - slow;
  * inferred types change between files, which breaks incremental runs;
  * we want malformed rows to be *detected* (and quarantined), not silently cast.

Column order matters: Spark maps CSV columns to the schema BY POSITION, so this
list must follow the CSV header exactly. ``CSV_READ_OPTIONS`` sets
``enforceSchema=false``, so Spark compares the header NAMES with this schema and
fails loudly if CFPB changes the layout again (instead of shifting columns silently).

Types:
  * "Date received" / "Date sent to company" are ISO dates (yyyy-MM-dd) in the CSV.
  * "Complaint ID" is a number -> LongType.
  * Everything else is categorical or free text -> StringType.
  * "Timely response?" is "Yes"/"No" in the raw layer; the curated layer makes it a boolean.

Format change (checked on the file downloaded 2026-11-21): the bulk CSV now has
15 columns. "Consumer complaint narrative", "Consumer consent provided?" and
"Consumer disputed?" are no longer exported. They stay in the curated contract
(``RETIRED_COLUMN_RENAMES``) as always-null columns, so downstream code is unaffected.
"""

from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Exact CSV header names (raw layer). Nullable everywhere: the raw file has gaps.
RAW_SCHEMA = StructType(
    [
        StructField("Date received", DateType(), True),
        StructField("Product", StringType(), True),
        StructField("Sub-product", StringType(), True),
        StructField("Issue", StringType(), True),
        StructField("Sub-issue", StringType(), True),
        StructField("Company public response", StringType(), True),
        StructField("Company", StringType(), True),
        StructField("State", StringType(), True),
        StructField("ZIP code", StringType(), True),  # string: leading zeros, "XXX" masks
        StructField("Tags", StringType(), True),
        StructField("Submitted via", StringType(), True),
        StructField("Date sent to company", DateType(), True),
        StructField("Company response to consumer", StringType(), True),
        StructField("Timely response?", StringType(), True),
        StructField("Complaint ID", LongType(), True),
    ]
)

RAW_COLUMNS = [f.name for f in RAW_SCHEMA.fields]

# CSV header -> snake_case name used in the curated layer and MongoDB.
# Targets follow the CFPB API field names so CSV and API records share one model.
CSV_COLUMN_RENAMES = {
    "Date received": "date_received",
    "Product": "product",
    "Sub-product": "sub_product",
    "Issue": "issue",
    "Sub-issue": "sub_issue",
    "Company public response": "company_public_response",
    "Company": "company",
    "State": "state",
    "ZIP code": "zip_code",
    "Tags": "tags",
    "Submitted via": "submitted_via",
    "Date sent to company": "date_sent_to_company",
    "Company response to consumer": "company_response",
    "Timely response?": "timely",
    "Complaint ID": "complaint_id",
}
# Columns CFPB no longer exports in the bulk CSV. Kept in the contract as null columns.
RETIRED_COLUMN_RENAMES = {
    "Consumer complaint narrative": "complaint_what_happened",
    "Consumer consent provided?": "consumer_consent_provided",
    "Consumer disputed?": "consumer_disputed",
}
# All 18 names (current + retired). Renaming with this dict is safe on any CSV
# version: names that are not present are simply skipped.
COLUMN_RENAMES = {**CSV_COLUMN_RENAMES, **RETIRED_COLUMN_RENAMES}

# Options for spark.read.csv that match the CFPB file format.
# Free-text fields can contain line breaks and quotes, hence multiLine + escape='"'.
CSV_READ_OPTIONS = {
    "header": "true",
    "enforceSchema": "false",  # check header names against RAW_SCHEMA (fail on a layout change)
    "multiLine": "true",
    "quote": '"',
    "escape": '"',
    "dateFormat": "yyyy-MM-dd",
    "mode": "PERMISSIVE",
    "encoding": "UTF-8",
}

# Spark puts a row it cannot parse (wrong column count, bad date/number) into this
# extra column instead of failing the job; such rows are quarantined as "malformed_row".
CORRUPT_RECORD_COLUMN = "_corrupt_record"
RAW_SCHEMA_WITH_CORRUPT = StructType(
    RAW_SCHEMA.fields + [StructField(CORRUPT_RECORD_COLUMN, StringType(), True)]
)
CSV_READ_OPTIONS_WITH_CORRUPT = {**CSV_READ_OPTIONS, "columnNameOfCorruptRecord": CORRUPT_RECORD_COLUMN}

# ---------------------------------------------------------------------------
# CFPB API records (hits.hits[]._source). Read every field as string and cast
# ourselves, so an API format change shows up as a quarantined row, not a crash.
# Field names already match the curated names.
# Spec: https://raw.githubusercontent.com/cfpb/ccdb5-api/main/swagger-config.yaml
# ---------------------------------------------------------------------------
API_SOURCE_SCHEMA = StructType([StructField(c, StringType(), True) for c in COLUMN_RENAMES.values()])
API_PAGE_SCHEMA = StructType(
    [
        StructField(
            "hits",
            StructType(
                [StructField("hits", ArrayType(StructType([StructField("_source", API_SOURCE_SCHEMA, True)])), True)]
            ),
            True,
        )
    ]
)

# ---------------------------------------------------------------------------
# Curated layer = THE CONTRACT with the database/dashboard side
# (docs/work_plan_*.md section 4.1). Change only via a PR approved by both.
# ---------------------------------------------------------------------------
CURATED_SCHEMA = StructType(
    [
        StructField("complaint_id", LongType(), False),
        StructField("date_received", DateType(), False),
        StructField("date_sent_to_company", DateType(), True),
        StructField("product", StringType(), True),
        StructField("sub_product", StringType(), True),
        StructField("issue", StringType(), True),
        StructField("sub_issue", StringType(), True),
        StructField("company", StringType(), True),
        StructField("state", StringType(), True),
        StructField("zip_code", StringType(), True),
        StructField("company_response", StringType(), True),
        StructField("company_public_response", StringType(), True),
        StructField("timely", BooleanType(), True),
        StructField("consumer_disputed", StringType(), True),
        StructField("consumer_consent_provided", StringType(), True),
        StructField("submitted_via", StringType(), True),
        StructField("tags", ArrayType(StringType()), True),
        StructField("complaint_what_happened", StringType(), True),
        StructField("_source", StringType(), False),
        StructField("_run_id", StringType(), True),
        StructField("_ingested_at", TimestampType(), True),
        # Derived in transform.to_curated (not in the source):
        #   year_month          "YYYY-MM" of date_received (monthly charts, the monthly cube)
        #   processing_lag_days days from date_received to date_sent_to_company = the CFPB
        #                       ROUTING lag (how fast the complaint reached the company).
        #                       It is NOT the time the company took to resolve it.
        #                       Null when date_sent_to_company is null; never negative
        #                       ("sent before received" rows are quarantined).
        StructField("year_month", StringType(), False),
        StructField("processing_lag_days", IntegerType(), True),
    ]
)
CURATED_COLUMNS = [f.name for f in CURATED_SCHEMA.fields]
DERIVED_COLUMNS = ["year_month", "processing_lag_days"]
PARTITION_COLUMNS = ["year", "month"]

# Columns that hold free text / categories (trimmed, "" -> null).
STRING_COLUMNS = [
    f.name for f in CURATED_SCHEMA.fields
    if isinstance(f.dataType, StringType) and not f.name.startswith("_") and f.name not in DERIVED_COLUMNS
]

# 2-letter codes that appear in CFPB data: 50 states, DC, territories,
# freely associated states and military mail codes. Anything else -> quarantine.
VALID_STATE_CODES = frozenset(
    """AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV
    NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC
    PR GU VI AS MP UM FM MH PW AA AE AP""".split()
)
