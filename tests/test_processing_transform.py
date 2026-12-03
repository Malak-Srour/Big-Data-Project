"""Unit tests for processing/transform.py and processing/quality.py on tiny hand-made rows."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from processing import quality, transform
from processing.schema import (
    API_PAGE_SCHEMA,
    CSV_READ_OPTIONS_WITH_CORRUPT,
    CURATED_COLUMNS,
    RAW_SCHEMA_WITH_CORRUPT,
)

SAMPLE_CSV = Path(__file__).parent / "sample" / "sample.csv"


def common_row(**overrides) -> dict:
    """One complaint in the common snake_case shape (before standardize)."""
    row = {c: None for c in transform.COMMON_COLUMNS}
    row.update(
        complaint_id=1, date_received=date(2025, 1, 10), date_sent_to_company=date(2025, 1, 10),
        product="Debt collection", sub_product="Medical debt", issue="Attempts to collect debt not owed",
        sub_issue="Debt is not yours", company="Example Co", state="tx", zip_code="77001",
        company_response="Closed with explanation", timely="Yes", consumer_disputed="N/A",
        tags=None, submitted_via="Web",
    )
    row.update(overrides)
    row["_corrupt_record"] = row.pop("_corrupt_record", None)
    return row


def make_df(spark, rows: list[dict], source="historical", run_id="r1", ingested="2025-02-01T00:00:00Z"):
    from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType

    types = {"complaint_id": LongType(), "date_received": DateType(), "date_sent_to_company": DateType()}
    schema = StructType(
        [StructField(c, types.get(c, StringType()), True) for c in transform.COMMON_COLUMNS]
        + [StructField("_corrupt_record", StringType(), True)]
    )
    df = spark.createDataFrame([tuple(r[f.name] for f in schema.fields) for r in rows], schema)
    return transform.add_lineage(df, source, run_id, F.lit(ingested))


# --------------------------------------------------------------------------- standardize
def test_standardize_cleans_values(spark):
    df = make_df(spark, [common_row(company="  Example Co  ", sub_issue="", timely=" no ",
                                    tags="Older American, Servicemember")])
    row = transform.standardize(df).first()
    assert row["company"] == "Example Co"
    assert row["sub_issue"] is None
    assert row["state"] == "TX"
    assert row["timely"] is False
    assert row["tags"] == ["Older American", "Servicemember"]


def test_standardize_empty_tags_become_empty_array(spark):
    row = transform.standardize(make_df(spark, [common_row(tags=None)])).first()
    assert row["tags"] == []


def test_filter_product_keeps_only_debt_collection(spark):
    df = make_df(spark, [common_row(complaint_id=1), common_row(complaint_id=2, product="Mortgage")])
    assert [r.complaint_id for r in transform.filter_product(df, "Debt collection").collect()] == [1]


# --------------------------------------------------------------------------- validate
@pytest.mark.parametrize(
    "overrides, reason",
    [
        ({"complaint_id": None}, "missing_complaint_id"),
        ({"date_received": None}, "missing_date_received"),
        ({"date_sent_to_company": date(2025, 1, 1)}, "sent_before_received"),
        ({"state": "ZZ"}, "unknown_state"),
        ({"_corrupt_record": "bad,line"}, "malformed_row"),
    ],
)
def test_validate_rules(spark, overrides, reason):
    df = transform.standardize(make_df(spark, [common_row(**overrides)]))
    valid, quarantine = transform.validate(df)
    assert valid.count() == 0
    assert quarantine.first()[transform.REASON] == reason


def test_validate_keeps_good_rows_and_null_state(spark):
    df = transform.standardize(make_df(spark, [common_row(), common_row(complaint_id=2, state=None)]))
    valid, quarantine = transform.validate(df)
    assert valid.count() == 2 and quarantine.count() == 0


def test_validate_lists_every_failed_rule(spark):
    df = transform.standardize(make_df(spark, [common_row(complaint_id=None, state="ZZ")]))
    _, quarantine = transform.validate(df)
    assert quarantine.first()[transform.REASON] == "missing_complaint_id;unknown_state"


# --------------------------------------------------------------------------- dedupe + contract
def test_deduplicate_keeps_latest_ingestion(spark):
    old = make_df(spark, [common_row(company_response="In progress")], ingested="2025-01-15T00:00:00Z")
    new = make_df(spark, [common_row(company_response="Closed with explanation")],
                  source="api", run_id="20250201T000000Z-a", ingested="2025-02-01T00:00:00Z")
    out = transform.deduplicate(old.unionByName(new)).collect()
    assert len(out) == 1
    assert out[0]["company_response"] == "Closed with explanation" and out[0]["_source"] == "api"


def test_deduplicate_prefers_api_on_equal_timestamps(spark):
    hist = make_df(spark, [common_row()], source="historical", ingested="2025-02-01T00:00:00Z")
    api = make_df(spark, [common_row()], source="api", ingested="2025-02-01T00:00:00Z")
    assert transform.deduplicate(hist.unionByName(api)).first()["_source"] == "api"


def test_to_curated_matches_contract(spark):
    curated = transform.to_curated(transform.standardize(make_df(spark, [common_row()])))
    assert curated.columns == CURATED_COLUMNS + ["year", "month"]
    row = curated.first()
    assert (row["year"], row["month"]) == (2025, 1)
    assert dict(curated.dtypes)["timely"] == "boolean"
    assert dict(curated.dtypes)["tags"] == "array<string>"


# --------------------------------------------------------------------------- inputs
def test_from_raw_csv_on_sample(spark):
    raw = spark.read.options(**CSV_READ_OPTIONS_WITH_CORRUPT).schema(RAW_SCHEMA_WITH_CORRUPT).csv(str(SAMPLE_CSV))
    df = transform.from_raw_csv(raw)
    assert df.columns == transform.COMMON_COLUMNS + ["_corrupt_record"]
    assert df.where(F.col("_corrupt_record").isNotNull()).count() == 0


def test_from_api_pages_types_and_lineage(spark):
    page = {"hits": {"hits": [
        {"_source": {"complaint_id": "123", "date_received": "2025-03-04T12:00:00-05:00",
                     "date_sent_to_company": "2025-03-04T12:00:00-05:00", "product": "Debt collection",
                     "state": "CA", "timely": "Yes", "tags": None}},
        {"_source": {"complaint_id": "not-a-number", "date_received": "2025-03-05",
                     "product": "Debt collection"}},
    ]}}
    import json
    pages = spark.read.schema(API_PAGE_SCHEMA).json(spark.sparkContext.parallelize([json.dumps(page)]))
    rows = {r["date_received"]: r for r in transform.from_api_pages(pages).collect()}
    good, bad = rows[date(2025, 3, 4)], rows[date(2025, 3, 5)]
    assert good["complaint_id"] == 123 and good["_corrupt_record"] is None
    assert bad["complaint_id"] is None and bad["_corrupt_record"] is not None


# --------------------------------------------------------------------------- quality report
def test_quality_report(spark):
    rows = transform.standardize(make_df(spark, [
        common_row(complaint_id=1), common_row(complaint_id=1),          # duplicate
        common_row(complaint_id=2), common_row(complaint_id=3, state="ZZ"),
    ]))
    valid, quarantine = transform.validate(rows)
    curated = transform.to_curated(transform.deduplicate(valid))
    report = quality.build_report(
        run_id="t", rows_read={"historical": 4}, rows_product=4, quarantine=quarantine,
        rows_valid=valid.count(), curated=curated, rows_curated=curated.count(),
        max_quarantine_share=0.5,
    )
    assert report["rows_quarantined"] == 1
    assert report["quarantined_by_reason"]["unknown_state"] == 1
    assert report["duplicates_removed"] == 1
    assert report["rows_curated"] == 2
    assert report["passed"] is True
    assert report["null_rate"]["company"] == 0.0


# --------------------------------------------------------------------------- derived fields
def test_to_curated_derives_year_month_and_lag(spark):
    rows = [common_row(complaint_id=1, date_received=date(2025, 1, 30), date_sent_to_company=date(2025, 2, 4)),
            common_row(complaint_id=2, date_received=date(2025, 3, 1), date_sent_to_company=date(2025, 3, 1)),
            common_row(complaint_id=3, date_received=date(2024, 12, 5), date_sent_to_company=None)]
    curated = transform.to_curated(transform.standardize(make_df(spark, rows)))
    out = {r["complaint_id"]: r for r in curated.collect()}
    assert (out[1]["year_month"], out[1]["processing_lag_days"]) == ("2025-01", 5)   # across a month end
    assert (out[2]["year_month"], out[2]["processing_lag_days"]) == ("2025-03", 0)   # sent the same day
    assert (out[3]["year_month"], out[3]["processing_lag_days"]) == ("2024-12", None)  # no sent date -> null
    assert dict(curated.dtypes)["processing_lag_days"] == "int"
    assert dict(curated.dtypes)["year_month"] == "string"


def test_lag_is_never_negative_after_validation(spark):
    rows = [common_row(complaint_id=1, date_sent_to_company=date(2025, 1, 1)),   # before received
            common_row(complaint_id=2, date_sent_to_company=date(2025, 1, 12))]
    valid, _ = transform.validate(transform.standardize(make_df(spark, rows)))
    curated = transform.to_curated(valid)
    assert [r["processing_lag_days"] for r in curated.collect()] == [2]
    assert quality.lag_summary(curated)["negative"] == 0


# --------------------------------------------------------------------------- monthly cube
def _cube_rows(spark):
    rows = [
        common_row(complaint_id=1, company_response="Closed with monetary relief", timely="Yes",
                   date_sent_to_company=date(2025, 1, 12)),
        common_row(complaint_id=2, company_response="In progress", timely="No"),
        common_row(complaint_id=3, company_response=None, timely=None, date_sent_to_company=None),
        common_row(complaint_id=4, company_response="Closed", state=None),            # old category
        common_row(complaint_id=5, date_received=date(2025, 2, 3), date_sent_to_company=date(2025, 2, 3)),
    ]
    return transform.to_curated(transform.standardize(make_df(spark, rows)))


def test_monthly_cube_measures(spark):
    curated = _cube_rows(spark)
    cube = transform.monthly_cube(curated)
    assert cube.columns[:5] == transform.CUBE_DIMENSIONS
    rows = cube.collect()
    jan_tx = next(r for r in rows if r["year_month"] == "2025-01" and r["state"] == "TX")
    assert jan_tx["complaints"] == 3
    assert (jan_tx["timely_yes"], jan_tx["timely_known"]) == (1, 2)
    assert (jan_tx["resp_monetary_relief"], jan_tx["resp_in_progress"], jan_tx["resp_none"]) == (1, 1, 1)
    assert (jan_tx["lag_sum"], jan_tx["lag_n"]) == (2, 2)                             # 2 + 0, null left out
    jan_null_state = next(r for r in rows if r["year_month"] == "2025-01" and r["state"] is None)
    assert jan_null_state["resp_other"] == 1                                           # kept, own group
    response_cols = list(transform.CUBE_RESPONSE_COLUMNS.values()) + ["resp_other", "resp_none"]
    for r in rows:                                     # every complaint in exactly one response column
        assert sum(r[c] for c in response_cols) == r["complaints"]
    assert sum(r["complaints"] for r in rows) == curated.count()


def test_quality_report_lag_and_cube(spark):
    curated = _cube_rows(spark)
    cube = transform.monthly_cube(curated)
    _, quarantine = transform.validate(transform.standardize(make_df(spark, [common_row()])))
    report = quality.build_report(
        run_id="t", rows_read={"historical": 5}, rows_product=5, quarantine=quarantine,
        rows_valid=5, curated=curated, rows_curated=5, cube=cube,
    )
    lag = report["processing_lag_days"]
    assert (lag["with_value"], lag["without_sent_date"], lag["min"], lag["max"], lag["negative"]) == (4, 1, 0, 2, 0)
    assert report["monthly_cube"] == {"rows": cube.count(), "complaints_sum": 5, "reconciled": True}
    assert report["checks"] == {"quarantine_share_ok": True, "cube_reconciled": True}
    assert report["passed"] is True


def test_quality_gate_fails_when_cube_does_not_reconcile(spark):
    curated = _cube_rows(spark)
    _, quarantine = transform.validate(transform.standardize(make_df(spark, [common_row()])))
    report = quality.build_report(
        run_id="t", rows_read={"historical": 5}, rows_product=5, quarantine=quarantine,
        rows_valid=5, curated=curated, rows_curated=5,
        cube=transform.monthly_cube(curated).limit(1),                      # rows lost on the way
    )
    assert report["checks"]["cube_reconciled"] is False
    assert report["passed"] is False
