"""Pre-aggregated collections for the dashboard (step 4 of the daily batch).

The dashboard reads these small collections instead of scanning 1.2M complaints
on every click. They are rebuilt from `complaints` after every load.

Run:  docker compose exec pipeline python -m database.aggregates

Each section of docs/questions.md has its own builder (see database/queries.py).
A builder that is still a placeholder (NotImplementedError) or whose source is
not reachable (BuilderSkipped) is reported as "skipped", so the others still run.

Collections (the agg_* documents also have `window_start`, `window_end`, `built_at`):
    A  agg_issue                 Q1: issue share (M1), + with/without issue totals
       agg_sub_issue             Q1: sub-issue share, overall and within its issue (M2)
       agg_sub_issue_monthly     Q2: monthly count + share of the month, top 5 sub-issues (M3)
       agg_issue_by_sub_product  Q3: issue share per type of debt (M4)
    B  agg_state                 Q4: count + per 100k residents per state
       agg_state_issue_mix       Q5: issue share state vs national
    C  agg_response              Q6: response shares + relief, national + per state
       agg_timely                Q7: timely rate overall / per state / per month
       agg_response_by_issue     Q8: response shares + relief per issue
    D  agg_monthly               M11: complaints per month, month-on-month + year-on-year change
       agg_yearly                M12: complaints per year (complete_year flag, monthly average)
       agg_channel               M13: share per submission channel (+ with/without channel)
       agg_channel_yearly        M13: channel shares per year
       agg_lag                   M14: processing lag (one document: mean, median, p90, shares)
       agg_lag_monthly           M15: processing lag per month
       agg_cube_monthly          Spark's monthly cube (MinIO aggregates/monthly_cube/, Parquet):
                                 additive measures per month, state, issue, type of debt and
                                 channel, for the dashboard filters; index on year_month
    -  agg_overview              one document of headline numbers (queries.overview)
       quality_reports           copy of the Spark data-quality reports in MinIO
                                 (cfpb/quality/run_id=<id>.json), _id = run_id
       raw_manifest              one document per object under MinIO raw/ (name, kind, size,
                                 last modified, stored metadata such as sha256 / source /
                                 run_id / source-etag), _id = object name; a snapshot ZIP's
                                 row also has the values of its manifest.json (row counts,
                                 CSV size + SHA-256), its .csv.gz / manifest.json rows have
                                 their own kind and point to it (`snapshot`)

Every collection except quality_reports is written to a temporary collection first
and then renamed over the old one, so readers never see a half-built collection.
quality_reports is upserted on run_id instead (reports are only ever added).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from minio.error import S3Error
from urllib3.exceptions import HTTPError

from database import queries
from ingestion.common import minio_client

QUALITY_PREFIX = "quality/"
RAW_PREFIX = "raw/"


class BuilderSkipped(Exception):
    """A builder could not run (e.g. MinIO is down); the message says why."""


def _swap_collection(db, name: str, docs, indexes: list | None = None, batch_size: int = 10_000) -> int:
    """Write docs to `name` in one swap: readers never see a half-built collection.

    The documents (a list or any iterable, inserted batch_size at a time) go to
    `<name>__tmp`, which gets the `indexes` (lists of (field, direction) keys) and
    is then renamed over `name` (indexes move with it). With no documents the
    collection is simply dropped. Returns the number of documents.
    """
    tmp = f"{name}__tmp"
    db[tmp].drop()
    count, batch = 0, []
    for doc in docs:
        batch.append(doc)
        if len(batch) >= batch_size:
            db[tmp].insert_many(batch)
            count, batch = count + len(batch), []
    if batch:
        db[tmp].insert_many(batch)
        count += len(batch)
    if count:
        for keys in indexes or []:
            db[tmp].create_index(keys)
        db[tmp].rename(name, dropTarget=True)
    else:
        db[name].drop()
    return count


def _replace_collection(db, name: str, rows: list[dict], window, built_at) -> int:
    """Swap in `rows`, each stamped with the analysis window and the build time."""
    start, end = window
    docs = [{**r, "window_start": start, "window_end": end, "built_at": built_at} for r in rows]
    return _swap_collection(db, name, docs)


def build_sub_issue_aggregates(db, window, built_at) -> dict:
    """Section A: agg_issue + agg_sub_issue (Q1), agg_sub_issue_monthly (Q2),
    agg_issue_by_sub_product (Q3)."""
    start, end = window
    q1 = queries.top_sub_issues(db, start, end, limit=None)
    # The Q1 denominators and null counts are copied on every row, so each
    # document says by itself what its share is a share of (metrics.md R4).
    issues = [{**r, "with_issue": q1["with_issue"], "without_issue": q1["without_issue"]}
              for r in q1["issues"]]
    sub_issues = [{**r, "with_sub_issue": q1["with_sub_issue"],
                   "without_sub_issue": q1["without_sub_issue"]} for r in q1["sub_issues"]]
    return {
        "agg_issue": _replace_collection(db, "agg_issue", issues, window, built_at),
        "agg_sub_issue": _replace_collection(db, "agg_sub_issue", sub_issues, window, built_at),
        "agg_sub_issue_monthly": _replace_collection(
            db, "agg_sub_issue_monthly", queries.sub_issue_trend(db, start=start, end=end),
            window, built_at),
        "agg_issue_by_sub_product": _replace_collection(
            db, "agg_issue_by_sub_product", queries.issue_mix_by_sub_product(db, start, end),
            window, built_at),
    }


def build_state_aggregates(db, window, built_at) -> dict:
    """Section B: agg_state (Q4) and agg_state_issue_mix (Q5)."""
    start, end = window
    return {
        "agg_state": _replace_collection(
            db, "agg_state", queries.complaints_by_state(db, start, end), window, built_at),
        "agg_state_issue_mix": _replace_collection(
            db, "agg_state_issue_mix", queries.issue_mix_vs_national(db, start, end),
            window, built_at),
    }


def build_response_aggregates(db, window, built_at) -> dict:
    """Section C: agg_response (Q6), agg_timely (Q7), agg_response_by_issue (Q8)."""
    start, end = window
    # Q6: one national row (state = None, scope "national") + one row per state.
    national = {"scope": "national", "state": None, **queries.response_categories(db, start, end)}
    per_state = [{"scope": "state", **r} for r in queries.responses_by_state(db, start, end)
                 if r["state"] is not None]
    # Q7: overall, by state and by month in one collection, told apart by `by`.
    timely = [{"by": by or "overall", **r}
              for by in (None, "state", "month")
              for r in queries.timely_rate(db, start, end, by=by)]
    return {
        "agg_response": _replace_collection(
            db, "agg_response", [national, *per_state], window, built_at),
        "agg_timely": _replace_collection(db, "agg_timely", timely, window, built_at),
        "agg_response_by_issue": _replace_collection(
            db, "agg_response_by_issue", queries.response_by_issue(db, start, end),
            window, built_at),
    }


def build_volume_aggregates(db, window, built_at) -> dict:
    """Section D: agg_monthly (M11: month, MoM, YoY) and agg_yearly (M12, partial years flagged)."""
    start, end = window
    return {
        "agg_monthly": _replace_collection(
            db, "agg_monthly", queries.monthly_volume(db, start, end), window, built_at),
        "agg_yearly": _replace_collection(
            db, "agg_yearly", queries.yearly_volume(db, start, end), window, built_at),
    }


def build_channel_aggregates(db, window, built_at) -> dict:
    """Section D: agg_channel (M13 share per channel) and agg_channel_yearly (share per year)."""
    start, end = window
    channels = queries.complaints_by_channel(db, start, end)
    # The denominator and the null count are copied on every row (R4), like agg_issue.
    rows = [{**r, "with_channel": channels["with_channel"], "without_channel": channels["without_channel"]}
            for r in channels["channels"]]
    return {
        "agg_channel": _replace_collection(db, "agg_channel", rows, window, built_at),
        "agg_channel_yearly": _replace_collection(
            db, "agg_channel_yearly", queries.channel_trend(db, start, end), window, built_at),
    }


def build_lag_aggregates(db, window, built_at) -> dict:
    """Section D: agg_lag (one document, M14) and agg_lag_monthly (M15 per month)."""
    start, end = window
    return {
        "agg_lag": _replace_collection(db, "agg_lag", [queries.processing_lag(db, start, end)],
                                       window, built_at),
        "agg_lag_monthly": _replace_collection(
            db, "agg_lag_monthly", queries.processing_lag_trend(db, start, end), window, built_at),
    }


# ---------------------------------------------------------------------------
# Monthly cube: Spark's aggregates/monthly_cube/ Parquet -> agg_cube_monthly
# ---------------------------------------------------------------------------
CUBE_PREFIX = "aggregates/monthly_cube/"  # written by processing/spark_job.py (transform.CUBE_PATH)
CUBE_COLLECTION = "agg_cube_monthly"


def cube_objects(client) -> list[str]:
    """The Parquet files of the monthly cube in MinIO (empty before the first Spark run)."""
    return [n for n in minio_client.list_objects(client, prefix=CUBE_PREFIX) if n.endswith(".parquet")]


def read_cube_rows(path: str):
    """Yield the cube rows of a Parquet folder as plain dicts (s3a://... or a local path).

    The pipeline image has no Parquet reader besides Spark (no pyarrow), so a local
    Spark session is started for this builder only. It is stopped at the end,
    unless one was already running (e.g. the test session), which is reused.
    toLocalIterator() streams the rows, so the cube never has to fit in memory twice.
    """
    from pyspark.sql import SparkSession

    from processing.spark_job import build_spark

    running = SparkSession.getActiveSession()
    spark = build_spark("cfpb-aggregates-cube", s3=path.startswith("s3a://"))
    try:
        for row in spark.read.parquet(path).toLocalIterator():
            yield row.asDict()
    finally:
        if running is None:
            spark.stop()


def cube_documents(rows, window, built_at):
    """Cube rows -> agg_cube_monthly documents.

    Each document keeps the five dimensions and the additive measures as Spark
    wrote them, plus `in_window` (its month lies inside the analysis window R2/R3,
    the dashboard's default date range) and the usual window / built_at stamps.
    """
    start, end = window
    first, last = f"{start:%Y-%m}", f"{end:%Y-%m}"  # end is exclusive
    for row in rows:
        yield {**row, "in_window": first <= row["year_month"] < last,
               "window_start": start, "window_end": end, "built_at": built_at}


def build_cube(db, window, built_at) -> dict:
    """agg_cube_monthly: the Spark monthly cube, for the dashboard's filters.

    Skipped (other builders go on) when MinIO is down, when there is no cube yet
    (Spark job not run since the cube was added) or when PySpark is missing.
    Swapped in atomically, with an index on year_month.
    """
    try:
        client = minio_client.get_client()
        objects = cube_objects(client)
    except (S3Error, HTTPError, OSError, KeyError) as exc:
        raise BuilderSkipped(f"MinIO not reachable ({type(exc).__name__}: {exc})") from exc
    if not objects:
        raise BuilderSkipped(f"no monthly cube under {CUBE_PREFIX} yet: run the Spark job first")
    try:
        import pyspark  # noqa: F401
    except ImportError as exc:
        raise BuilderSkipped("PySpark is not installed: cannot read the cube Parquet") from exc
    path = f"s3a://{minio_client.bucket_name()}/{CUBE_PREFIX}"
    docs = cube_documents(read_cube_rows(path), window, built_at)
    count = _swap_collection(db, CUBE_COLLECTION, docs, indexes=[[("year_month", 1)]])
    return {CUBE_COLLECTION: count}


def build_overview(db, window, built_at) -> dict:
    """agg_overview: one document with the headline numbers of the dashboard."""
    start, end = window
    row = queries.overview(db, start, end)
    return {"agg_overview": _replace_collection(db, "agg_overview", [row], window, built_at)}


def _run_id(object_name: str, report: dict) -> str:
    """'quality/run_id=20261124T101500Z.json' -> '20261124T101500Z'."""
    file_name = object_name[len(QUALITY_PREFIX):-len(".json")]
    if file_name.startswith("run_id="):
        return file_name[len("run_id="):]
    return report.get("run_id") or file_name


def copy_quality_reports(db, client) -> int:
    """Copy every JSON report under MinIO `quality/` into `quality_reports`.

    Upsert with _id = run_id, so running it again updates instead of duplicating.
    Other files (e.g. the `.keep` placeholder) are ignored. Returns reports copied.
    """
    copied = 0
    for name in minio_client.list_objects(client, prefix=QUALITY_PREFIX):
        if not name.endswith(".json"):
            continue
        report = json.loads(minio_client.download_bytes(client, name))
        run_id = _run_id(name, report)
        db["quality_reports"].replace_one(
            {"_id": run_id}, {**report, "_id": run_id, "object": name}, upsert=True)
        copied += 1
    return copied


def build_quality_reports(db, window, built_at) -> dict:
    """quality_reports: copied from MinIO. If MinIO is down, skip (other builders go on)."""
    try:
        copied = copy_quality_reports(db, minio_client.get_client())
    except (S3Error, HTTPError, OSError, KeyError) as exc:
        # HTTPError/OSError: MinIO not reachable. KeyError: credentials not set.
        raise BuilderSkipped(f"MinIO not reachable ({type(exc).__name__}: {exc})") from exc
    return {"quality_reports": copied}


# Fields of a snapshot's manifest.json copied onto the snapshot's own row.
MANIFEST_FIELDS = ("rows_total", "rows_product", "rows_malformed", "max_date_received",
                   "downloaded_at", "source_used", "source_url", "created_by")


def _manifest_fields(manifest: dict, manifest_name: str) -> dict:
    """The manifest.json values shown on the snapshot ZIP's row (flat, ready for a table)."""
    csv_info = manifest.get("csv") or {}
    return {
        **{f: manifest.get(f) for f in MANIFEST_FIELDS},
        "csv_size_bytes": csv_info.get("size_bytes"),
        "csv_sha256": csv_info.get("sha256"),
        "csv_gz_size_bytes": csv_info.get("gzip_size_bytes"),
        "manifest_object": manifest_name,
    }


def raw_manifest_rows(client) -> list[dict]:
    """One row per object under MinIO `raw/` (the `.keep` placeholders are ignored).

    Each row: object name, `kind`, size_bytes, last_modified, and every piece of
    user metadata stored with the object at upload time (e.g. sha256, source,
    run_id, source-etag), with "-" in the key replaced by "_" (source-etag ->
    source_etag). API pages carry no metadata.

    `kind` is the folder after raw/ (historical, api, ...), except for the two
    companions stored next to each snapshot ZIP (ingestion.historical_load.companion_names):
        historical_extracted   the extracted CSV, gzip-compressed (complaints*.csv.gz)
        historical_manifest    the snapshot's manifest.json
    Companions carry `snapshot` = the ZIP they belong to, and the ZIP's own row gets
    the manifest values (row counts, CSV size and SHA-256, download time, route, ...),
    so the snapshot reads as one line with its numbers, not as three snapshots.
    """
    from ingestion.historical_load import companion_names

    objects = [obj for obj in client.list_objects(minio_client.bucket_name(), prefix=RAW_PREFIX, recursive=True)
               if obj.object_name.rsplit("/", 1)[-1] != ".keep"]
    names = {obj.object_name for obj in objects}
    companions = {}  # companion object -> (kind, snapshot ZIP)
    for name in names:
        if name.startswith(f"{RAW_PREFIX}historical/") and name.endswith(".zip"):
            parts = companion_names(name)
            companions[parts["csv_gz"]] = ("historical_extracted", name)
            companions[parts["manifest"]] = ("historical_manifest", name)

    rows, by_name = [], {}
    for obj in objects:
        name = obj.object_name
        folder = name[len(RAW_PREFIX):].split("/", 1)
        row = {
            "_id": name,
            "object": name,
            "kind": folder[0] if len(folder) > 1 else None,
            "size_bytes": int(obj.size),
            "last_modified": obj.last_modified,
        }
        if name in companions:
            row["kind"], row["snapshot"] = companions[name]
        meta = minio_client.object_metadata(client, name)
        row.update({key.replace("-", "_"): value for key, value in sorted(meta.items())})
        rows.append(row)
        by_name[name] = row

    for name, (kind, snapshot) in companions.items():
        if kind != "historical_manifest" or name not in by_name:
            continue  # snapshots stored before manifests existed have none
        try:
            manifest = json.loads(minio_client.download_bytes(client, name))
            by_name[snapshot].update(_manifest_fields(manifest, name))
        except ValueError as exc:  # a broken manifest must not stop the builder
            by_name[snapshot]["manifest_error"] = f"{type(exc).__name__}: {exc}"
    return rows


def build_raw_manifest(db, window, built_at) -> dict:
    """raw_manifest: list of the raw-layer files in MinIO. If MinIO is down, skip."""
    try:
        rows = raw_manifest_rows(minio_client.get_client())
    except (S3Error, HTTPError, OSError, KeyError) as exc:
        raise BuilderSkipped(f"MinIO not reachable ({type(exc).__name__}: {exc})") from exc
    docs = [{**r, "built_at": built_at} for r in rows]
    return {"raw_manifest": _swap_collection(db, "raw_manifest", docs)}


BUILDERS = {
    "sub_issue": build_sub_issue_aggregates,
    "state": build_state_aggregates,
    "response": build_response_aggregates,
    "volume": build_volume_aggregates,
    "channel": build_channel_aggregates,
    "lag": build_lag_aggregates,
    "overview": build_overview,
    "quality": build_quality_reports,
    "raw_manifest": build_raw_manifest,
    "cube": build_cube,
}


def build_aggregates(db) -> dict:
    """Run every builder on the same analysis window.

    Returns {"window": (start, end), "built": {collection: rows}, "skipped": [...]}.
    A builder that raises NotImplementedError or BuilderSkipped is listed in
    "skipped" (the reason is printed); any other error stops the run.
    """
    window = queries.analysis_window(db)
    built_at = datetime.now(timezone.utc)
    result = {"window": window, "built": {}, "skipped": []}
    for name, builder in BUILDERS.items():
        try:
            result["built"].update(builder(db, window, built_at))
        except NotImplementedError:
            result["skipped"].append(name)
            print(f"[aggregates] {name}: not implemented yet, skipped")
        except BuilderSkipped as exc:
            result["skipped"].append(name)
            print(f"[aggregates] {name}: skipped, {exc}")
    return result


def main() -> int:
    from database.mongo_client import get_database

    result = build_aggregates(get_database())
    start, end = result["window"]
    print(f"[aggregates] window {start:%Y-%m-%d} .. {end:%Y-%m-%d} (end exclusive)")
    for collection, rows in result["built"].items():
        print(f"[aggregates] {collection}: {rows} rows")
    if result["skipped"]:
        print(f"[aggregates] skipped: {', '.join(result['skipped'])}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
