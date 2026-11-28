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
    -  agg_overview              one document of headline numbers (queries.overview)
       quality_reports           copy of the Spark data-quality reports in MinIO
                                 (cfpb/quality/run_id=<id>.json), _id = run_id
       raw_manifest              one document per object under MinIO raw/ (name, size,
                                 last modified, stored metadata such as sha256 / source /
                                 run_id / source-etag), _id = object name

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


def _swap_collection(db, name: str, docs: list[dict]) -> int:
    """Write docs to `name` in one swap: readers never see a half-built collection.

    The documents go to `<name>__tmp`, which is then renamed over `name`. With no
    documents the collection is simply dropped. Returns the number of documents.
    """
    tmp = f"{name}__tmp"
    db[tmp].drop()
    if docs:
        db[tmp].insert_many(docs)
        db[tmp].rename(name, dropTarget=True)
    else:
        db[name].drop()
    return len(docs)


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


def raw_manifest_rows(client) -> list[dict]:
    """One row per object under MinIO `raw/` (the `.keep` placeholders are ignored).

    Each row: object name, `kind` (historical / api / ...: the folder after raw/),
    size_bytes, last_modified, and every piece of user metadata stored with the
    object at upload time (e.g. sha256, source, run_id, source-etag), with "-" in
    the key replaced by "_" (source-etag -> source_etag). API pages carry no metadata.
    """
    rows = []
    for obj in client.list_objects(minio_client.bucket_name(), prefix=RAW_PREFIX, recursive=True):
        name = obj.object_name
        if name.rsplit("/", 1)[-1] == ".keep":
            continue
        folder = name[len(RAW_PREFIX):].split("/", 1)
        row = {
            "_id": name,
            "object": name,
            "kind": folder[0] if len(folder) > 1 else None,
            "size_bytes": int(obj.size),
            "last_modified": obj.last_modified,
        }
        meta = minio_client.object_metadata(client, name)
        row.update({key.replace("-", "_"): value for key, value in sorted(meta.items())})
        rows.append(row)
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
    "overview": build_overview,
    "quality": build_quality_reports,
    "raw_manifest": build_raw_manifest,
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
