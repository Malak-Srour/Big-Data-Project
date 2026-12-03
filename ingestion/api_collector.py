"""Scheduled incremental collector using the CFPB Consumer Complaint Database API.

API docs:  https://cfpb.github.io/api/ccdb/api.html
Spec:      https://raw.githubusercontent.com/cfpb/ccdb5-api/main/swagger-config.yaml

How a run works:
    1. Read the high-water mark (state/high_water_mark.json): the latest
       "date_received" already in the raw layer. On the very first run without a
       mark, pass --since YYYY-MM-DD.
    2. Re-read an OVERLAP window (default 3 days before the mark): complaints are
       published with delays, so the last days are often incomplete. Duplicates
       this creates are removed by the Spark job (dedupe on complaint_id).
    3. Query one day at a time (date_received_min inclusive, date_received_max
       exclusive), 100 records per page (API maximum), using `frm` offsets.
       One day of Debt collection complaints stays far below the API's
       10,000-result window; if a day ever exceeds it, the run says so in the log.
    4. Save every response page UNCHANGED (exact bytes) to
           raw/api/ingest_date=YYYY-MM-DD/run_id=<id>/page_00001.json
    5. Retry 429 / 5xx / network errors with exponential backoff (honours Retry-After).
       Other errors stop the run at once. HTTP 403 means the server refuses our
       (honestly identified) client: the run ends "blocked" (exit code 3) and the
       scheduler falls back to the daily bulk snapshot (ingestion/historical_load.py).
    6. Write a run log (also for a blocked or failed run: window, pagination state,
       HTTP statuses and retries, stored pages with SHA-256, result, next mark);
       advance the high-water mark ONLY if the whole run succeeded.

Exit codes:
    0  success ("[api_collector] result=unchanged" is printed when no page was found)
    2  failed (no high-water mark, retries exhausted, unexpected HTTP status, ...)
    3  blocked: the API answered HTTP 403 (access refused); the run log says "failed"

Batch only (no streaming): scheduled once a day by ingestion/scheduler.py.

Usage (inside the pipeline container):
    python -m ingestion.api_collector                     # continue from the high-water mark
    python -m ingestion.api_collector --since 2025-11-01  # first run / backfill
    python -m ingestion.api_collector --since 2025-11-01 --until 2025-11-08
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from datetime import date, timedelta
from typing import Callable

import requests

from ingestion.common import minio_client
from ingestion.common.state import (
    RunLog,
    advance_high_water_mark,
    note_high_water_mark,
    read_high_water_mark,
    utc_now,
)

API_URL = os.getenv(
    "CFPB_API_URL",
    "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/",
)
PRODUCT = os.getenv("CFPB_PRODUCT", "Debt collection")
PAGE_SIZE = 100            # API maximum (spec: size <= 100)
RESULT_WINDOW = 10_000     # OpenSearch default max_result_window
OVERLAP_DAYS = int(os.getenv("CFPB_API_OVERLAP_DAYS", "3"))
USER_AGENT = "cfpb-debt-collection-student-project/0.1 (university coursework)"
RETRY_STATUSES = {429, 500, 502, 503, 504}


class CollectorError(RuntimeError):
    pass


class AccessBlocked(CollectorError):
    """The API refused access (HTTP 403). Retrying does not help; we never disguise the client."""


EXIT_FAILED = 2
EXIT_BLOCKED = 3


# --------------------------------------------------------------------------- HTTP
def _note_status(http: dict, status) -> None:
    """Record one answer (HTTP status, or the network error name) in the run-log stats."""
    http["last_status"] = status
    counts = http.setdefault("status_counts", {})
    counts[str(status)] = counts.get(str(status), 0) + 1


def fetch_page(
    session: requests.Session,
    params: dict,
    max_attempts: int = 5,
    backoff_s: float = 2.0,
    sleep: Callable[[float], None] = time.sleep,
    http: dict | None = None,
) -> requests.Response:
    """GET one page with timeout, retries and exponential backoff.

    ``http`` (optional, e.g. the run log) is updated on every request, also when the
    run fails: "requests", "retries", "last_status" and "status_counts" (HTTP status
    or network error name -> how many times).
    """
    http = {} if http is None else http
    for key in ("requests", "retries"):
        http.setdefault(key, 0)
    for attempt in range(1, max_attempts + 1):
        http["requests"] += 1
        http["retries"] += int(attempt > 1)
        try:
            response = session.get(API_URL, params=params, timeout=60, headers={"User-Agent": USER_AGENT})
        except requests.RequestException as exc:  # network error: retry
            error = f"{type(exc).__name__}: {exc}"
            _note_status(http, type(exc).__name__)
        else:
            _note_status(http, response.status_code)
            if response.status_code == 200:
                return response
            if response.status_code == 403:
                raise AccessBlocked(
                    f"API returned HTTP 403 for {params} (access refused, not retried). "
                    "The CFPB server blocks automated clients from this network; "
                    "use the daily bulk snapshot instead (python -m ingestion.historical_load)."
                )
            if response.status_code not in RETRY_STATUSES:
                raise CollectorError(
                    f"API returned HTTP {response.status_code} for {params} (not retried)."
                )
            error = f"HTTP {response.status_code}"
            retry_after = response.headers.get("Retry-After", "")
            if retry_after.isdigit():
                sleep(float(retry_after))
                continue
        if attempt == max_attempts:
            raise CollectorError(f"giving up after {max_attempts} attempts: {error}")
        wait = backoff_s * 2 ** (attempt - 1)
        print(f"  {error}; retry {attempt}/{max_attempts - 1} in {wait:.0f}s")
        sleep(wait)
    raise AssertionError("unreachable")


def day_params(day: date, frm: int, product: str = PRODUCT) -> dict:
    return {
        "product": product,
        "date_received_min": day.isoformat(),                       # inclusive
        "date_received_max": (day + timedelta(days=1)).isoformat(),  # exclusive
        "size": PAGE_SIZE,
        "frm": frm,
        "sort": "created_date_asc",
        "no_aggs": "true",
        "no_highlight": "true",
    }


# --------------------------------------------------------------------------- collection
def collect(
    client,
    start: date,
    end: date,
    run_id: str,
    session: requests.Session | None = None,
    pause_s: float = 0.5,
    sleep: Callable[[float], None] = time.sleep,
    stats: dict | None = None,
) -> dict:
    """Collect every page for days in [start, end). Returns run statistics.

    ``stats`` (optional, e.g. the run log details) is filled in place while the run
    goes, so a failed run still shows how far it got: "pagination" = the day and
    `frm` offset of the request in progress and the last completed day; "page_objects"
    = every stored page with its record count and SHA-256; "http" = request counts.
    """
    session = session or requests.Session()
    prefix = f"raw/api/ingest_date={utc_now().date().isoformat()}/run_id={run_id}/"
    stats = {} if stats is None else stats
    stats.update({"start": start.isoformat(), "end_exclusive": end.isoformat(), "days": 0, "pages": 0,
                  "records": 0, "max_date_received": None, "truncated_days": [], "prefix": prefix,
                  "pagination": {"day": None, "frm": None, "last_completed_day": None},
                  "page_objects": [], "http": stats.get("http", {})})

    day = start
    while day < end:
        frm = 0
        while True:
            stats["pagination"].update(day=day.isoformat(), frm=frm)
            response = fetch_page(session, day_params(day, frm), sleep=sleep, http=stats["http"])
            payload = response.json()
            hits = payload.get("hits", {}).get("hits", [])
            total = payload.get("hits", {}).get("total", {})
            total = total.get("value", 0) if isinstance(total, dict) else int(total or 0)

            if hits:  # store unchanged; empty pages are not stored
                stats["pages"] += 1
                name = f"{prefix}page_{stats['pages']:05d}.json"
                minio_client.upload_bytes(client, response.content, name, content_type="application/json")
                stats["page_objects"].append({"object": name, "records": len(hits),
                                              "sha256": hashlib.sha256(response.content).hexdigest()})
                stats["records"] += len(hits)
                for hit in hits:
                    d = (hit.get("_source", {}).get("date_received") or "")[:10]
                    if d and (stats["max_date_received"] is None or d > stats["max_date_received"]):
                        stats["max_date_received"] = d

            frm += PAGE_SIZE
            if len(hits) < PAGE_SIZE or frm >= min(total, RESULT_WINDOW):
                if total > RESULT_WINDOW:
                    stats["truncated_days"].append(day.isoformat())
                break
            sleep(pause_s)  # be polite to a public API
        stats["days"] += 1
        stats["pagination"]["last_completed_day"] = day.isoformat()
        print(f"  {day}: {total} complaints")
        day += timedelta(days=1)
    return stats


def resolve_window(client, since: date | None, until: date | None) -> tuple[date, date]:
    """[start, end) to collect: explicit --since, else high-water mark minus overlap."""
    end = until or (utc_now().date() + timedelta(days=1))  # include today
    if since:
        return since, end
    mark = read_high_water_mark(client)
    if mark is None:
        raise CollectorError("No high-water mark yet: run historical_load first, or pass --since YYYY-MM-DD.")
    return mark - timedelta(days=OVERLAP_DAYS), end


def run(since: date | None = None, until: date | None = None, client=None, session=None,
        sleep: Callable[[float], None] = time.sleep) -> dict:
    """One collection run. Returns the run-log details.

    The run log (brief section 5.2) records: run id, start/end (RunLog); the endpoint
    and the non-secret request parameters; the requested window and the high-water
    mark it came from; the pagination state; HTTP statuses and retries; the stored
    page objects with record counts and SHA-256; the final result ("collected",
    "unchanged", "blocked" or "failed") and the high-water mark for the next run.
    """
    client = client or minio_client.get_client()
    with RunLog(client, step="api_collector", on_exit=note_high_water_mark) as log:
        mark = read_high_water_mark(client)
        log.details.update(
            result="failed",  # until the run ends well
            endpoint=API_URL,
            request_params={k: v for k, v in day_params(date.today(), 0).items()
                            if k not in ("date_received_min", "date_received_max", "frm")},
            high_water_mark_used=mark.isoformat() if mark else None,
        )
        start, end = resolve_window(client, since, until)
        log.details["requested_window"] = {
            "start": start.isoformat(), "end_exclusive": end.isoformat(),
            "from": "--since" if since else f"high-water mark - {OVERLAP_DAYS} days overlap"}
        print(f"[api_collector] collecting {PRODUCT!r} from {start} to {end} (exclusive)")
        try:
            stats = collect(client, start, end, log.run_id, session=session, sleep=sleep, stats=log.details)
        except AccessBlocked:
            log.details["result"] = "blocked"
            raise
        log.details["result"] = "collected" if stats["pages"] else "unchanged"
        # Reached only if every page succeeded: now it's safe to advance the mark.
        if stats["max_date_received"]:
            log.details["high_water_mark_advanced"] = advance_high_water_mark(
                client, date.fromisoformat(stats["max_date_received"]), "api", log.run_id
            )
        return log.details


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Incremental CFPB API collector -> cfpb/raw/api/.")
    parser.add_argument("--since", type=date.fromisoformat, help="first day to collect (YYYY-MM-DD)")
    parser.add_argument("--until", type=date.fromisoformat, help="stop before this day (exclusive)")
    args = parser.parse_args(argv)
    try:
        details = run(args.since, args.until)
    except AccessBlocked as exc:
        print(f"[api_collector] BLOCKED: {exc}", file=sys.stderr)
        return EXIT_BLOCKED
    except CollectorError as exc:
        print(f"[api_collector] FAILED: {exc}", file=sys.stderr)
        return EXIT_FAILED
    print(json.dumps({k: details[k] for k in ("days", "pages", "records", "max_date_received")}))
    if details["pages"] == 0:
        print("[api_collector] result=unchanged")  # read by the scheduler: nothing new
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
