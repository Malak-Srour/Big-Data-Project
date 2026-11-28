"""Daily batch scheduler for the incremental pipeline (no streaming).

Runs the steps in order, once a day at PIPELINE_RUN_AT (UTC, "HH:MM", default 02:00):

    1. collect   python -m ingestion.api_collector   new API pages -> raw/api/
    2. process   python -m processing.spark_job      raw -> curated + quarantine + quality
    3. load      python -m database.load_mongo       curated -> MongoDB
    4. aggregate python -m database.aggregates      MongoDB -> dashboard collections (agg_*)

Fallback when the API blocks us:
    The CFPB search API answers HTTP 403 to automated clients like ours (we send an
    honest User-Agent and never disguise it). The collector then ends "blocked"
    (exit code 3). With PIPELINE_SNAPSHOT_FALLBACK=true (default) the scheduler runs

    1b. snapshot python -m ingestion.historical_load  daily bulk file -> raw/historical/

    instead: CFPB publishes the whole database every day as complaints.csv.zip, so
    the newest snapshot contains the same new complaints. Trade-off: a much larger
    download for the same data. The Spark job always recomputes from the newest
    snapshot (+ API pages) and deduplicates on complaint_id.

    If the bulk file download is refused (HTTP 403) or fails too, the snapshot step
    uses the LOCAL INBOX: a copy downloaded by hand in a browser at CFPB_LOCAL_ZIP
    (default data/complaints.csv.zip). Its SHA-256 is compared with the raw layer:
    identical -> "unchanged", new -> uploaded and scanned. No inbox file -> "blocked".
    So the three routes, in order: API -> bulk file URL -> local inbox.
    Measured on our network (2026-11-28): the API answers 403; the file host answers
    403 to HEAD but 200 to GET, so route 2 works (~373 MB per new file).

Nothing new -> no heavy work:
    If the ingestion steps of this run brought nothing new (snapshot "unchanged",
    collect blocked or without pages), process / load / aggregate are skipped and
    the reason is recorded (they take ~40 minutes of laptop CPU). --force runs them.

Catching up after a failed day ("pending" flag in MinIO):
    When an ingestion step brings new data, the scheduler writes
    state/pipeline_pending.json ("the raw layer is ahead of the serving layer").
    It is deleted only when process, load AND aggregate all succeeded in one run.
    While it exists, the heavy steps run even if today's ingestion is "unchanged",
    so a day whose Spark job / load / aggregation failed is caught up the next day.

Behaviour (default steps; "snapshot" = URL, else local inbox):
    collect     snapshot                          -> process, load, aggregate
    succeeded   (not run)                            run
    unchanged   (not run)                            skipped (no new data), unless --force
    blocked     succeeded (new file: URL or inbox)   run
    blocked     unchanged (same file: URL or inbox)  skipped (no new data), unless --force
    blocked     blocked (URL refused, no inbox file) not run, run FAILED
    blocked     failed                               not run, run FAILED
    blocked     (fallback off)                       not run, run FAILED
    failed      (not run)                            not run, run FAILED

Step statuses: succeeded, unchanged (exit 0 + "result=unchanged" printed), blocked
(exit 3 from collect / snapshot only), quality_gate_failed (exit 4 from process: too
many rows quarantined, curated layer left unchanged, run stops), skipped (no new
data), failed (any other non-zero exit). A step's output is streamed line by line
while it runs.

Why this design (instead of cron or Airflow)?
  * a plain Python loop in its own compose service: no extra software, logs in
    `docker compose logs scheduler`, easy to explain;
  * each step is a separate process (a fresh JVM for Spark, no leaked state);
  * the pipeline stops at the first failed step, so e.g. a failed collection never
    reaches MongoDB, and each step's own run log says why.

Usage:
    python -m ingestion.scheduler                    # loop forever (the `scheduler` compose service)
    python -m ingestion.scheduler --once             # run the pipeline now, once (make pipeline)
    python -m ingestion.scheduler --once --force     # same, never skip the heavy steps
    python -m ingestion.scheduler --once --steps snapshot,process,load,aggregate
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

STEPS = {
    "collect": [sys.executable, "-m", "ingestion.api_collector"],
    "snapshot": [sys.executable, "-m", "ingestion.historical_load"],  # default URL (CFPB_ZIP_URL)
    "process": [sys.executable, "-m", "processing.spark_job"],
    "load": [sys.executable, "-m", "database.load_mongo"],
    "aggregate": [sys.executable, "-m", "database.aggregates"],
}
INGESTION_STEPS = ("collect", "snapshot")        # bring new data into the raw layer
HEAVY_STEPS = ("process", "load", "aggregate")   # skipped when there is nothing new
EXIT_BLOCKED = 3                                 # "access refused" (collect, snapshot only)
EXIT_QUALITY_GATE = 4                            # processing.spark_job: quality gate failed
STOP_STATUSES = ("failed", "blocked", "quality_gate_failed")
PENDING_OBJECT = "state/pipeline_pending.json"   # exists = raw layer ahead of the serving layer

DEFAULT_STEPS = os.getenv("PIPELINE_STEPS", "collect,process,load,aggregate")
RUN_AT = os.getenv("PIPELINE_RUN_AT", "02:00")
SNAPSHOT_FALLBACK = os.getenv("PIPELINE_SNAPSHOT_FALLBACK", "true").lower() == "true"
HEARTBEAT = Path(os.getenv("SCHEDULER_HEARTBEAT", "/tmp/scheduler_heartbeat"))


class PipelineFailed(RuntimeError):
    pass


def run_step(name: str, cmd: list[str]) -> str:
    """Run one step; returns "succeeded", "unchanged", "blocked", "quality_gate_failed",
    "skipped" or "failed".

    The child's output (stderr merged into stdout) is printed line by line while it
    runs, so long steps never look stuck. PYTHONUNBUFFERED makes the child send each
    line at once instead of buffering it.
    """
    print(f"[scheduler] >>> {name}: {' '.join(cmd[1:])}", flush=True)
    unchanged = not_implemented = False
    env = {**os.environ, "PYTHONUNBUFFERED": "1"}
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                          errors="replace", env=env) as proc:
        for line in proc.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            unchanged = unchanged or "result=unchanged" in line
            not_implemented = not_implemented or "NotImplementedError" in line
    code = proc.returncode
    if code == 0:
        return "unchanged" if unchanged else "succeeded"
    if code == EXIT_BLOCKED and name in INGESTION_STEPS:
        return "blocked"
    if code == EXIT_QUALITY_GATE and name == "process":
        print("[scheduler] quality gate failed: curated layer left unchanged", flush=True)
        return "quality_gate_failed"
    if not_implemented:  # safety net from the early project phase; all steps are implemented now
        print(f"[scheduler] {name} is not implemented yet -> skipped", flush=True)
        return "skipped"
    return "failed"


def nothing_new(results: dict) -> bool:
    """True if ingestion steps ran in this run and none of them brought new data."""
    ingestion = [results[s] for s in INGESTION_STEPS if s in results]
    return bool(ingestion) and "succeeded" not in ingestion


def run_pipeline(steps: list[str], force: bool = False) -> dict:
    """Run steps in order, stop at the first failure. Records a run log in MinIO."""
    from ingestion.common import minio_client
    from ingestion.common.state import RunLog

    results: dict[str, str] = {}
    notes: list[str] = []
    try:
        client = minio_client.get_client()
    except Exception as exc:  # noqa: BLE001 - still run the steps, they log their own errors
        print(f"[scheduler] MinIO not available for the run log: {exc}")
        client = None
    pending = read_pending(client)
    if pending:
        notes.append(f"raw layer ahead of the serving layer since {pending.get('since')} "
                     "(an earlier run did not finish): heavy steps will run")
        print(f"[scheduler] {notes[-1]}", flush=True)

    def _ingested(name: str) -> None:
        """After an ingestion step: remember that new raw data waits for the heavy steps."""
        nonlocal pending
        if results.get(name) == "succeeded" and client is not None:
            pending = pending or {"since": datetime.now(timezone.utc).isoformat()}
            pending["last_new_data_by"] = name
            write_pending(client, pending)
            notes.append(f"new raw data from {name} -> {PENDING_OBJECT} set")

    def _run():
        for name in steps:
            # Heavy steps are pointless when nothing new arrived (unless --force),
            # except when an earlier run left new raw data unprocessed (pending).
            if name in HEAVY_STEPS and not force and not pending and nothing_new(results):
                results[name] = "skipped"
                ingested = ", ".join(f"{s}: {results[s]}" for s in INGESTION_STEPS if s in results)
                notes.append(f"{name} skipped: no new data ({ingested}); use --force to run it anyway")
                print(f"[scheduler] {notes[-1]}", flush=True)
                continue

            results[name] = run_step(name, STEPS[name])

            # The API refused us: fall back to the daily bulk snapshot.
            if name == "collect" and results[name] == "blocked":
                if "snapshot" in steps:
                    continue  # the snapshot step is already planned later in this run
                if not SNAPSHOT_FALLBACK:
                    raise PipelineFailed("collect blocked by the API (HTTP 403) and "
                                         "PIPELINE_SNAPSHOT_FALLBACK is off; later steps not run")
                notes.append("collect blocked by the API -> fallback to the daily bulk snapshot")
                print(f"[scheduler] {notes[-1]}", flush=True)
                results["snapshot"] = run_step("snapshot", STEPS["snapshot"])
                if results["snapshot"] in STOP_STATUSES:
                    raise PipelineFailed(f"collect blocked and snapshot {results['snapshot']}; "
                                         "later steps not run")
                _ingested("snapshot")
                continue

            if results[name] in STOP_STATUSES:
                if pending:
                    notes.append(f"{PENDING_OBJECT} kept: the serving layer is not up to date")
                raise PipelineFailed(f"step {name!r} {results[name]}; later steps not run")
            _ingested(name)

        # Every heavy step succeeded: the serving layer has caught up with the raw layer.
        if pending and all(results.get(s) == "succeeded" for s in HEAVY_STEPS):
            clear_pending(client)
            notes.append(f"all heavy steps succeeded -> {PENDING_OBJECT} cleared")
            print(f"[scheduler] {notes[-1]}", flush=True)

    if client is None:
        _run()
    else:
        with RunLog(client, step="scheduler") as log:
            log.details.update({"steps": results, "notes": notes, "force": force})
            _run()
    return results


def read_pending(client) -> dict | None:
    """The pending flag if an earlier run left new raw data unprocessed, else None."""
    if client is None:
        return None
    from ingestion.common.state import read_json

    try:
        return read_json(client, PENDING_OBJECT)
    except Exception as exc:  # noqa: BLE001 - an unreadable flag must not stop the run
        print(f"[scheduler] could not read {PENDING_OBJECT}: {exc}")
        return None


def write_pending(client, payload: dict) -> None:
    from ingestion.common.state import write_json

    write_json(client, PENDING_OBJECT, payload)


def clear_pending(client) -> None:
    from ingestion.common import minio_client

    minio_client.remove_object(client, PENDING_OBJECT)


def seconds_until(run_at: str, now: datetime | None = None) -> float:
    """Seconds from now until the next HH:MM (UTC)."""
    now = now or datetime.now(timezone.utc)
    hour, minute = (int(x) for x in run_at.split(":"))
    target = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if target <= now:
        target += timedelta(days=1)
    return (target - now).total_seconds()


def loop(steps: list[str], run_at: str, force: bool = False) -> None:
    print(f"[scheduler] steps={steps}, daily at {run_at} UTC, snapshot fallback={SNAPSHOT_FALLBACK}",
          flush=True)
    while True:
        wait = seconds_until(run_at)
        print(f"[scheduler] next run in {wait / 3600:.1f} h", flush=True)
        while wait > 0:  # sleep in short slices and keep the heartbeat fresh for the healthcheck
            HEARTBEAT.write_text(datetime.now(timezone.utc).isoformat())
            time.sleep(min(60, wait))
            wait -= 60
        try:
            print(f"[scheduler] run finished: {run_pipeline(steps, force)}", flush=True)
        except Exception as exc:  # noqa: BLE001 - one failed day must not stop the scheduler
            print(f"[scheduler] run FAILED: {exc}", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Daily batch scheduler for the CFPB pipeline.")
    parser.add_argument("--once", action="store_true", help="run the pipeline once now and exit")
    parser.add_argument("--steps", default=DEFAULT_STEPS, help="comma list from: " + ",".join(STEPS))
    parser.add_argument("--run-at", default=RUN_AT, help="daily time HH:MM (UTC)")
    parser.add_argument("--force", action="store_true",
                        help="run process/load/aggregate even when nothing new was ingested")
    args = parser.parse_args(argv)
    steps = [s.strip() for s in args.steps.split(",") if s.strip()]
    unknown = set(steps) - set(STEPS)
    if unknown:
        parser.error(f"unknown steps: {sorted(unknown)}")
    if args.once:
        try:
            results = run_pipeline(steps, force=args.force)
        except PipelineFailed as exc:
            print(f"[scheduler] FAILED: {exc}")
            return 1
        print(f"[scheduler] done: {results}")
        return 0
    loop(steps, args.run_at, args.force)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
