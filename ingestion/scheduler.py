"""Daily batch scheduler for the incremental pipeline (no streaming).

Owner: Malak (data acquisition lead).

Runs the steps in order, once a day at PIPELINE_RUN_AT (UTC, "HH:MM", default 02:00):

    1. collect   python -m ingestion.api_collector   new API pages -> raw/api/
    2. process   python -m processing.spark_job      raw -> curated + quarantine + quality
    3. load      python -m database.load_mongo       curated -> MongoDB (Zahraa's step)
    4. aggregate python -m database.aggregates      MongoDB -> dashboard collections (agg_*)

Why this design (instead of cron or Airflow)?
  * a plain Python loop in its own compose service: no extra software, logs in
    `docker compose logs scheduler`, easy to explain;
  * each step is a separate process (a fresh JVM for Spark, no leaked state);
  * the pipeline stops at the first failed step, so e.g. a failed collection never
    reaches MongoDB, and each step's own run log says why;
  * a step whose code is still a placeholder (raises NotImplementedError) is reported
    as "skipped", so the scheduler works before the loader is finished.

Usage:
    python -m ingestion.scheduler            # loop forever (the `scheduler` compose service)
    python -m ingestion.scheduler --once     # run the pipeline now, once (make pipeline)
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
    "process": [sys.executable, "-m", "processing.spark_job"],
    "load": [sys.executable, "-m", "database.load_mongo"],
    "aggregate": [sys.executable, "-m", "database.aggregates"],
}
DEFAULT_STEPS = os.getenv("PIPELINE_STEPS", "collect,process,load,aggregate")
RUN_AT = os.getenv("PIPELINE_RUN_AT", "02:00")
HEARTBEAT = Path(os.getenv("SCHEDULER_HEARTBEAT", "/tmp/scheduler_heartbeat"))


def run_step(name: str, cmd: list[str]) -> str:
    """Run one step; returns "succeeded", "skipped" or "failed"."""
    print(f"[scheduler] >>> {name}: {' '.join(cmd[1:])}", flush=True)
    proc = subprocess.run(cmd, capture_output=True, text=True)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    if proc.returncode == 0:
        return "succeeded"
    if "NotImplementedError" in proc.stderr:
        print(f"[scheduler] {name} is not implemented yet -> skipped", flush=True)
        return "skipped"
    return "failed"


def run_pipeline(steps: list[str]) -> dict:
    """Run steps in order, stop at the first failure. Records a run log in MinIO."""
    from ingestion.common import minio_client
    from ingestion.common.state import RunLog

    results: dict[str, str] = {}
    try:
        client = minio_client.get_client()
    except Exception as exc:  # noqa: BLE001 - still run the steps, they log their own errors
        print(f"[scheduler] MinIO not available for the run log: {exc}")
        client = None

    def _run():
        for name in steps:
            results[name] = run_step(name, STEPS[name])
            if results[name] == "failed":
                raise RuntimeError(f"step {name!r} failed; later steps not run")

    if client is None:
        _run()
    else:
        with RunLog(client, step="scheduler") as log:
            log.details["steps"] = results
            _run()
    return results


def seconds_until(run_at: str, now: datetime | None = None) -> float:
    """Seconds from now until the next HH:MM (UTC)."""
    now = now or datetime.now(timezone.utc)
    hour, minute = (int(x) for x in run_at.split(":"))
    target = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if target <= now:
        target += timedelta(days=1)
    return (target - now).total_seconds()


def loop(steps: list[str], run_at: str) -> None:
    print(f"[scheduler] steps={steps}, daily at {run_at} UTC", flush=True)
    while True:
        wait = seconds_until(run_at)
        print(f"[scheduler] next run in {wait / 3600:.1f} h", flush=True)
        while wait > 0:  # sleep in short slices and keep the heartbeat fresh for the healthcheck
            HEARTBEAT.write_text(datetime.now(timezone.utc).isoformat())
            time.sleep(min(60, wait))
            wait -= 60
        try:
            print(f"[scheduler] run finished: {run_pipeline(steps)}", flush=True)
        except Exception as exc:  # noqa: BLE001 - one failed day must not stop the scheduler
            print(f"[scheduler] run FAILED: {exc}", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Daily batch scheduler for the CFPB pipeline.")
    parser.add_argument("--once", action="store_true", help="run the pipeline once now and exit")
    parser.add_argument("--steps", default=DEFAULT_STEPS, help="comma list from: " + ",".join(STEPS))
    parser.add_argument("--run-at", default=RUN_AT, help="daily time HH:MM (UTC)")
    args = parser.parse_args(argv)
    steps = [s.strip() for s in args.steps.split(",") if s.strip()]
    unknown = set(steps) - set(STEPS)
    if unknown:
        parser.error(f"unknown steps: {sorted(unknown)}")
    if args.once:
        try:
            results = run_pipeline(steps)
        except RuntimeError as exc:
            print(f"[scheduler] FAILED: {exc}")
            return 1
        print(f"[scheduler] done: {results}")
        return 0
    loop(steps, args.run_at)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
