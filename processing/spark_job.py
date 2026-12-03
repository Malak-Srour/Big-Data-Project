"""PySpark job: raw layer -> curated layer (+ quarantine and data-quality report).

Runs in Spark LOCAL mode inside the pipeline container:

    python -m processing.spark_job                  # full run: MinIO raw -> MinIO curated
    python -m processing.spark_job --sample --no-api --output-base data/local_run   # dev run, no MinIO

    `--sample` without `--output-base` is refused (exit 2): it would replace the real
    curated layer in MinIO with the 5,000 sample rows. Add --allow-overwrite-curated
    only if that is really what you want.

Inputs
  * historical: the newest  raw/historical/ingest_date=*/complaints*.csv.zip
    (newest ingest_date folder, then newest upload time; downloaded and unzipped to
    a local staging folder STAGE_DIR/<sha256>/, because Spark cannot read inside a
    ZIP. The folder is reused while the snapshot is unchanged; older staging
    folders are deleted to save disk space)
  * api:        every       raw/api/ingest_date=*/run_id=*/page_*.json

Outputs (base = s3a://cfpb by default)
  * curated/complaints/year=YYYY/month=M/   Parquet: the contract in docs/work_plan_*.md §4.1
  * aggregates/monthly_cube/                Parquet: complaints summed per month, state, issue,
                                            type of debt and channel (transform.monthly_cube),
                                            read by database/aggregates.py (builder "cube")
  * quarantine/run_id=<id>/                 rejected rows + `reason`
  * quality/run_id=<id>.json                data-quality report (processing/quality.py)
  * state/run_logs/spark_job/<id>.json      run log (MinIO runs only)

Design choices
  * Full recompute from the raw layer on every run: curated is always exactly
    "raw + rules", so re-running gives the same result (idempotent), and
    duplicates between the historical file and overlapping API pages are removed.
  * Quality gate: if more than 5 % of Debt collection rows are quarantined (or the
    cube does not add up to the curated rows), neither the curated layer nor the cube
    is overwritten (the previous good version stays) and the run fails.
  * `--output-base` moves every output, the cube included, so a sample run never
    touches the real bucket.

Exit codes:
    0  success
    2  bad arguments (e.g. --sample towards the real bucket without --allow-overwrite-curated)
    4  quality gate failed (curated layer left unchanged); the scheduler records
       "quality_gate_failed" and stops the run
    1  any other error (Python traceback)
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import zipfile
from datetime import datetime, timezone
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing import quality, transform
from processing.schema import (
    API_PAGE_SCHEMA,
    CSV_READ_OPTIONS_WITH_CORRUPT,
    PARTITION_COLUMNS,
    RAW_SCHEMA_WITH_CORRUPT,
)

PRODUCT = os.getenv("CFPB_PRODUCT", "Debt collection")
DEFAULT_OUTPUT_BASE = f"s3a://{os.getenv('MINIO_BUCKET', 'cfpb')}"
STAGE_DIR = Path(os.getenv("SPARK_STAGE_DIR", "/tmp/cfpb_stage"))
SAMPLE_CSV = Path(__file__).resolve().parents[1] / "tests" / "sample" / "sample.csv"
HISTORICAL_PREFIX = "raw/historical/"
API_PREFIX = "raw/api/"
CURATED_PATH = "curated/complaints"
CUBE_PATH = transform.CUBE_PATH  # aggregates/monthly_cube
EXIT_QUALITY_GATE = 4  # read by ingestion/scheduler.py


class QualityGateError(RuntimeError):
    """Too many rows were quarantined; curated data was left unchanged."""


# --------------------------------------------------------------------------- Spark session
def minio_s3a_conf() -> dict[str, str]:
    """Spark settings for reading/writing MinIO through the S3A connector.

    The hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262 JARs are baked into the
    pipeline image (see Dockerfile); they match the Hadoop 3.3.4 client of PySpark 3.5.9.
    """
    endpoint = os.getenv("MINIO_ENDPOINT", "minio:9000")
    secure = os.getenv("MINIO_SECURE", "false").lower() == "true"
    return {
        "spark.hadoop.fs.s3a.endpoint": f"{'https' if secure else 'http'}://{endpoint}",
        "spark.hadoop.fs.s3a.access.key": os.getenv("MINIO_ROOT_USER", ""),
        "spark.hadoop.fs.s3a.secret.key": os.getenv("MINIO_ROOT_PASSWORD", ""),
        "spark.hadoop.fs.s3a.path.style.access": "true",  # MinIO: bucket in the path, not the hostname
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(secure).lower(),
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.aws.credentials.provider":
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version": "2",
    }


def build_spark(app_name: str = "cfpb-spark-job", s3: bool = True, master: str = "local[*]") -> SparkSession:
    """Local SparkSession; with ``s3=True`` it can read/write ``s3a://cfpb/...`` on MinIO.

    Shared API: database/load_mongo.py uses this to read the curated layer:
        spark = build_spark("load-mongo")
        df = spark.read.parquet("s3a://cfpb/curated/complaints")
    """
    builder = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = builder.getOrCreate()
    if s3:
        # Set on the Hadoop configuration directly: getOrCreate() may return an
        # already-running session, which would ignore new `spark.hadoop.*` builder options.
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        for key, value in minio_s3a_conf().items():
            hadoop_conf.set(key.removeprefix("spark.hadoop."), value)
    return spark


# --------------------------------------------------------------------------- inputs
def read_csv(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.options(**CSV_READ_OPTIONS_WITH_CORRUPT).schema(RAW_SCHEMA_WITH_CORRUPT).csv(path)


def read_historical(spark: SparkSession, csv_path: str, run_id: str, ingested_at: str) -> DataFrame:
    df = transform.from_raw_csv(read_csv(spark, csv_path))
    return transform.add_lineage(df, "historical", run_id, F.lit(ingested_at))


def read_api(spark: SparkSession, base: str) -> DataFrame:
    """All raw API pages under ``<base>/raw/api/``; run id and ingestion time come from each file's path."""
    pages = (
        spark.read.schema(API_PAGE_SCHEMA)
        .option("multiLine", "true")              # one JSON document per file
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "page_*.json")
        .json(f"{base}/{API_PREFIX}")
        .withColumn("_run_id", F.regexp_extract(F.input_file_name(), r"run_id=([^/]+)/", 1))
    )
    rows = transform.from_api_pages(pages, keep=["_run_id"])
    # run ids start with the UTC start time: 20261121T094501Z-3f9a1c
    ingested = F.to_timestamp(F.substring("_run_id", 1, 16), "yyyyMMdd'T'HHmmss'Z'")
    return transform.add_lineage(rows, "api", F.col("_run_id"), ingested)


def latest_historical_object(client) -> str | None:
    """Newest raw historical ZIP: newest ingest_date folder, then newest upload time.

    Same rule as the snapshot step (ingestion.historical_load.newest_snapshot), so a
    second upload on the same day (complaints-<sha8>.csv.zip) is the one picked.
    """
    from ingestion.historical_load import newest_snapshot

    return newest_snapshot(client)


def clean_old_stages(keep: Path) -> list[Path]:
    """Delete the other staging folders under STAGE_DIR (each one is several GB).

    Only folders that look like ours are touched: a 64-hex SHA-256 name, or the
    "ingest_date=..." fallback name. A failed delete is logged, never fatal.
    """
    removed = []
    for folder in STAGE_DIR.iterdir():
        ours = re.fullmatch(r"[0-9a-f]{64}|ingest_date=[0-9-]+", folder.name)
        if folder == keep or not folder.is_dir() or not ours:
            continue
        try:
            shutil.rmtree(folder)
            removed.append(folder)
            print(f"[spark_job] removed old staging folder {folder}")
        except OSError as exc:
            print(f"[spark_job] could not remove old staging folder {folder}: {exc}")
    return removed


def stage_historical(client, object_name: str) -> tuple[Path, dict]:
    """Download + unzip the raw ZIP to STAGE_DIR/<sha256>/ (skipped if already staged)."""
    from ingestion.common import minio_client

    meta = minio_client.object_metadata(client, object_name)
    folder = STAGE_DIR / meta.get("sha256", Path(object_name).parent.name)
    marker = folder / "_STAGED"
    if not marker.exists():
        folder.mkdir(parents=True, exist_ok=True)
        zip_path = minio_client.download_file(client, object_name, folder / "complaints.csv.zip")
        with zipfile.ZipFile(zip_path) as archive:
            member = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
            archive.extract(member, folder)
            (folder / member).rename(folder / "complaints.csv")
        zip_path.unlink()
        marker.write_text(object_name)
    try:
        clean_old_stages(keep=folder)
    except OSError as exc:  # never fail the job because of the clean-up
        print(f"[spark_job] staging clean-up skipped: {exc}")
    return folder / "complaints.csv", meta


def api_pages_exist(base: str, client) -> bool:
    if base.startswith("s3a://"):
        from ingestion.common import minio_client

        return any(n.endswith(".json") for n in minio_client.list_objects(client, prefix=API_PREFIX))
    return any((Path(base) / API_PREFIX).rglob("page_*.json"))


# --------------------------------------------------------------------------- outputs
def write_text(base: str, rel_path: str, text: str, client=None) -> str:
    if base.startswith("s3a://"):
        from ingestion.common import minio_client

        minio_client.upload_bytes(client, text.encode("utf-8"), rel_path, content_type="application/json")
    else:
        target = Path(base) / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    return f"{base}/{rel_path}"


def write_cube(cube: DataFrame, output_base: str) -> str:
    """Write the monthly cube as Parquet to <base>/aggregates/monthly_cube/ (replaced as a whole).

    The cube is small (a few hundred thousand rows at most), so it is written as one
    file: the database side can read it without Spark.
    """
    path = f"{output_base}/{CUBE_PATH}"
    cube.coalesce(1).write.mode("overwrite").parquet(path)
    return path


def gate_message(report: dict) -> str:
    """Why the quality gate failed, in one line."""
    reasons = []
    if not report["checks"].get("quarantine_share_ok", True):
        reasons.append(f"{report['quarantine_share']:.1%} of rows quarantined "
                       f"(limit {report['max_quarantine_share']:.0%})")
    if not report["checks"].get("cube_reconciled", True):
        cube = report["monthly_cube"]
        reasons.append(f"monthly cube sums to {cube['complaints_sum']:,} complaints, "
                       f"curated has {report['rows_curated']:,}")
    return "; ".join(reasons) + "; curated layer and cube left unchanged. See the quality report."


# --------------------------------------------------------------------------- the job
def process(inputs: list[DataFrame], product: str = PRODUCT) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Pure part of the job: returns (standardized product rows, quarantine, curated)."""
    union = reduce(lambda a, b: a.unionByName(b), inputs)
    rows = transform.standardize(transform.filter_product(union, product))
    valid, quarantine = transform.validate(rows)
    curated = transform.to_curated(transform.deduplicate(valid))
    return rows, quarantine, curated


def run(
    spark: SparkSession,
    run_id: str,
    output_base: str = DEFAULT_OUTPUT_BASE,
    input_csv: str | None = None,
    include_api: bool = True,
    client=None,
    max_quarantine_share: float = quality.DEFAULT_MAX_QUARANTINE_SHARE,
) -> dict:
    """Run the job once. Returns the quality report (raises QualityGateError if the gate fails)."""
    now = datetime.now(timezone.utc).isoformat()
    inputs: list[DataFrame] = []
    sources: dict[str, str] = {}

    if input_csv:                                            # dev / test run on a local CSV
        inputs.append(read_historical(spark, input_csv, run_id, now))
        sources["historical"] = input_csv
    else:
        obj = latest_historical_object(client)
        if obj:
            csv_path, meta = stage_historical(client, obj)
            ingest_date = re.search(r"ingest_date=(\d{4}-\d{2}-\d{2})", obj)
            ingested_at = f"{ingest_date.group(1)}T00:00:00+00:00" if ingest_date else now
            inputs.append(read_historical(spark, str(csv_path), meta.get("run_id", obj), ingested_at))
            sources["historical"] = obj

    if include_api and api_pages_exist(output_base, client):
        inputs.append(read_api(spark, output_base))
        sources["api"] = f"{output_base}/{API_PREFIX}"

    if not inputs:
        raise RuntimeError("Raw layer is empty: run `python -m ingestion.historical_load` first.")
    print(f"[spark_job] inputs: {sources}")

    rows, quarantine, curated = process(inputs)
    rows = rows.persist()
    quarantine, curated = quarantine.persist(), curated.persist()
    cube = transform.monthly_cube(curated).persist()

    by_source = {r["_source"]: r["count"] for r in rows.groupBy("_source").count().collect()}
    rows_product = sum(by_source.values())
    rows_curated = curated.count()
    rows_valid = rows_product - quarantine.count()

    report = quality.build_report(
        run_id=run_id, rows_read=by_source, rows_product=rows_product, quarantine=quarantine,
        rows_valid=rows_valid, curated=curated, rows_curated=rows_curated,
        max_quarantine_share=max_quarantine_share, cube=cube,
    )
    report["inputs"] = sources

    if report["rows_quarantined"]:
        quarantine.write.mode("overwrite").parquet(f"{output_base}/quarantine/run_id={run_id}")
    write_text(output_base, f"quality/run_id={run_id}.json", json.dumps(report, indent=2), client)

    if not report["passed"]:
        for df in (rows, quarantine, curated, cube):
            df.unpersist()
        raise QualityGateError(gate_message(report))

    # Written only after the gate passed: a failed run leaves both outputs unchanged.
    (curated.write.mode("overwrite").partitionBy(*PARTITION_COLUMNS)
     .parquet(f"{output_base}/{CURATED_PATH}"))
    write_cube(cube, output_base)
    for df in (rows, quarantine, curated, cube):
        df.unpersist()
    print(f"[spark_job] curated={rows_curated:,} quarantined={report['rows_quarantined']:,} "
          f"duplicates_removed={report['duplicates_removed']:,} -> {output_base}/{CURATED_PATH}")
    print(f"[spark_job] monthly cube: {report['monthly_cube']['rows']:,} rows -> {output_base}/{CUBE_PATH}")
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Raw -> curated Spark job (local mode).")
    parser.add_argument("--sample", action="store_true", help="use tests/sample/sample.csv as the only input")
    parser.add_argument("--input-csv", help="use this local CSV as the historical input")
    parser.add_argument("--output-base", default=None,
                        help=f"{DEFAULT_OUTPUT_BASE} (default) or a local folder, e.g. data/local_run")
    parser.add_argument("--allow-overwrite-curated", action="store_true",
                        help="with --sample: allow writing the sample to the real MinIO curated layer")
    parser.add_argument("--no-api", action="store_true", help="ignore raw API pages")
    parser.add_argument("--max-quarantine-share", type=float, default=quality.DEFAULT_MAX_QUARANTINE_SHARE)
    args = parser.parse_args(argv)
    if args.sample and args.output_base is None and not args.allow_overwrite_curated:
        print("[spark_job] REFUSED: --sample without --output-base would replace the real curated "
              f"layer ({DEFAULT_OUTPUT_BASE}/{CURATED_PATH}) with the 5,000 sample rows. "
              "Use --output-base data/local_run (as `make process-sample` does), or add "
              "--allow-overwrite-curated if you really want that.", file=sys.stderr)
        return 2
    args.output_base = args.output_base or DEFAULT_OUTPUT_BASE

    input_csv = str(SAMPLE_CSV) if args.sample else args.input_csv
    use_minio = args.output_base.startswith("s3a://")
    spark = build_spark(s3=use_minio)
    try:
        if use_minio:
            from ingestion.common import minio_client
            from ingestion.common.state import RunLog

            client = minio_client.get_client()
            with RunLog(client, step="spark_job") as log:
                report = run(spark, log.run_id, args.output_base, input_csv, not args.no_api, client,
                             args.max_quarantine_share)
                log.details.update({k: report[k] for k in (
                    "rows_product", "rows_quarantined", "rows_curated", "duplicates_removed", "passed")})
                log.details["cube_rows"] = report["monthly_cube"]["rows"]
        else:
            from ingestion.common.state import new_run_id

            run(spark, new_run_id(), args.output_base, input_csv, not args.no_api, None,
                args.max_quarantine_share)
    except QualityGateError as exc:
        print(f"[spark_job] QUALITY GATE FAILED: {exc}")
        return EXIT_QUALITY_GATE
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
