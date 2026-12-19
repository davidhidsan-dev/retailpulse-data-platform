import argparse
import hashlib
import json
import os
from datetime import date
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession

from src.spark.inputs import select_inputs
from src.spark.purchase_activity import read_frames, summarize
from src.utils.paths import DEFAULT_DATA_ROOT


OUTPUT_SCHEMA = pa.schema([
    ("event_date", pa.date32()), ("category", pa.string()), ("event_type", pa.string()),
    ("purchase_history", pa.string()), ("event_count", pa.int64()),
])


def publish(spark, root: Path, load_date: date, event_runs: list[str], *, compare=False) -> Path:
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    files = select_inputs(root, load_date, event_runs)
    start = perf_counter()
    summary = summarize(read_frames(spark, files))
    rows = [r.asDict() for r in summary.collect()]
    print(f"Spark read + analysis: {perf_counter() - start:.3f}s")
    if compare:
        from src.spark.pandas_reference import summarize_pandas

        start = perf_counter()
        reference = summarize_pandas(files)
        print(f"pandas read + analysis: {perf_counter() - start:.3f}s")
        expected = reference[OUTPUT_SCHEMA.names].itertuples(index=False, name=None)
        if sorted(tuple(r[c] for c in OUTPUT_SCHEMA.names) for r in rows) != sorted(expected):
            raise ValueError("Spark and pandas results differ; not publishing")

    manifest = [{"path": f.path.relative_to(root).as_posix(), "quality_run_id": f.quality_run_id,
                 "ingestion_id": f.ingestion_id, "valid_rows": f.rows} for f in files]
    selection = json.dumps([load_date.isoformat(), sorted(event_runs)])
    key = hashlib.sha256(selection.encode()).hexdigest()[:20]
    target = root / "analytics" / "purchase_activity" / f"load_date={load_date}" / f"{key}.parquet"
    result = pa.Table.from_pylist(rows, schema=OUTPUT_SCHEMA).replace_schema_metadata(
        {"retailpulse.inputs": json.dumps(manifest)}
    )
    if select_inputs(root, load_date, event_runs) != files:
        raise ValueError("Approved inputs changed during processing; not publishing")
    target.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=target.parent, suffix=".tmp", delete=False) as temp:
        staging = Path(temp.name)
    try:
        pq.write_table(result, staging)
        os.replace(staging, target)
    finally:
        staging.unlink(missing_ok=True)
    return target


def create_session(master: str | None = None) -> SparkSession:
    target = master or os.getenv("SPARK_MASTER_URL", "local[2]")
    return (SparkSession.builder.master(target).appName("RetailPulse purchase activity")
            .config("spark.sql.shuffle.partitions", "4").getOrCreate())


def main():
    parser = argparse.ArgumentParser(
        description="Publish a purchase-activity summary with its exact input manifest."
    )
    parser.add_argument("--master", help="Override SPARK_MASTER_URL (default: local[2])")
    parser.add_argument("--load-date", type=date.fromisoformat, required=True)
    parser.add_argument("--event-run", metavar="YYYY-MM-DD:RUN_ID", action="append", required=True)
    parser.add_argument("--data-root", type=Path, default=DEFAULT_DATA_ROOT)
    parser.add_argument("--compare-pandas", action="store_true", help="Small inputs only")
    args = parser.parse_args()
    spark = create_session(args.master)
    try:
        print(f"Spark master: {spark.sparkContext.master}; UI: {spark.sparkContext.uiWebUrl}")
        print(publish(spark, args.data_root, args.load_date, args.event_run, compare=args.compare_pandas))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
