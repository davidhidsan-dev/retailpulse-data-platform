import argparse
import hashlib
import json
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import perf_counter

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import functions as F

from src.spark.generate_experiment import experiment_files
from src.spark.pandas_reference import summarize_pandas
from src.spark.purchase_activity import read_frames, summarize
from src.spark.run import OUTPUT_SCHEMA, create_session
from src.utils.paths import DEFAULT_DATA_ROOT


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Compare engines on an isolated experiment")
    parser.add_argument("directory", type=Path)
    parser.add_argument("--master")
    parser.add_argument("--spark-only", action="store_true",
                        help="Skip the in-memory pandas reference and check the event count")
    parser.add_argument("--partitions", type=int, default=8, help="Shuffle partitions before AQE")
    layout = parser.add_mutually_exclusive_group()
    layout.add_argument("--repartition", type=int, help="Redistribute events by product")
    layout.add_argument("--coalesce", type=int, help="Reduce input partitions without shuffling")
    parser.add_argument("--join", choices=["auto", "shuffle", "broadcast"], default="auto")
    parser.add_argument("--no-aqe", action="store_true")
    parser.add_argument("--cache", action="store_true")
    parser.add_argument("--explain", action="store_true")
    args = parser.parse_args(argv)
    if any(n is not None and n < 1 for n in (args.partitions, args.repartition, args.coalesce)):
        parser.error("Partition counts must be positive")
    return args


def run(args):
    directory = args.directory.resolve()
    if directory.is_relative_to(DEFAULT_DATA_ROOT.resolve()):
        raise ValueError("Keep experiments outside the RetailPulse lake")
    metadata = json.loads((directory / "experiment.json").read_text(encoding="utf-8"))
    files = experiment_files(directory)

    expected = None
    if not args.spark_only:
        start = perf_counter()
        reference = summarize_pandas(files)
        pandas_seconds = perf_counter() - start
        expected = sorted(reference[OUTPUT_SCHEMA.names].itertuples(index=False, name=None))
        print(f"pandas read + analysis: {pandas_seconds:.3f}s")

    start = perf_counter()
    spark = create_session(args.master)
    startup = perf_counter() - start
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.sql.shuffle.partitions", str(args.partitions))
        spark.conf.set("spark.sql.files.maxPartitionBytes", "1m")
        spark.conf.set("spark.sql.adaptive.enabled", str(not args.no_aqe).lower())
        if args.join != "auto":
            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        print(f"Application: {spark.sparkContext.applicationId}; master: {spark.sparkContext.master}")
        start = perf_counter()
        frames = read_frames(spark, files)
        events = frames["web_events"]
        if args.repartition:
            events = events.repartition(args.repartition, "product_id")
        if args.coalesce:
            events = events.coalesce(args.coalesce)
        frames["web_events"] = events.cache() if args.cache else events
        if args.join == "broadcast":
            frames["products"] = F.broadcast(frames["products"])
        summary = summarize(frames)
        rows = summary.collect()
        spark_seconds = perf_counter() - start
        if args.explain:
            summary.explain("formatted")
        actual = sorted(tuple(row) for row in rows)
        if sum(row.event_count for row in rows) != metadata["events"]:
            raise ValueError("Unexpected experiment event count")
        if expected is not None and actual != expected:
            raise ValueError("Results differ from pandas; not publishing")

        start = perf_counter()
        result = pa.Table.from_pylist([r.asDict() for r in rows], schema=OUTPUT_SCHEMA)
        with NamedTemporaryFile(dir=directory, prefix="result-", suffix=".parquet", delete=False) as out:
            pq.write_table(result, out)
        write_seconds = perf_counter() - start
        digest = hashlib.sha256(json.dumps(actual, default=str).encode()).hexdigest()
        check = "Matched pandas" if expected is not None else "Spark only, event count checked"
        print(f"{check}: {len(rows)} groups; {metadata['events']} events; SHA256 {digest}")
        print(f"Spark startup: {startup:.3f}s; "
              f"Spark read + analysis: {spark_seconds:.3f}s; PyArrow write: {write_seconds:.3f}s")
        print(out.name)
        return Path(out.name)
    finally:
        spark.stop()


if __name__ == "__main__":
    run(parse_args())
