"""Publish a complete purchase-activity report for one batch snapshot."""

import argparse
import os
from datetime import date
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F

from src.spark.inputs import input_manifest, select_inputs
from src.spark.purchase_activity import read_frames, summarize
from src.utils.paths import DEFAULT_DATA_ROOT


GROUP = ["event_date", "category", "event_type", "purchase_history"]


def create_delta_session(master=None):
    builder = (
        SparkSession.builder.master(master or os.getenv("SPARK_MASTER_URL", "local[2]"))
        .appName("RetailPulse Delta Gold")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "4")
        .config("spark.databricks.delta.snapshotPartitions", "2")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def gold_path(root: Path, load_date: date) -> str:
    return (root / "gold" / "purchase_activity" / f"load_date={load_date}").resolve().as_posix()


def publish_gold(spark, root: Path, load_date: date, event_runs: list[str]) -> str:
    files = select_inputs(root, load_date, event_runs)
    if not any(f.rows for f in files if f.table == "web_events"):
        raise ValueError("No approved events; refusing to replace Gold with an empty report")
    summary = summarize(read_frames(spark, files))
    # Materialize only the small aggregate before rechecking the approved inputs.
    report = spark.createDataFrame(summary.toArrow())
    if select_inputs(root, load_date, event_runs) != files:
        raise ValueError("Approved inputs changed during processing; not publishing")

    path = gold_path(root, load_date)
    metadata = "spark.databricks.delta.commitInfo.userMetadata"
    previous = spark.conf.get(metadata, None)
    spark.conf.set(metadata, input_manifest(root, files))
    try:
        if not DeltaTable.isDeltaTable(spark, path):
            report.write.format("delta").save(path)
        else:
            target = DeltaTable.forPath(spark, path)
            match = " AND ".join(f"old.{key} <=> new.{key}" for key in GROUP)
            (target.alias("old").merge(report.alias("new"), match)
             .whenMatchedUpdate(
                 condition="old.event_count <> new.event_count",
                 set={"event_count": "new.event_count"},
             )
             .whenNotMatchedInsertAll()
             .whenNotMatchedBySourceDelete()
             .execute())
    finally:
        if previous is None:
            spark.conf.unset(metadata)
        else:
            spark.conf.set(metadata, previous)
    return path


def read_gold(spark, path: str, version: int | None = None):
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return reader.load(path)


def maintain_gold(spark, path: str):
    metrics = DeltaTable.forPath(spark, path).optimize().executeCompaction()
    metrics.select("metrics.numFilesAdded", "metrics.numFilesRemoved").show()
    print("VACUUM DRY RUN: eligible files (nothing is deleted)")
    quoted_path = path.replace("`", "``")
    spark.sql(f"VACUUM delta.`{quoted_path}` DRY RUN").show(truncate=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--load-date", required=True, type=date.fromisoformat)
    parser.add_argument("--master", help="Override SPARK_MASTER_URL (default: local[2])")
    parser.add_argument("--data-root", type=Path, default=DEFAULT_DATA_ROOT)
    commands = parser.add_subparsers(dest="action", required=True)
    publish = commands.add_parser("publish", help="Provide ALL runs for this batch report")
    publish.add_argument("--event-run", action="append", required=True, metavar="YYYY-MM-DD:RUN_ID")
    commands.add_parser("show").add_argument("--version", type=int)
    commands.add_parser("history").add_argument("--details", action="store_true")
    commands.add_parser("maintain")
    args = parser.parse_args()

    spark = create_delta_session(args.master)
    try:
        path = gold_path(args.data_root, args.load_date)
        print(f"Spark master: {spark.sparkContext.master}; Gold: {path}")
        if args.action == "publish":
            publish_gold(spark, args.data_root, args.load_date, args.event_run)
        elif args.action == "history":
            history = DeltaTable.forPath(spark, path).history(20)
            if args.details:
                history.select("version", "operation", "operationMetrics", "userMetadata").show(
                    truncate=False, vertical=True
                )
            else:
                metrics = F.col("operationMetrics")
                history.select(
                    "version", "timestamp", "operation",
                    F.coalesce(metrics["numTargetRowsInserted"], metrics["numOutputRows"]).alias("inserted"),
                    metrics["numTargetRowsUpdated"].alias("updated"),
                    metrics["numTargetRowsDeleted"].alias("deleted"),
                ).show(truncate=False)
        elif args.action == "maintain":
            maintain_gold(spark, path)
        else:
            read_gold(spark, path, args.version).orderBy(*GROUP).show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
