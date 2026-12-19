from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.spark.inputs import BATCH_COLUMNS, EVENT_COLUMNS, ParquetInput


def read_frames(spark: SparkSession, files: Sequence[ParquetInput]) -> dict[str, DataFrame]:
    frames = {}
    for file in files:
        columns = EVENT_COLUMNS if file.table == "web_events" else BATCH_COLUMNS[file.table]
        frame = spark.read.parquet(file.path.resolve().as_posix()).select(*columns)
        if file.table in frames:
            frame = frames[file.table].unionByName(frame)
        frames[file.table] = frame
    return frames


def summarize(frames: dict[str, DataFrame]) -> DataFrame:
    events = frames["web_events"].distinct()
    if events.groupBy("event_id").count().filter("count > 1").take(1):
        raise ValueError("Conflicting payloads for the same event_id")
    for key, dimension in [("product_id", "products"), ("customer_id", "customers")]:
        missing = events.filter(F.col(key).isNotNull()).join(frames[dimension], key, "left_anti")
        if missing.take(1):
            raise ValueError(f"Event {key} not found in the selected batch snapshot")

    first_purchase = (
        frames["orders"].filter(F.col("order_status") == "completed")
        .join(frames["payments"].filter(F.col("payment_status") == "paid"), "order_id")
        .join(frames["order_items"], "order_id")
        .groupBy("customer_id", "product_id").agg(F.min("payment_date").alias("first_paid_at"))
    )
    classified = (
        events.join(frames["products"], "product_id")
        .join(first_purchase, ["customer_id", "product_id"], "left")
        .withColumn("event_date", F.to_date("occurred_at"))
        .withColumn("purchase_history",
                    F.when(F.col("customer_id").isNull(), "anonymous")
                    .when(F.col("first_paid_at") < F.col("occurred_at"), "prior_purchase")
                    .otherwise("no_prior_purchase"))
    )
    return classified.groupBy("event_date", "category", "event_type", "purchase_history").agg(
        F.count("*").alias("event_count")
    )
