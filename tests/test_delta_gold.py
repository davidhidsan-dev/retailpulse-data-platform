import json

import pytest

pytest.importorskip("delta", reason="optional Spark and Delta environment")
import pyarrow.parquet as pq
from delta.tables import DeltaTable
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

from spark_sample import DAY, NEXT, RUNS, lake, write
from src.spark.delta_gold import create_delta_session, maintain_gold, publish_gold, read_gold
from src.spark.inputs import select_inputs
from src.spark.purchase_activity import read_frames, summarize
from src.utils.paths import build_streaming_audit_path


@pytest.fixture(scope="module")
def spark():
    session = create_delta_session()
    yield session
    session.stop()


def test_complete_report_merge_replay_and_time_travel(spark, lake):
    # Start with E1 alone. The full selection also contains a replay of E1.
    path = publish_gold(spark, lake, DAY, [RUNS[1]])
    publish_gold(spark, lake, DAY, RUNS)
    table = DeltaTable.forPath(spark, path)
    commit = table.history(1).first()
    assert commit.operation == "MERGE"
    assert int(commit.operationMetrics["numTargetRowsUpdated"]) == 1
    assert int(commit.operationMetrics["numTargetRowsInserted"]) == 4
    inputs = json.loads(commit.userMetadata)
    assert len(inputs) == 8
    assert {file["quality_run_id"] for file in inputs} == {"approved", "web-ok"}
    assert read_gold(spark, path, version=0).collect() == [
        (DAY, "books", "product_view", "prior_purchase", 1)
    ]
    expected = sorted(read_gold(spark, path).collect())
    assert len(expected) == 5
    assert sum(row.event_count for row in expected) == 6
    publish_gold(spark, lake, DAY, RUNS[::-1])
    assert sorted(read_gold(spark, path).collect()) == expected

    publish_gold(spark, lake, DAY, [RUNS[2]])
    assert read_gold(spark, path).collect() == [
        (NEXT, "books", "product_view", "prior_purchase", 1)
    ]
    version = table.history(1).first().version
    write(lake / "bronze" / f"kafka/web_events/event_date={DAY}/web_events_one.parquet",
          [dict(ingestion_id="not-approved")])
    with pytest.raises(ValueError, match="ingestion"):
        publish_gold(spark, lake, DAY, RUNS)
    assert table.history(1).first().version == version


def test_schema_evolution_and_maintenance_on_disposable_report(spark, lake):
    path = (lake / "schema_demo").as_posix()
    report = summarize(read_frames(spark, select_inputs(lake, DAY, RUNS)))
    first = report.filter(F.col("event_date") == DAY)
    next_day = report.filter(F.col("event_date") == NEXT).withColumn("load_date", F.lit(DAY))
    first.write.format("delta").save(path)

    with pytest.raises(AnalysisException):
        next_day.write.format("delta").mode("append").save(path)
    table = DeltaTable.forPath(spark, path)
    assert table.history(1).first().version == 0
    assert read_gold(spark, path).count() == 4

    next_day.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
    rows = sorted(read_gold(spark, path).collect())
    assert [row.load_date for row in rows] == [None] * 4 + [DAY]
    assert "load_date" not in read_gold(spark, path, version=0).columns
    maintain_gold(spark, path)
    assert table.detail().first().numFiles == 1
    table.vacuum()
    assert sorted(read_gold(spark, path).collect()) == rows
    assert read_gold(spark, path, version=0).count() == 4


def test_empty_approved_run_cannot_clear_gold(spark, lake):
    path = publish_gold(spark, lake, DAY, [RUNS[1]])
    silver = lake / "silver" / f"kafka/web_events/event_date={DAY}/web_events_one.parquet"
    empty = pq.ParquetFile(silver).read().slice(0, 0)
    pq.write_table(empty, silver)
    audit = build_streaming_audit_path(lake)
    rows = pq.ParquetFile(audit).read().to_pylist()
    rows[0]["valid_rows"] = 0
    write(audit, rows)

    with pytest.raises(ValueError, match="No approved events"):
        publish_gold(spark, lake, DAY, [RUNS[0]])
    assert DeltaTable.forPath(spark, path).history(1).first().version == 0
    assert read_gold(spark, path).first().event_count == 1
