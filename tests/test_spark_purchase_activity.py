import json

import pytest

pytest.importorskip("pyspark", reason="optional local Spark environment")
import pyarrow.parquet as pq

from spark_sample import DAY, NEXT, RUNS, lake, moment, write
from src.spark.inputs import select_inputs
from src.spark.run import create_session, publish
from src.utils.paths import build_audit_path, build_lake_path, build_streaming_audit_path


@pytest.fixture(scope="module")
def spark():
    session = create_session()
    yield session
    session.stop()


def test_approved_parquet_to_result_and_rerun(spark, lake):
    target = publish(spark, lake, DAY, RUNS, compare=True)
    output = pq.ParquetFile(target).read()
    assert sorted(tuple(r.values()) for r in output.to_pylist()) == sorted([
        (DAY, "books", "product_view", "prior_purchase", 2),
        (DAY, "books", "product_view", "anonymous", 1),
        (DAY, "books", "product_view", "no_prior_purchase", 1),
        (DAY, "books", "add_to_cart", "no_prior_purchase", 1),
        (NEXT, "books", "product_view", "prior_purchase", 1),
    ])
    manifest = json.loads(output.schema.metadata[b"retailpulse.inputs"])
    assert len(manifest) == 8
    assert publish(spark, lake, DAY, RUNS[::-1]) == target
    previous = target.read_bytes()
    path = lake / "silver" / f"kafka/web_events/event_date={DAY}/web_events_replay.parquet"
    rows = pq.ParquetFile(path).read().to_pylist()
    rows[0]["event_type"] = "add_to_cart"
    write(path, rows)
    with pytest.raises(ValueError, match="Conflicting"):
        publish(spark, lake, DAY, RUNS)
    assert target.read_bytes() == previous


@pytest.mark.parametrize("key", ["customer_id", "product_id"])
def test_unknown_reference_does_not_publish(spark, lake, key):
    path = lake / "silver" / f"kafka/web_events/event_date={DAY}/web_events_one.parquet"
    rows = pq.ParquetFile(path).read().to_pylist()
    rows[0][key] = 9999
    write(path, rows)
    with pytest.raises(ValueError, match=key):
        publish(spark, lake, DAY, [RUNS[0]])
    assert not list((lake / "analytics").rglob("*.parquet"))


@pytest.mark.parametrize("problem", ["failed", "stale", "mixed", "count", "event failed"])
def test_refuse_unapproved_or_mixed_inputs(lake, problem):
    if problem == "failed":
        path = build_audit_path(lake)
        rows = pq.ParquetFile(path).read().to_pylist()
        write(path, rows + [dict(rows[0], quality_run_id="later", status="failed")])
    elif problem == "event failed":
        path = build_streaming_audit_path(lake)
        rows = pq.ParquetFile(path).read().to_pylist()
        write(path, rows + [dict(rows[0], quality_checked_at=moment(31, 1), status="failed")])
    elif problem == "stale":
        write(lake / "bronze" / f"kafka/web_events/event_date={DAY}/web_events_one.parquet",
              [dict(ingestion_id="new")])
    else:
        path = build_lake_path("silver", "postgres", "products", DAY, lake)
        rows = pq.ParquetFile(path).read().to_pylist()
        if problem == "mixed":
            write(path, [dict(rows[0], ingestion_id="other")])
            write(build_lake_path("bronze", "postgres", "products", DAY, lake), [dict(ingestion_id="other")])
        else:
            write(path, rows + rows)
    with pytest.raises(ValueError):
        select_inputs(lake, DAY, RUNS)
