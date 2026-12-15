import json
from datetime import UTC, date, datetime

import pytest

pytest.importorskip("pyspark", reason="optional local Spark environment")
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession

from src.spark.inputs import select_inputs
from src.spark.run import publish
from src.utils.paths import build_audit_path, build_lake_path, build_streaming_audit_path


DAY = date(2026, 12, 30)
NEXT = date(2026, 12, 31)
RUNS = [f"{DAY}:one", f"{DAY}:replay", f"{NEXT}:two"]


def moment(day, hour=0):
    return datetime(2026, 12, day, hour, tzinfo=UTC)


def write(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("RetailPulse test")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield session
    session.stop()


def event(n, customer, when, kind="product_view"):
    return dict(event_id=f"E{n}", customer_id=customer, occurred_at=when,
                event_type=kind, session_id=f"s{n}", product_id=42)


@pytest.fixture
def lake(tmp_path):
    tables = {
        "products": [dict(product_id=42, category="books")],
        "customers": [dict(customer_id=i) for i in (7, 8)],
        "orders": [dict(order_id=i, customer_id=c, order_status=s) for i, c, s in
                   [(1, 7, "completed"), (2, 7, "completed"), (3, 8, "completed"), (4, 8, "refunded")]],
        "order_items": [dict(order_id=i, product_id=42) for i in (1, 2, 3, 4)],
        "payments": [dict(order_id=i, payment_status=s, payment_date=t) for i, s, t in
                     [(1, "paid", moment(20)), (2, "paid", moment(27)),
                      (3, "paid", moment(30, 12)), (4, "refunded", moment(20))]],
        "inventory": [dict(product_id=42)],
    }
    audit = []
    for table, rows in tables.items():
        write(build_lake_path("bronze", "postgres", table, DAY, tmp_path), [dict(ingestion_id="batch")])
        write(build_lake_path("silver", "postgres", table, DAY, tmp_path), [
            dict(r, ingestion_id="batch", quality_run_id="approved", source_system="postgres", source_table=table)
            for r in rows])
        audit.append(dict(table_name=table, load_date=str(DAY), quality_run_id="approved",
                          source_system="postgres", valid_rows=len(rows), status="passed"))
    write(build_audit_path(tmp_path), audit)
    first = event(1, 7, moment(30))
    audit = []
    for day, run, rows in [
        (DAY, "one", [first, event(2, 7, moment(30, 1)), event(3, 8, moment(30)),
                      event(4, None, moment(30)), event(5, 8, moment(30, 12), "add_to_cart")]),
        (DAY, "replay", [first]), (NEXT, "two", [event(6, 8, moment(31))]),
    ]:
        suffix = f"kafka/web_events/event_date={day}/web_events_{run}.parquet"
        write(tmp_path / "bronze" / suffix, [dict(ingestion_id=run)])
        write(tmp_path / "silver" / suffix, [
            dict(r, ingestion_id=run, quality_run_id="web-ok", source_system="kafka",
                 source_table="web_events", source_file=f"web_events_{run}.jsonl") for r in rows])
        audit.append(dict(quality_run_id="web-ok", quality_checked_at=moment(31),
                          event_date=day, run_id=run, ingestion_id=run, source_system="kafka",
                          source_table="web_events", valid_rows=len(rows), status="warning"))
    write(build_streaming_audit_path(tmp_path), audit)
    return tmp_path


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
