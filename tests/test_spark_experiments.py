import pytest

pytest.importorskip("pyspark", reason="optional Spark environment")
import pyarrow.parquet as pq

from src.spark.benchmark import parse_args, run
from src.spark.generate_experiment import experiment_files, generate
from src.spark.pandas_reference import summarize_pandas
from src.utils.paths import DEFAULT_DATA_ROOT


def test_experiment_is_reproducible_across_chunks(tmp_path):
    a, b = tmp_path / "first", tmp_path / "second"
    settings = dict(events=50_003, customers=31, products=12, orders=100, seed=7)
    generate(a, **settings)
    generate(b, **settings)
    for left, right in zip(experiment_files(a), experiment_files(b), strict=True):
        assert pq.read_table(left.path).equals(pq.read_table(right.path))

    events = pq.read_table(a / "web_events.parquet").to_pandas()
    assert events.event_id.nunique() == len(events) == settings["events"]
    assert events.groupby("session_id").customer_id.nunique(dropna=False).max() == 1
    orders = pq.read_table(a / "orders.parquet").to_pandas()
    payments = pq.read_table(a / "payments.parquet").to_pandas()
    items = pq.read_table(a / "order_items.parquet").to_pandas()
    assert set(orders.order_id) == set(payments.order_id) == set(items.order_id)
    assert orders.order_status.eq("completed").equals(payments.payment_status.eq("paid"))
    result = summarize_pandas(experiment_files(a))
    assert result.event_count.sum() == settings["events"]
    assert set(result.purchase_history) == {"prior_purchase", "no_prior_purchase", "anonymous"}


def test_skew_and_output_isolation(tmp_path):
    settings = dict(events=100, customers=20, products=10, orders=40, seed=42, hot_share=1)
    target = tmp_path / "hot"
    generate(target, **settings)
    events = pq.read_table(target / "web_events.parquet")
    assert len(events["product_id"].unique()) == 1
    with pytest.raises(FileExistsError):
        generate(target, **settings)
    with pytest.raises(ValueError, match="outside"):
        generate(DEFAULT_DATA_ROOT / "silver", **settings)


@pytest.mark.parametrize("spark_only", [False, True])
def test_experiment_matches_reference(tmp_path, monkeypatch, spark_only):
    target = tmp_path / "small"
    generate(target, events=203, customers=20, products=10, orders=40, seed=7, hot_share=0.8)
    options = ["--repartition", "3", "--cache", "--join", "broadcast"]
    if spark_only:
        options.append("--spark-only")
        monkeypatch.setattr("src.spark.benchmark.summarize_pandas",
                            lambda _: pytest.fail("Spark-only mode must not run pandas"))
    result = run(parse_args([str(target), *options]))

    reference = summarize_pandas(experiment_files(target))
    actual = pq.read_table(result)
    assert result.parent == target.resolve()
    assert sorted(tuple(r.values()) for r in actual.to_pylist()) == sorted(
        reference.itertuples(index=False, name=None)
    )


def test_spark_only_checks_the_generated_event_count(tmp_path):
    target = tmp_path / "incomplete"
    generate(target, events=10, customers=5, products=2, orders=3, seed=7)
    events = target / "web_events.parquet"
    pq.write_table(pq.read_table(events).slice(0, 9), events)

    with pytest.raises(ValueError, match="Unexpected experiment event count"):
        run(parse_args([str(target), "--spark-only"]))
    assert not list(target.glob("result-*.parquet"))
