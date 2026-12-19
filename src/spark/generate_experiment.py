import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from src.spark.inputs import BATCH_COLUMNS, ParquetInput
from src.utils.paths import DEFAULT_DATA_ROOT


CHUNK = 50_000
CATEGORIES = ["Books", "Electronics", "Home", "Sports", "Clothing"]


def experiment_files(directory: Path) -> list[ParquetInput]:
    return [ParquetInput(name, directory / f"{name}.parquet")
            for name in (*BATCH_COLUMNS, "web_events")]


def generate(directory: Path, *, events: int, orders: int, customers: int,
             products: int, seed: int, hot_share: float = 0.0) -> None:
    if min(events, orders, customers, products) < 1 or not 0 <= hot_share <= 1:
        raise ValueError("Counts must be positive and hot_share between 0 and 1")
    if directory.resolve().is_relative_to(DEFAULT_DATA_ROOT.resolve()):
        raise ValueError("Keep experiments outside the RetailPulse lake")
    rng = np.random.default_rng(seed)
    directory.mkdir(parents=True, exist_ok=False)

    def write(name, **columns):
        pq.write_table(pa.table(columns), directory / f"{name}.parquet", row_group_size=CHUNK)

    write("customers", customer_id=np.arange(1, customers + 1))
    write("products", product_id=np.arange(1, products + 1),
          category=np.resize(CATEGORIES, products))

    order_ids = np.arange(1, orders + 1)
    buyers = rng.integers(1, customers + 1, orders)
    items = rng.integers(1, products + 1, orders)
    paid = order_ids % 10 != 0
    write("orders", order_id=order_ids, customer_id=buyers,
          order_status=np.where(paid, "completed", "cancelled"))
    write("order_items", order_id=order_ids, product_id=items)
    start = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp())
    write("payments", order_id=order_ids, payment_status=np.where(paid, "paid", "failed"),
          payment_date=pa.array(start + rng.integers(0, 30 * 86400, orders), type=pa.timestamp("s", "UTC")))

    schema = pa.schema([
        ("event_id", pa.string()), ("event_type", pa.string()),
        ("occurred_at", pa.timestamp("s", "UTC")), ("session_id", pa.string()),
        ("customer_id", pa.int64()), ("product_id", pa.int64()),
    ])
    with pq.ParquetWriter(directory / "web_events.parquet", schema) as writer:
        for first in range(0, events, CHUNK):
            ids = np.arange(first, min(first + CHUNK, events))
            sessions = (len(ids) + 3) // 4
            selected = rng.integers(0, orders, sessions)
            selected[rng.random(sessions) < hot_share] = 0
            anonymous = np.repeat(rng.random(sessions) < 0.1, 4)[:len(ids)]
            source = np.repeat(selected, 4)[:len(ids)]
            seconds = np.repeat(rng.integers(0, 60 * 86400, sessions), 4)[:len(ids)]
            writer.write_table(pa.Table.from_pydict({
                "event_id": pa.array(ids).cast(pa.string()),
                "event_type": np.where(ids % 4 == 3, "add_to_cart", "product_view"),
                "occurred_at": start + seconds + ids % 4,
                "session_id": pa.array(ids // 4).cast(pa.string()),
                "customer_id": pa.array(buyers[source], mask=anonymous),
                "product_id": items[source],
            }, schema=schema))

    metadata = dict(events=events, orders=orders, customers=customers, products=products,
                    seed=seed, hot_share=hot_share)
    (directory / "experiment.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate isolated purchase activity inputs")
    parser.add_argument("directory", type=Path)
    parser.add_argument("--events", type=int, default=100_000)
    parser.add_argument("--orders", type=int, default=25_000)
    parser.add_argument("--customers", type=int, default=5_000)
    parser.add_argument("--products", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--hot-share", type=float, default=0.0)
    generate(**vars(parser.parse_args()))
