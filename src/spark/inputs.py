import json
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from src.utils.paths import build_lake_path
from src.utils.quality_audit import require_approved_event_quality_run, require_approved_quality_run


BATCH_COLUMNS = {
    "customers": ["customer_id"],
    "products": ["product_id", "category"],
    "orders": ["order_id", "customer_id", "order_status"],
    "order_items": ["order_id", "product_id"],
    "payments": ["order_id", "payment_date", "payment_status"],
}
EVENT_COLUMNS = ["event_id", "event_type", "occurred_at", "session_id", "customer_id", "product_id"]


@dataclass(frozen=True)
class ParquetInput:
    table: str
    path: Path


@dataclass(frozen=True)
class SilverFile(ParquetInput):
    quality_run_id: str
    ingestion_id: str
    rows: int


def input_manifest(root: Path, files: list[SilverFile]) -> str:
    """Keep the same provenance in Parquet metadata and Delta commits."""
    return json.dumps([
        {"path": f.path.relative_to(root).as_posix(), "quality_run_id": f.quality_run_id,
         "ingestion_id": f.ingestion_id, "valid_rows": f.rows}
        for f in files
    ])


def _checked_file(
    table: str, silver: Path, bronze: Path, quality_id: str, rows: int,
    *, event_run: str | None = None,
) -> SilverFile:
    ids = set()
    for batch in pq.ParquetFile(bronze).iter_batches(columns=["ingestion_id"]):
        ids.update(batch.column(0).unique().to_pylist())
    if len(ids) != 1 or not all(isinstance(i, str) and i for i in ids):
        raise ValueError(f"{bronze}: no single current ingestion_id")
    ingestion_id = ids.pop()
    expected = {"quality_run_id": quality_id, "ingestion_id": ingestion_id,
                "source_system": "kafka" if event_run else "postgres", "source_table": table}
    if event_run:
        expected["source_file"] = f"web_events_{event_run}.jsonl"
    parquet = pq.ParquetFile(silver)
    if parquet.metadata.num_rows != rows or (not event_run and not rows):
        raise ValueError(f"{silver}: invalid approved row count")
    if not expected.keys() <= set(parquet.schema_arrow.names):
        raise ValueError(f"{silver}: missing provenance columns")
    for batch in parquet.iter_batches(columns=list(expected)):
        for column, value in expected.items():
            if batch.num_rows and batch.column(column).unique().to_pylist() != [value]:
                raise ValueError(f"{silver}: unexpected {column}")
    return SilverFile(table, silver, quality_id, ingestion_id, rows)


def select_inputs(root: Path, load_date: date, event_runs: list[str]) -> list[SilverFile]:
    if not event_runs or len(event_runs) != len(set(event_runs)):
        raise ValueError("Select at least one event run, without repetitions")
    quality_id, counts = require_approved_quality_run(
        load_date, [*BATCH_COLUMNS, "inventory"], root
    )
    files = [
        _checked_file(table, build_lake_path("silver", "postgres", table, load_date, root),
                      build_lake_path("bronze", "postgres", table, load_date, root),
                      quality_id, counts[table])
        for table in BATCH_COLUMNS
    ]
    if len({file.ingestion_id for file in files}) != 1:
        raise ValueError("Batch tables belong to different snapshots")
    for selection in sorted(event_runs):
        day, _, run = selection.partition(":")
        event_date = date.fromisoformat(day)
        if day != event_date.isoformat() or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", run):
            raise ValueError("Expected event run YYYY-MM-DD:RUN_ID")
        audit = require_approved_event_quality_run(event_date, run, data_root=root)
        suffix = Path("kafka/web_events") / f"event_date={day}" / f"web_events_{run}.parquet"
        file = _checked_file("web_events", root / "silver" / suffix, root / "bronze" / suffix,
                             audit["quality_run_id"], int(audit["valid_rows"]), event_run=run)
        if file.ingestion_id != audit["ingestion_id"]:
            raise ValueError(f"{run}: bronze ingestion is newer than the approved silver")
        files.append(file)
    return files
