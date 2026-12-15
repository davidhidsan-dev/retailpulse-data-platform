from collections.abc import Sequence
from datetime import date
from pathlib import Path

import pandas as pd

from src.utils.paths import DEFAULT_DATA_ROOT, build_audit_path, build_streaming_audit_path


def require_approved_quality_run(
    load_date: date,
    tables: Sequence[str],
    data_root: Path | str = DEFAULT_DATA_ROOT,
) -> tuple[str, dict[str, int]]:
    audit_path = build_audit_path(data_root)
    if not audit_path.is_file():
        raise ValueError(f"No quality audit found for load_date={load_date}")

    audit = pd.read_parquet(audit_path)
    required = {
        "load_date", "source_system", "quality_run_id", "table_name",
        "status", "valid_rows",
    }
    missing = required.difference(audit.columns)
    if missing:
        raise ValueError(f"Quality audit is missing columns: {', '.join(sorted(missing))}")

    partition_audit = audit.loc[
        audit["load_date"].eq(load_date.isoformat())
        & audit["source_system"].eq("postgres")
    ]
    if partition_audit.empty:
        raise ValueError(f"No quality audit found for load_date={load_date}")

    run_id = partition_audit.iloc[-1]["quality_run_id"]
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("Latest quality audit has no quality_run_id")
    latest_run = partition_audit.loc[partition_audit["quality_run_id"].eq(run_id)]
    expected_rows: dict[str, int] = {}
    for table in tables:
        table_audit = latest_run.loc[latest_run["table_name"].eq(table)]
        if len(table_audit) != 1 or table_audit.iloc[0]["status"] not in {
            "passed", "warning"
        }:
            raise ValueError(
                f"Latest quality run {run_id} did not approve {table} "
                f"for load_date={load_date}"
            )
        expected_rows[table] = int(table_audit.iloc[0]["valid_rows"])
    return run_id, expected_rows


def require_approved_event_quality_run(
    event_date: date,
    run_id: str,
    *,
    data_root: Path | str = DEFAULT_DATA_ROOT,
) -> pd.Series:
    audit_path = build_streaming_audit_path(data_root)
    if not audit_path.is_file():
        raise ValueError(
            f"No streaming quality audit found for event_date={event_date} "
            f"and run_id={run_id}"
        )

    audit = pd.read_parquet(audit_path)
    required = {
        "quality_run_id",
        "quality_checked_at",
        "event_date",
        "run_id",
        "ingestion_id",
        "source_system",
        "source_table",
        "valid_rows",
        "status",
    }
    missing = required.difference(audit.columns)
    if missing:
        raise ValueError(
            "Streaming quality audit is missing columns: "
            + ", ".join(sorted(missing))
        )

    checked_at = pd.to_datetime(
        audit["quality_checked_at"], errors="coerce", utc=True
    )
    event_dates = pd.to_datetime(audit["event_date"], errors="coerce").dt.date
    selected = audit.loc[
        event_dates.eq(event_date)
        & audit["run_id"].eq(run_id)
        & audit["source_system"].eq("kafka")
        & audit["source_table"].eq("web_events")
    ].copy()
    selected["_checked_at"] = checked_at.loc[selected.index]
    if selected.empty:
        raise ValueError(
            f"No streaming quality audit found for event_date={event_date} "
            f"and run_id={run_id}"
        )
    if selected["_checked_at"].isna().any():
        raise ValueError("Streaming quality audit has invalid quality_checked_at")

    latest = selected.sort_values("_checked_at").iloc[-1]
    if latest["status"] not in {"passed", "warning"}:
        raise ValueError(
            f"Latest streaming quality run did not approve run_id={run_id}"
        )
    if not isinstance(latest["quality_run_id"], str) or not latest[
        "quality_run_id"
    ]:
        raise ValueError("Latest streaming quality audit has no quality_run_id")
    if not isinstance(latest["ingestion_id"], str) or not latest["ingestion_id"]:
        raise ValueError("Latest streaming quality audit has no ingestion_id")
    return latest
