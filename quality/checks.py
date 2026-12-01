"""Data quality assertions on the cleaned Parquet layer.

Run standalone: python quality/checks.py
Exits non-zero on the first failed assertion, so it can gate a DAG task.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
PROCESSED = PROJECT_ROOT / "data" / "processed" / "events"

REQUIRED_COLUMNS = {
    "event_id", "user_id", "session_id", "event_type", "page", "device", "ts", "dt",
}
VALID_EVENT_TYPES = {"view", "click", "add_to_cart", "purchase"}


def fail(msg: str) -> None:
    print(f"[FAIL] {msg}")
    sys.exit(1)


def check_columns(df: pd.DataFrame) -> None:
    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        fail(f"missing columns: {sorted(missing)}")
    print(f"[ok] columns present ({len(df.columns)})")


def check_no_null_keys(df: pd.DataFrame) -> None:
    for col in ("event_id", "user_id"):
        nulls = int(df[col].isna().sum())
        if nulls:
            fail(f"{col} has {nulls} nulls")
    print("[ok] no null keys")


def check_event_id_unique(df: pd.DataFrame) -> None:
    dupes = int(df["event_id"].duplicated().sum())
    if dupes:
        fail(f"{dupes} duplicate event_id values")
    print("[ok] event_id unique")


def check_event_types(df: pd.DataFrame) -> None:
    unexpected = set(df["event_type"].dropna().unique()) - VALID_EVENT_TYPES
    if unexpected:
        fail(f"unexpected event types: {sorted(unexpected)}")
    print("[ok] event types within contract")


def check_row_volume(df: pd.DataFrame, minimum: int = 1) -> None:
    if len(df) < minimum:
        fail(f"only {len(df)} rows, expected at least {minimum}")
    print(f"[ok] row volume: {len(df):,}")


def main() -> None:
    if not PROCESSED.exists():
        fail(f"no processed data at {PROCESSED}; run spark_jobs/transform.py first")

    df = pd.read_parquet(PROCESSED)
    print(f"[info] loaded {len(df):,} rows from {PROCESSED}")

    check_columns(df)
    check_no_null_keys(df)
    check_event_id_unique(df)
    check_event_types(df)
    check_row_volume(df)

    print("[done] all quality checks passed")


if __name__ == "__main__":
    main()
