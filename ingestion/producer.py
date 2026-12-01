"""Generate synthetic clickstream events and land them as day-partitioned JSONL.

Output layout (ODS layer):
    data/raw/events/dt=YYYY-MM-DD/part-0.jsonl

Usage:
    python ingestion/producer.py --days 7 --events-per-day 200000
"""
from __future__ import annotations

import argparse
import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"

EVENT_TYPES = ["view", "click", "add_to_cart", "purchase"]
EVENT_WEIGHTS = [60, 25, 10, 5]
PAGES = ["/home", "/search", "/product", "/cart", "/checkout"]
DEVICES = ["ios", "android", "web"]


def make_event(ts: datetime, n_users: int) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"u{random.randint(1, n_users):06d}",
        "session_id": str(uuid.uuid4()),
        "event_type": random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS)[0],
        "page": random.choice(PAGES),
        "device": random.choice(DEVICES),
        "ts": ts.isoformat(),
    }


def run(days: int, events_per_day: int, n_users: int, out_dir: Path) -> None:
    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    total = 0
    for d in range(days):
        day = today - timedelta(days=days - 1 - d)
        part_dir = out_dir / "events" / f"dt={day:%Y-%m-%d}"
        part_dir.mkdir(parents=True, exist_ok=True)
        target = part_dir / "part-0.jsonl"

        with target.open("w", encoding="utf-8") as fh:
            for _ in range(events_per_day):
                second = random.randint(0, 86399)
                ts = day + timedelta(seconds=second)
                fh.write(json.dumps(make_event(ts, n_users), ensure_ascii=False) + "\n")

        total += events_per_day
        print(f"[producer] {target}  ({events_per_day:,} events)")

    print(f"[producer] done: {total:,} events over {days} day(s) -> {out_dir}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Synthetic clickstream producer")
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--events-per-day", type=int, default=200_000)
    parser.add_argument("--users", type=int, default=20_000)
    parser.add_argument("--out", type=Path, default=RAW_DIR)
    args = parser.parse_args()

    run(args.days, args.events_per_day, args.users, args.out)


if __name__ == "__main__":
    main()
