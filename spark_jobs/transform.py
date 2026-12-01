"""Clean raw JSONL events into deduplicated Parquet (DWD layer).

Input : data/raw/events/dt=*/*.jsonl
Output: data/processed/events/dt=*/  (parquet, partitioned by dt)

Windows note: PySpark needs winutils.exe + HADOOP_HOME on PATH, otherwise
local writes fail with "Could not locate executable null\bin\winutils.exe".
"""
from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"

VALID_EVENTS = ["view", "click", "add_to_cart", "purchase"]


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def run(raw_dir: Path, out_dir: Path) -> None:
    spark = build_spark("clean-clickstream")
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.json(str(raw_dir / "events"))

    cleaned = (
        df.filter(F.col("event_id").isNotNull())
          .filter(F.col("user_id").isNotNull())
          .filter(F.col("event_type").isin(VALID_EVENTS))
          .withColumn("ts", F.to_timestamp("ts"))
          .withColumn("dt", F.to_date("ts"))
          .dropDuplicates(["event_id"])
          .filter(F.col("dt").isNotNull())
    )

    print(f"[transform] input rows  : {df.count():,}")
    print(f"[transform] cleaned rows: {cleaned.count():,}")

    (
        cleaned.write.mode("overwrite")
        .partitionBy("dt")
        .parquet(str(out_dir / "events"))
    )
    print(f"[transform] wrote parquet -> {out_dir / 'events'}")

    spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Raw JSONL -> cleaned Parquet")
    parser.add_argument("--raw", type=Path, default=RAW_DIR)
    parser.add_argument("--out", type=Path, default=PROCESSED_DIR)
    args = parser.parse_args()
    run(args.raw, args.out)


if __name__ == "__main__":
    main()
