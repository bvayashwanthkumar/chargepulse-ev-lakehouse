"""Bronze Layer: raw append-only ingestion with lineage metadata.

Reads raw JSONL telemetry files line-by-line (never drops malformed JSON silently!)
and station master CSV snapshots, stamps ingestion metadata (_batch_id, _source_file,
_ingested_at_utc, _is_corrupt_json), and writes Bronze Parquet tables.
"""

from __future__ import annotations

import csv
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, DoubleType, StringType, StructField, StructType

from src.io_utils import write_parquet

BRONZE_EVENTS_SCHEMA = StructType([
    StructField("raw_payload", StringType(), True),
    StructField("_is_corrupt_json", IntegerType(), False),
    StructField("batch_id", StringType(), False),
    StructField("_source_file", StringType(), False),
    StructField("_ingested_at_utc", StringType(), False),
])

BRONZE_STATIONS_SCHEMA = StructType([
    StructField("station_id", StringType(), True),
    StructField("station_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("zone", StringType(), True),
    StructField("operator", StringType(), True),
    StructField("charger_type", StringType(), True),
    StructField("max_power_kw", IntegerType(), True),
    StructField("connectors", IntegerType(), True),
    StructField("tariff_tier", StringType(), True),
    StructField("rate_per_kwh_inr", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("effective_date", StringType(), True),
    StructField("batch_id", StringType(), False),
    StructField("_source_file", StringType(), False),
    StructField("_ingested_at_utc", StringType(), False),
])


def ingest_batch_to_bronze(
    spark: SparkSession,
    batch_dir: Path,
    bronze_dir: Path,
) -> dict[str, Any]:
    """Ingest one landing batch into Bronze raw Parquet tables."""
    batch_id = batch_dir.name
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    events_file = batch_dir / "charging_sessions.jsonl"
    stations_file = batch_dir / "stations_snapshot.csv"

    # 1. Read raw JSONL lines and flag syntactically corrupt JSON payloads
    event_rows: list[tuple[str, int, str, str, str]] = []
    corrupt_json_count = 0
    with events_file.open("r", encoding="utf-8") as fh:
        for line in fh:
            stripped = line.strip()
            if not stripped:
                continue
            is_corrupt = 0
            try:
                parsed = json.loads(stripped)
                if not isinstance(parsed, dict):
                    is_corrupt = 1
            except json.JSONDecodeError:
                is_corrupt = 1
            if is_corrupt:
                corrupt_json_count += 1
            event_rows.append((stripped, is_corrupt, batch_id, events_file.name, ingested_at))

    bronze_events_df = spark.createDataFrame(event_rows, schema=BRONZE_EVENTS_SCHEMA)
    events_target = bronze_dir / "raw_sessions"
    events_written = write_parquet(
        bronze_events_df,
        events_target,
        mode="overwrite_partitions",
        partition_cols=["batch_id"],
        spark=spark,
    )

    # 2. Read station master snapshot CSV
    station_rows: list[tuple[Any, ...]] = []
    with stations_file.open("r", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            station_rows.append((
                row["station_id"],
                row["station_name"],
                row["city"],
                row["zone"],
                row["operator"],
                row["charger_type"],
                int(row["max_power_kw"]),
                int(row["connectors"]),
                row["tariff_tier"],
                float(row["rate_per_kwh_inr"]),
                row["status"],
                row["effective_date"],
                batch_id,
                stations_file.name,
                ingested_at,
            ))

    bronze_stations_df = spark.createDataFrame(station_rows, schema=BRONZE_STATIONS_SCHEMA)
    stations_target = bronze_dir / "raw_stations"
    stations_written = write_parquet(
        bronze_stations_df,
        stations_target,
        mode="overwrite_partitions",
        partition_cols=["batch_id"],
        spark=spark,
    )

    return {
        "batch_id": batch_id,
        "bronze_events_count": events_written,
        "bronze_corrupt_json_count": corrupt_json_count,
        "bronze_stations_count": stations_written,
        "ingested_at_utc": ingested_at,
    }
