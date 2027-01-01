"""Silver Layer: schema enforcement, deduplication, YAML-driven DQ & Quarantine (DLQ).

Transforms raw Bronze JSONL records into typed, cleansed, deduplicated Silver Parquet
tables while routing corrupt JSON payloads and rule-violating records to a structured
Quarantine (Dead-Letter Queue) table with exact failure reason codes.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
from pyspark.sql.window import Window

from src.io_utils import read_parquet, write_parquet

SESSION_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("station_id", StringType(), True),
    StructField("connector_id", IntegerType(), True),
    StructField("vehicle_segment", StringType(), True),
    StructField("session_start_ts", StringType(), True),
    StructField("session_end_ts", StringType(), True),
    StructField("energy_kwh", DoubleType(), True),
    StructField("peak_power_kw", DoubleType(), True),
    StructField("battery_start_pct", DoubleType(), True),
    StructField("battery_end_pct", DoubleType(), True),
    StructField("ambient_temp_c", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("session_status", StringType(), True),
    StructField("error_code", StringType(), True),
    StructField("firmware_version", StringType(), True),
])


def evaluate_dq_rules(
    parsed_df: DataFrame,
    valid_station_ids_df: DataFrame,
    dq_cfg: dict[str, Any],
) -> tuple[DataFrame, DataFrame]:
    """Apply declarative YAML data quality rules using pure PySpark expressions.

    Returns:
        (clean_df, quarantined_df)
    """
    rules = dq_cfg["rules"]
    ranges = rules["ranges"]
    allowed = rules["allowed_values"]
    cross = rules["cross_field_checks"]

    # Broadcast small station dimension lookup for fast referential integrity check
    known_stations = F.broadcast(
        valid_station_ids_df.select(F.col("station_id").alias("_ref_station_id")).distinct()
    )

    df = parsed_df.join(
        known_stations,
        parsed_df["station_id"] == known_stations["_ref_station_id"],
        how="left",
    )

    # Compute session duration and derived timestamps
    df = (
        df
        .withColumn("start_ts", F.to_timestamp("session_start_ts"))
        .withColumn("end_ts", F.to_timestamp("session_end_ts"))
        .withColumn(
            "duration_minutes",
            F.round((F.unix_timestamp("end_ts") - F.unix_timestamp("start_ts")) / 60.0, 2),
        )
    )

    # Build a list of rule-check expressions (returns rule name when violated, else NULL)
    failed_exprs = [
        F.when(F.col("_is_corrupt_json") == 1, F.lit("CORRUPT_JSON")),
        F.when(
            (F.col("_is_corrupt_json") == 0)
            & (
                F.col("session_id").isNull()
                | (F.trim(F.col("session_id")) == "")
                | F.col("station_id").isNull()
                | (F.trim(F.col("station_id")) == "")
                | F.col("start_ts").isNull()
                | F.col("end_ts").isNull()
                | F.col("session_status").isNull()
            ),
            F.lit("NOT_NULL_KEYS"),
        ),
        F.when(
            (F.col("_is_corrupt_json") == 0)
            & (
                F.col("energy_kwh").isNull()
                | (F.col("energy_kwh") < ranges["energy_kwh"]["min"])
                | (F.col("energy_kwh") > ranges["energy_kwh"]["max"])
            ),
            F.lit("VALID_ENERGY_RANGE"),
        ),
        F.when(
            (F.col("_is_corrupt_json") == 0)
            & (
                F.col("ambient_temp_c").isNull()
                | (F.col("ambient_temp_c") < ranges["ambient_temp_c"]["min"])
                | (F.col("ambient_temp_c") > ranges["ambient_temp_c"]["max"])
            ),
            F.lit("VALID_TEMPERATURE"),
        ),
        F.when(
            (F.col("_is_corrupt_json") == 0)
            & (
                F.col("duration_minutes").isNull()
                | (F.col("duration_minutes") < ranges["duration_minutes"]["min"])
                | (F.col("duration_minutes") > ranges["duration_minutes"]["max"])
            ),
            F.lit("VALID_DURATION"),
        ),
        F.when(
            (F.col("_is_corrupt_json") == 0)
            & (
                F.col("battery_start_pct").isNull()
                | F.col("battery_end_pct").isNull()
                | (F.col("battery_start_pct") < ranges["battery_start_pct"]["min"])
                | (F.col("battery_start_pct") > ranges["battery_start_pct"]["max"])
                | (F.col("battery_end_pct") < ranges["battery_end_pct"]["min"])
                | (F.col("battery_end_pct") > ranges["battery_end_pct"]["max"])
            ),
            F.lit("VALID_BATTERY_RANGE"),
        ),
        F.when(
            (F.col("_is_corrupt_json") == 0)
            & ~F.col("session_status").isin(allowed["session_status"]),
            F.lit("VALID_SESSION_STATUS"),
        ),
        F.when(
            (F.col("_is_corrupt_json") == 0)
            & ~F.col("payment_method").isin(allowed["payment_method"]),
            F.lit("VALID_PAYMENT_METHOD"),
        ),
    ]

    if cross.get("completed_positive_energy", True):
        failed_exprs.append(
            F.when(
                (F.col("_is_corrupt_json") == 0)
                & (F.col("session_status") == "COMPLETED")
                & (F.col("energy_kwh") <= 0.0),
                F.lit("COMPLETED_POSITIVE_ENERGY"),
            )
        )

    if cross.get("completed_battery_increase", True):
        failed_exprs.append(
            F.when(
                (F.col("_is_corrupt_json") == 0)
                & (F.col("session_status") == "COMPLETED")
                & (F.col("battery_end_pct") < F.col("battery_start_pct")),
                F.lit("COMPLETED_SOC_INCREASE"),
            )
        )

    if cross.get("referential_integrity_station", True):
        failed_exprs.append(
            F.when(
                (F.col("_is_corrupt_json") == 0)
                & F.col("station_id").isNotNull()
                & F.col("_ref_station_id").isNull(),
                F.lit("VALID_STATION_REF"),
            )
        )

    df = df.withColumn("dq_failed_rules_arr", F.array(*failed_exprs))
    df = df.withColumn(
        "dq_failed_rules",
        F.concat_ws(";", F.expr("filter(dq_failed_rules_arr, x -> x is not null)")),
    ).withColumn(
        "dq_passed",
        F.col("dq_failed_rules") == "",
    )

    clean_df = df.filter(F.col("dq_passed")).drop(
        "_ref_station_id", "dq_failed_rules_arr", "dq_failed_rules", "dq_passed", "raw_payload", "_is_corrupt_json"
    )
    quarantined_df = df.filter(~F.col("dq_passed")).select(
        "event_id",
        "session_id",
        "station_id",
        "session_status",
        "energy_kwh",
        "ambient_temp_c",
        "duration_minutes",
        "battery_start_pct",
        "battery_end_pct",
        "dq_failed_rules",
        "batch_id",
        "_source_file",
        "_ingested_at_utc",
        F.substring("raw_payload", 1, 240).alias("raw_snippet"),
    )
    return clean_df, quarantined_df


def deduplicate_sessions(df: DataFrame) -> tuple[DataFrame, int]:
    """Keep one authoritative event per session_id using a PySpark window function."""
    before_count = df.count()
    dedup_window = Window.partitionBy("session_id").orderBy(
        F.col("_ingested_at_utc").desc(),
        F.col("event_id").asc(),
    )
    dedup_df = (
        df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    after_count = dedup_df.count()
    return dedup_df, max(0, before_count - after_count)


def run_silver_transform(
    spark: SparkSession,
    bronze_dir: Path,
    silver_dir: Path,
    dq_cfg: dict[str, Any],
) -> dict[str, Any]:
    """Run Bronze -> Silver cleansing, deduplication, DQ validation, and Quarantine."""
    bronze_events = read_parquet(spark, bronze_dir / "raw_sessions")
    bronze_stations = read_parquet(spark, bronze_dir / "raw_stations")

    bronze_total = bronze_events.count()

    # Parse raw JSON string using explicit StructType schema (never inferSchema!)
    parsed_events = (
        bronze_events
        .withColumn(
            "parsed",
            F.when(
                F.col("_is_corrupt_json") == 0,
                F.from_json(F.col("raw_payload"), SESSION_EVENT_SCHEMA),
            ),
        )
        .select("parsed.*", "raw_payload", "_is_corrupt_json", "batch_id", "_source_file", "_ingested_at_utc")
    )

    # Evaluate declarative YAML DQ rules -> split clean vs quarantine
    valid_stations_df = bronze_stations.select("station_id").distinct()
    dq_clean_df, quarantined_df = evaluate_dq_rules(parsed_events, valid_stations_df, dq_cfg)

    quarantine_count = quarantined_df.count()

    # Deduplicate clean records on business key (session_id)
    dedup_clean_df, duplicates_removed = deduplicate_sessions(dq_clean_df)

    # Standardize types & enrich Silver session columns (session_date in IST for local ops)
    silver_sessions_df = (
        dedup_clean_df
        .withColumn("start_ist_ts", F.from_utc_timestamp("start_ts", "Asia/Kolkata"))
        .withColumn("session_date", F.date_format("start_ist_ts", "yyyy-MM-dd"))
        .withColumn("session_hour_ist", F.hour("start_ist_ts"))
        .withColumn("soc_delta_pct", F.round(F.col("battery_end_pct") - F.col("battery_start_pct"), 2))
        .withColumn("avg_power_kw", F.round(F.col("energy_kwh") / (F.col("duration_minutes") / 60.0), 2))
        .withColumn("error_code", F.coalesce(F.col("error_code"), F.lit("NONE")))
        .withColumn("session_start_utc", F.date_format("start_ts", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("session_end_utc", F.date_format("end_ts", "yyyy-MM-dd HH:mm:ss"))
        .drop("start_ts", "end_ts", "start_ist_ts", "session_start_ts", "session_end_ts")
    )

    silver_clean_count = write_parquet(
        silver_sessions_df,
        silver_dir / "charging_sessions",
        mode="overwrite",
        partition_cols=["session_date"],
        spark=spark,
    )
    write_parquet(
        quarantined_df,
        silver_dir / "quarantine",
        mode="overwrite",
        partition_cols=["batch_id"],
        spark=spark,
    )

    # Standardize Silver station snapshots (dedup per station_id + effective_date)
    stn_win = Window.partitionBy("station_id", "effective_date").orderBy(F.col("_ingested_at_utc").desc())
    silver_stations_df = (
        bronze_stations
        .withColumn("_rn", F.row_number().over(stn_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    write_parquet(
        silver_stations_df,
        silver_dir / "stations_history",
        mode="overwrite",
        spark=spark,
    )

    # Rule-level DQ failure breakdown for observability dashboard
    rule_breakdown_df = (
        quarantined_df
        .withColumn("rule_name", F.explode(F.split(F.col("dq_failed_rules"), ";")))
        .groupBy("rule_name")
        .count()
        .orderBy(F.col("count").desc())
    )
    rule_breakdown = [
        {"rule_name": r["rule_name"], "failed_count": int(r["count"])}
        for r in rule_breakdown_df.collect()
    ]

    dq_pass_rate = round(
        ((bronze_total - quarantine_count) / bronze_total * 100.0) if bronze_total > 0 else 0.0,
        2,
    )

    return {
        "bronze_total": bronze_total,
        "silver_clean_count": silver_clean_count,
        "quarantine_count": quarantine_count,
        "duplicates_removed": duplicates_removed,
        "dq_pass_rate_pct": dq_pass_rate,
        "rule_breakdown": rule_breakdown,
    }
