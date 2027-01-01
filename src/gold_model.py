"""Gold Layer: Star Schema, SCD Type 2 Dimension, Window Analytics & Explain Plan.

Builds analytics-ready Parquet tables:
  - dim_station (SCD Type 2 with surrogate key, SHA-256 hash diff, effective_from/to, is_current)
  - dim_date (calendar dimension with weekend/day-name attributes)
  - fact_charging_sessions (point-in-time joined to dim_station, rolling power draw, CO2, revenue)
  - agg_city_daily_kpis (city daily KPIs + PySpark dense_rank ranking)
  - agg_station_health (consecutive fault streak detection via lag/lead + SLA maintenance score)
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window

from src.io_utils import read_parquet, write_parquet


def build_dim_station_scd2(stations_history_df: DataFrame) -> DataFrame:
    """Construct an SCD Type 2 station dimension using SHA-256 change detection.

    Only creates a new historical version when a tracked business attribute
    (operator, charger_type, max_power_kw, tariff_tier, rate_per_kwh_inr, status)
    actually changes.
    """
    tracked_cols = [
        "station_name",
        "city",
        "zone",
        "operator",
        "charger_type",
        "max_power_kw",
        "connectors",
        "tariff_tier",
        "rate_per_kwh_inr",
        "status",
    ]

    hashed_df = stations_history_df.withColumn(
        "attr_hash",
        F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in tracked_cols]), 256),
    ).withColumn("eff_date", F.to_date("effective_date"))

    # Keep only rows where the attribute hash changed compared to the previous snapshot
    change_win = Window.partitionBy("station_id").orderBy("eff_date")
    changed_df = (
        hashed_df
        .withColumn("prev_hash", F.lag("attr_hash").over(change_win))
        .filter(F.col("prev_hash").isNull() | (F.col("prev_hash") != F.col("attr_hash")))
        .drop("prev_hash")
    )

    # Derive SCD Type 2 validity intervals [effective_from, effective_to]
    scd_win = Window.partitionBy("station_id").orderBy("eff_date")
    dim_station = (
        changed_df
        .withColumn("next_eff_date", F.lead("eff_date").over(scd_win))
        .withColumn("effective_from", F.date_format("eff_date", "yyyy-MM-dd"))
        .withColumn(
            "effective_to",
            F.when(
                F.col("next_eff_date").isNull(),
                F.lit("9999-12-31"),
            ).otherwise(F.date_format(F.date_sub("next_eff_date", 1), "yyyy-MM-dd")),
        )
        .withColumn("is_current", F.col("next_eff_date").isNull())
        .withColumn("version_num", F.row_number().over(scd_win))
        .withColumn(
            "station_sk",
            F.sha2(F.concat_ws("|", F.col("station_id"), F.col("effective_from")), 256).substr(1, 16),
        )
        .select(
            "station_sk",
            "station_id",
            "station_name",
            "city",
            "zone",
            "operator",
            "charger_type",
            "max_power_kw",
            "connectors",
            "tariff_tier",
            "rate_per_kwh_inr",
            "status",
            "version_num",
            "effective_from",
            "effective_to",
            "is_current",
            "attr_hash",
        )
    )
    return dim_station


def build_dim_date(silver_sessions_df: DataFrame) -> DataFrame:
    """Build a compact calendar date dimension covering all observed session dates."""
    return (
        silver_sessions_df
        .select(F.col("session_date").alias("date_key"))
        .distinct()
        .withColumn("dt", F.to_date("date_key"))
        .withColumn("year", F.year("dt"))
        .withColumn("month", F.month("dt"))
        .withColumn("day", F.dayofmonth("dt"))
        .withColumn("day_name", F.date_format("dt", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("dt").isin(1, 7))
        .withColumn("year_month", F.date_format("dt", "yyyy-MM"))
        .drop("dt")
        .orderBy("date_key")
    )


def build_fact_sessions(
    silver_sessions_df: DataFrame,
    dim_station_df: DataFrame,
    biz_cfg: dict[str, Any],
) -> DataFrame:
    """Join sessions to the point-in-time valid SCD2 station row and compute KPIs."""
    co2_factor = float(biz_cfg["co2_kg_saved_per_kwh"])
    peak_mult = float(biz_cfg["peak_surge_multiplier"])
    m_start = int(biz_cfg["peak_start_morning"])
    m_end = int(biz_cfg["peak_end_morning"])
    e_start = int(biz_cfg["peak_start_evening"])
    e_end = int(biz_cfg["peak_end_evening"])

    s = silver_sessions_df.alias("s")
    d = dim_station_df.alias("d")

    # Point-in-time SCD2 join ensures historical sessions use the tariff active on that date!
    joined = s.join(
        d,
        on=(
            (F.col("s.station_id") == F.col("d.station_id"))
            & (F.col("s.session_date") >= F.col("d.effective_from"))
            & (F.col("s.session_date") <= F.col("d.effective_to"))
        ),
        how="inner",
    )

    is_peak_expr = (
        ((F.col("s.session_hour_ist") >= m_start) & (F.col("s.session_hour_ist") < m_end))
        | ((F.col("s.session_hour_ist") >= e_start) & (F.col("s.session_hour_ist") < e_end))
    )

    enriched = (
        joined
        .withColumn("is_peak_hour", is_peak_expr)
        .withColumn(
            "applied_rate_inr",
            F.round(
                F.when(F.col("is_peak_hour"), F.col("d.rate_per_kwh_inr") * peak_mult)
                .otherwise(F.col("d.rate_per_kwh_inr")),
                2,
            ),
        )
        .withColumn(
            "revenue_inr",
            F.round(F.col("s.energy_kwh") * F.col("applied_rate_inr"), 2),
        )
        .withColumn(
            "co2_saved_kg",
            F.round(F.col("s.energy_kwh") * co2_factor, 2),
        )
        .withColumn(
            "utilization_pct",
            F.round(F.least(F.lit(100.0), (F.col("s.avg_power_kw") / F.col("d.max_power_kw")) * 100.0), 1),
        )
        .withColumn("is_faulted", F.col("s.session_status") == "FAULTED")
    )

    # PySpark Window: rolling 3-session average power draw per station
    rolling_win = (
        Window.partitionBy("s.station_id")
        .orderBy("s.session_start_utc", "s.session_id")
        .rowsBetween(-2, 0)
    )
    enriched = enriched.withColumn(
        "rolling_3_avg_kw",
        F.round(F.avg("s.avg_power_kw").over(rolling_win), 2),
    )

    return enriched.select(
        F.col("s.session_id"),
        F.col("d.station_sk"),
        F.col("s.station_id"),
        F.col("d.city"),
        F.col("d.operator"),
        F.col("d.charger_type"),
        F.col("d.tariff_tier"),
        F.col("s.connector_id"),
        F.col("s.vehicle_segment"),
        F.col("s.payment_method"),
        F.col("s.session_status"),
        F.col("s.error_code"),
        F.col("s.firmware_version"),
        F.col("s.session_date"),
        F.col("s.session_hour_ist"),
        F.col("s.session_start_utc"),
        F.col("s.session_end_utc"),
        F.col("s.duration_minutes"),
        F.col("s.energy_kwh"),
        F.col("s.peak_power_kw"),
        F.col("s.avg_power_kw"),
        F.col("rolling_3_avg_kw"),
        F.col("s.battery_start_pct"),
        F.col("s.battery_end_pct"),
        F.col("s.soc_delta_pct"),
        F.col("s.ambient_temp_c"),
        F.col("is_peak_hour"),
        F.col("applied_rate_inr"),
        F.col("revenue_inr"),
        F.col("co2_saved_kg"),
        F.col("utilization_pct"),
        F.col("is_faulted"),
    )


def build_agg_city_daily_kpis(fact_df: DataFrame) -> DataFrame:
    """Aggregate city-level daily KPIs with PySpark dense_rank revenue rankings."""
    daily = (
        fact_df
        .groupBy("session_date", "city")
        .agg(
            F.count("session_id").alias("total_sessions"),
            F.sum(F.when(F.col("session_status") == "COMPLETED", 1).otherwise(0)).alias("completed_sessions"),
            F.sum(F.when(F.col("is_faulted"), 1).otherwise(0)).alias("faulted_sessions"),
            F.round(F.sum("energy_kwh"), 2).alias("total_energy_kwh"),
            F.round(F.sum("revenue_inr"), 2).alias("total_revenue_inr"),
            F.round(F.sum("co2_saved_kg"), 2).alias("total_co2_saved_kg"),
            F.round(F.avg("duration_minutes"), 1).alias("avg_duration_min"),
            F.round(F.avg("utilization_pct"), 1).alias("avg_utilization_pct"),
            F.sum(F.when(F.col("is_peak_hour"), 1).otherwise(0)).alias("peak_sessions"),
        )
        .withColumn(
            "fault_rate_pct",
            F.round((F.col("faulted_sessions") / F.col("total_sessions")) * 100.0, 2),
        )
        .withColumn(
            "uptime_sla_pct",
            F.round(100.0 - F.col("fault_rate_pct"), 2),
        )
    )
    rank_win = Window.partitionBy("session_date").orderBy(F.col("total_revenue_inr").desc())
    return daily.withColumn("city_revenue_rank", F.dense_rank().over(rank_win))


def build_agg_station_health(
    fact_df: DataFrame,
    dim_station_df: DataFrame,
    sla_target_pct: float,
) -> DataFrame:
    """Detect consecutive fault streaks per station using lag() and compute maintenance score."""
    fault_win = Window.partitionBy("station_id").orderBy("session_start_utc", "session_id")
    # Classic Gaps-and-Islands streak detection in PySpark SQL/Window
    with_streaks = (
        fact_df
        .withColumn("prev_faulted", F.lag("is_faulted", 1, False).over(fault_win))
        .withColumn(
            "is_new_group",
            F.when(F.col("is_faulted") != F.col("prev_faulted"), 1).otherwise(0),
        )
        .withColumn("streak_group", F.sum("is_new_group").over(fault_win))
    )

    fault_streaks = (
        with_streaks
        .filter(F.col("is_faulted"))
        .groupBy("station_id", "streak_group")
        .agg(F.count("*").alias("streak_len"))
        .groupBy("station_id")
        .agg(F.max("streak_len").alias("max_consecutive_faults"))
    )

    station_stats = (
        fact_df
        .groupBy("station_id")
        .agg(
            F.count("session_id").alias("total_sessions"),
            F.sum(F.when(F.col("is_faulted"), 1).otherwise(0)).alias("faulted_sessions"),
            F.round(F.sum("energy_kwh"), 2).alias("total_energy_kwh"),
            F.round(F.sum("revenue_inr"), 2).alias("total_revenue_inr"),
            F.round(F.avg("ambient_temp_c"), 1).alias("avg_temp_c"),
            F.round(F.avg("utilization_pct"), 1).alias("avg_utilization_pct"),
            F.max(F.when(F.col("is_faulted"), F.col("error_code"))).alias("last_error_code"),
        )
    )

    current_dim = dim_station_df.filter(F.col("is_current")).select(
        "station_id", "station_name", "city", "operator", "charger_type", "tariff_tier", "status"
    )

    health = (
        current_dim
        .join(station_stats, on="station_id", how="left")
        .join(fault_streaks, on="station_id", how="left")
        .fillna(0, subset=["total_sessions", "faulted_sessions", "max_consecutive_faults"])
        .fillna("NONE", subset=["last_error_code"])
        .withColumn(
            "fault_rate_pct",
            F.when(F.col("total_sessions") > 0, F.round(F.col("faulted_sessions") / F.col("total_sessions") * 100.0, 2))
            .otherwise(0.0),
        )
        .withColumn("uptime_pct", F.round(100.0 - F.col("fault_rate_pct"), 2))
        .withColumn("sla_breached", F.col("uptime_pct") < sla_target_pct)
        .withColumn(
            "maintenance_priority_score",
            F.round(
                F.least(
                    F.lit(100.0),
                    F.col("fault_rate_pct") * 2.2 + F.col("max_consecutive_faults") * 8.5,
                ),
                1,
            ),
        )
        .orderBy(F.col("maintenance_priority_score").desc())
    )
    return health


def run_gold_modeling(
    spark: SparkSession,
    silver_dir: Path,
    gold_dir: Path,
    biz_cfg: dict[str, Any],
    explain_plan_file: Path | None = None,
) -> dict[str, Any]:
    """Run Silver -> Gold Star Schema modeling and persist Catalyst explain plan."""
    silver_sessions = read_parquet(spark, silver_dir / "charging_sessions")
    stations_history = read_parquet(spark, silver_dir / "stations_history")

    dim_station = build_dim_station_scd2(stations_history)
    dim_date = build_dim_date(silver_sessions)
    fact_sessions = build_fact_sessions(silver_sessions, dim_station, biz_cfg)
    agg_city_daily = build_agg_city_daily_kpis(fact_sessions)
    agg_station_health = build_agg_station_health(
        fact_sessions,
        dim_station,
        float(biz_cfg["sla_target_uptime_pct"]),
    )

    # Save Spark Catalyst formatted physical/logical plan for interview walkthroughs
    if explain_plan_file is not None:
        explain_plan_file.parent.mkdir(parents=True, exist_ok=True)
        plan_str = agg_city_daily._jdf.queryExecution().explainString(
            spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
        )
        explain_plan_file.write_text(str(plan_str), encoding="utf-8")

    dim_station_count = write_parquet(dim_station, gold_dir / "dim_station", mode="overwrite", spark=spark)
    dim_date_count = write_parquet(dim_date, gold_dir / "dim_date", mode="overwrite", spark=spark)
    fact_count = write_parquet(
        fact_sessions,
        gold_dir / "fact_charging_sessions",
        mode="overwrite",
        partition_cols=["session_date"],
        spark=spark,
    )
    city_kpi_count = write_parquet(agg_city_daily, gold_dir / "agg_city_daily_kpis", mode="overwrite", spark=spark)
    health_count = write_parquet(agg_station_health, gold_dir / "agg_station_health", mode="overwrite", spark=spark)

    # Count SCD2 changed versions (stations with version_num > 1)
    scd2_changes = dim_station.filter(F.col("version_num") > 1).count()

    return {
        "dim_station_rows": dim_station_count,
        "scd2_version_changes": scd2_changes,
        "dim_date_rows": dim_date_count,
        "fact_sessions_rows": fact_count,
        "agg_city_daily_rows": city_kpi_count,
        "agg_station_health_rows": health_count,
    }
