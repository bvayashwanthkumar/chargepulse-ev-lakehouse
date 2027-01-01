"""DuckDB Analytical Serving Layer, Audit Log & Idempotency Watermark Store.

Registers Gold/Silver Hive-partitioned Parquet tables as DuckDB views and maintains
operational metadata tables (processed_batches, pipeline_audit_runs, dq_rule_metrics)
for idempotent incremental ingestion and pipeline observability.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb


def _parquet_glob(path: Path) -> str:
    return str(path.resolve()).replace("\\", "/") + "/**/*.parquet"


def init_warehouse(db_path: Path) -> None:
    """Initialize operational audit & watermark tables if they do not exist."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path))
    try:
        con.execute("""
            CREATE TABLE IF NOT EXISTS processed_batches (
                batch_id VARCHAR PRIMARY KEY,
                raw_rows INTEGER NOT NULL,
                processed_at_utc VARCHAR NOT NULL
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS pipeline_audit_runs (
                run_id VARCHAR PRIMARY KEY,
                batches_processed VARCHAR,
                io_mode VARCHAR,
                bronze_total INTEGER,
                silver_clean INTEGER,
                quarantine_rows INTEGER,
                duplicates_removed INTEGER,
                dq_pass_rate_pct DOUBLE,
                scd2_version_changes INTEGER,
                fact_rows INTEGER,
                duration_seconds DOUBLE,
                status VARCHAR,
                executed_at_utc VARCHAR
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS dq_rule_metrics (
                run_id VARCHAR,
                rule_name VARCHAR,
                failed_count INTEGER,
                recorded_at_utc VARCHAR
            )
        """)
    finally:
        con.close()


def get_processed_batches(db_path: Path) -> set[str]:
    """Return set of batch IDs already successfully processed."""
    if not db_path.exists():
        return set()
    init_warehouse(db_path)
    con = duckdb.connect(str(db_path))
    try:
        rows = con.execute("SELECT batch_id FROM processed_batches").fetchall()
        return {r[0] for r in rows}
    finally:
        con.close()


def mark_batch_processed(db_path: Path, batch_id: str, raw_rows: int) -> None:
    """Record a batch as ingested in the idempotency watermark table."""
    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    con = duckdb.connect(str(db_path))
    try:
        con.execute(
            """
            INSERT OR REPLACE INTO processed_batches (batch_id, raw_rows, processed_at_utc)
            VALUES (?, ?, ?)
            """,
            [batch_id, raw_rows, now_utc],
        )
    finally:
        con.close()


def record_audit_run(
    db_path: Path,
    run_id: str,
    batches_processed: list[str],
    io_mode: str,
    silver_stats: dict[str, Any],
    gold_stats: dict[str, Any],
    duration_seconds: float,
    status: str = "SUCCESS",
) -> None:
    """Persist one pipeline execution summary and rule-level DQ metrics."""
    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    con = duckdb.connect(str(db_path))
    try:
        con.execute(
            """
            INSERT OR REPLACE INTO pipeline_audit_runs VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            [
                run_id,
                ", ".join(batches_processed) if batches_processed else "NONE (IDEMPOTENT_SKIP)",
                io_mode,
                int(silver_stats["bronze_total"]),
                int(silver_stats["silver_clean_count"]),
                int(silver_stats["quarantine_count"]),
                int(silver_stats["duplicates_removed"]),
                float(silver_stats["dq_pass_rate_pct"]),
                int(gold_stats["scd2_version_changes"]),
                int(gold_stats["fact_sessions_rows"]),
                round(duration_seconds, 2),
                status,
                now_utc,
            ],
        )
        for item in silver_stats.get("rule_breakdown", []):
            con.execute(
                "INSERT INTO dq_rule_metrics VALUES (?, ?, ?, ?)",
                [run_id, item["rule_name"], int(item["failed_count"]), now_utc],
            )
    finally:
        con.close()


def register_lakehouse_views(
    db_path: Path,
    silver_dir: Path,
    gold_dir: Path,
) -> dict[str, int]:
    """Create/refresh DuckDB views over Gold & Silver Parquet tables and return row counts."""
    con = duckdb.connect(str(db_path))
    counts: dict[str, int] = {}
    try:
        # Expose Parquet lakehouse tables directly via zero-copy DuckDB Parquet scans
        table_map = {
            "dim_station": gold_dir / "dim_station",
            "dim_date": gold_dir / "dim_date",
            "fact_charging_sessions": gold_dir / "fact_charging_sessions",
            "agg_city_daily_kpis": gold_dir / "agg_city_daily_kpis",
            "agg_station_health": gold_dir / "agg_station_health",
            "silver_quarantine": silver_dir / "quarantine",
        }
        for view_name, path in table_map.items():
            glob_path = _parquet_glob(path)
            con.execute(
                f"CREATE OR REPLACE VIEW {view_name} AS "
                f"SELECT * FROM read_parquet('{glob_path}', hive_partitioning=true)"
            )
            counts[view_name] = int(con.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()[0])

        # Pre-built analytical SQL views for BI / Dashboard / SQL exploration
        con.execute("""
            CREATE OR REPLACE VIEW vw_hourly_demand_heatmap AS
            SELECT
                city,
                session_hour_ist,
                COUNT(*) AS sessions,
                ROUND(SUM(energy_kwh), 2) AS total_kwh,
                ROUND(SUM(revenue_inr), 2) AS total_revenue_inr,
                ROUND(AVG(utilization_pct), 1) AS avg_utilization_pct
            FROM fact_charging_sessions
            GROUP BY city, session_hour_ist
            ORDER BY city, session_hour_ist
        """)

        con.execute("""
            CREATE OR REPLACE VIEW vw_city_operator_summary AS
            SELECT
                city,
                operator,
                COUNT(*) AS total_sessions,
                ROUND(SUM(energy_kwh), 2) AS energy_kwh,
                ROUND(SUM(revenue_inr), 2) AS revenue_inr,
                ROUND(SUM(co2_saved_kg), 2) AS co2_saved_kg,
                ROUND(AVG(CASE WHEN is_faulted THEN 100.0 ELSE 0.0 END), 2) AS fault_rate_pct
            FROM fact_charging_sessions
            GROUP BY city, operator
            ORDER BY revenue_inr DESC
        """)

        con.execute("""
            CREATE OR REPLACE VIEW vw_maintenance_alerts AS
            SELECT
                station_id,
                station_name,
                city,
                operator,
                charger_type,
                status,
                total_sessions,
                faulted_sessions,
                fault_rate_pct,
                uptime_pct,
                max_consecutive_faults,
                last_error_code,
                sla_breached,
                maintenance_priority_score
            FROM agg_station_health
            ORDER BY maintenance_priority_score DESC
        """)

        con.execute("""
            CREATE OR REPLACE VIEW vw_scd2_station_changes AS
            SELECT
                station_id,
                station_name,
                city,
                operator,
                charger_type,
                max_power_kw,
                tariff_tier,
                rate_per_kwh_inr,
                status,
                version_num,
                effective_from,
                effective_to,
                is_current
            FROM dim_station
            WHERE station_id IN (
                SELECT station_id FROM dim_station GROUP BY station_id HAVING COUNT(*) > 1
            )
            ORDER BY station_id, version_num
        """)
    finally:
        con.close()
    return counts
