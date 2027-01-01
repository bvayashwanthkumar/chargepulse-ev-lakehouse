-- ChargePulse EV Charging Lakehouse — Showcase Analytical Queries (DuckDB SQL)
-- Execute against: data/warehouse/chargepulse.duckdb

-- 1. Executive City Performance with Revenue Share % (CTE + Window)
WITH city_totals AS (
    SELECT
        city,
        COUNT(*) AS sessions,
        ROUND(SUM(energy_kwh), 2) AS total_kwh,
        ROUND(SUM(revenue_inr), 2) AS revenue_inr,
        ROUND(SUM(co2_saved_kg), 2) AS co2_saved_kg
    FROM fact_charging_sessions
    GROUP BY city
)
SELECT
    city,
    sessions,
    total_kwh,
    revenue_inr,
    ROUND(100.0 * revenue_inr / SUM(revenue_inr) OVER (), 2) AS revenue_share_pct,
    co2_saved_kg
FROM city_totals
ORDER BY revenue_inr DESC;


-- 2. Peak vs Off-Peak Pricing Impact Analysis
SELECT
    CASE WHEN is_peak_hour THEN 'Peak (IST 08-11, 18-22)' ELSE 'Off-Peak' END AS tariff_window,
    COUNT(*) AS sessions,
    ROUND(AVG(applied_rate_inr), 2) AS avg_rate_inr_per_kwh,
    ROUND(SUM(energy_kwh), 2) AS total_kwh,
    ROUND(SUM(revenue_inr), 2) AS total_revenue_inr
FROM fact_charging_sessions
GROUP BY tariff_window;


-- 3. Station Reliability Alerts & Consecutive Fault Streaks (SLA < 95%)
SELECT
    station_id,
    station_name,
    city,
    operator,
    uptime_pct,
    fault_rate_pct,
    max_consecutive_faults,
    last_error_code,
    maintenance_priority_score
FROM vw_maintenance_alerts
WHERE sla_breached = TRUE
ORDER BY maintenance_priority_score DESC;


-- 4. SCD Type 2 Audit Trail — Stations with Tariff/Capacity/Operator Changes
SELECT
    station_id,
    version_num,
    operator,
    charger_type,
    max_power_kw,
    tariff_tier,
    rate_per_kwh_inr,
    status,
    effective_from,
    effective_to,
    is_current
FROM vw_scd2_station_changes;


-- 5. Data Quality Dead-Letter Queue Breakdown by Failed Rule
SELECT
    rule_name,
    SUM(failed_count) AS total_failures
FROM dq_rule_metrics
GROUP BY rule_name
ORDER BY total_failures DESC;


-- 6. Daily City Revenue Rank Progression (PySpark pre-computed dense_rank check)
SELECT
    session_date,
    city,
    total_sessions,
    total_revenue_inr,
    uptime_sla_pct,
    city_revenue_rank
FROM agg_city_daily_kpis
WHERE city_revenue_rank <= 3
ORDER BY session_date, city_revenue_rank;


-- 7. Payment Method Mix & Average Ticket Size by Vehicle Segment
SELECT
    vehicle_segment,
    payment_method,
    COUNT(*) AS sessions,
    ROUND(AVG(revenue_inr), 2) AS avg_ticket_inr,
    ROUND(AVG(duration_minutes), 1) AS avg_duration_min
FROM fact_charging_sessions
WHERE session_status = 'COMPLETED'
GROUP BY vehicle_segment, payment_method
ORDER BY vehicle_segment, sessions DESC;
