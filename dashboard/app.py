"""ChargePulse EV Charging Lakehouse — Analytics & Pipeline Observability Dashboard.

Reads directly from the DuckDB analytical warehouse backed by Hive-partitioned
Gold & Silver Parquet tables.

Run with:
    streamlit run dashboard/app.py
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / "data" / "warehouse" / "chargepulse.duckdb"
EXPLAIN_PLAN_PATH = PROJECT_ROOT / "data" / "warehouse" / "spark_explain_plan.txt"

st.set_page_config(
    page_title="ChargePulse EV Lakehouse",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Subtle polished styling for KPI cards and headers
st.markdown(
    """
    <style>
    .block-container { padding-top: 1.5rem; padding-bottom: 2rem; }
    div[data-testid="stMetric"] {
        background: rgba(15, 118, 110, 0.08);
        border: 1px solid rgba(45, 212, 191, 0.25);
        border-radius: 12px;
        padding: 14px 16px;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


def query_duckdb(sql: str) -> pd.DataFrame:
    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        return con.execute(sql).df()
    finally:
        con.close()


def _sql_in(values: list[str]) -> str:
    escaped = [v.replace("'", "''") for v in values]
    return ", ".join(f"'{v}'" for v in escaped)


def main() -> None:
    st.title("⚡ ChargePulse EV Charging Network Lakehouse")
    st.caption(
        "Medallion Architecture (Bronze → Silver → Gold)  •  PySpark 3.5  •  "
        "SCD Type 2  •  DQ Quarantine (DLQ)  •  DuckDB OLAP Warehouse"
    )

    if not DB_PATH.exists():
        st.warning(
            "Warehouse database not found yet. Run the pipeline first:\n\n"
            "`python run_pipeline.py`"
        )
        st.stop()

    # Load filter options
    filters_df = query_duckdb(
        "SELECT DISTINCT city, operator, charger_type, session_date "
        "FROM fact_charging_sessions ORDER BY session_date"
    )
    cities = sorted(filters_df["city"].unique().tolist())
    operators = sorted(filters_df["operator"].unique().tolist())
    charger_types = sorted(filters_df["charger_type"].unique().tolist())
    all_dates = sorted(filters_df["session_date"].astype(str).unique().tolist())

    with st.sidebar:
        st.header("Filters")
        sel_cities = st.multiselect("Cities", cities, default=cities)
        sel_operators = st.multiselect("Operators", operators, default=operators)
        sel_chargers = st.multiselect("Charger Types", charger_types, default=charger_types)
        sel_dates = st.select_slider(
            "Date Range",
            options=all_dates,
            value=(all_dates[0], all_dates[-1]),
        )
        st.divider()
        st.markdown("**Tech Stack**")
        st.markdown(
            "- **ETL:** PySpark 3.5 + Arrow\n"
            "- **Storage:** Hive-Partitioned Parquet\n"
            "- **Warehouse:** DuckDB 2.0\n"
            "- **Quality:** YAML Rules + DLQ\n"
            "- **History:** SCD Type 2 Dimension"
        )

    if not sel_cities or not sel_operators or not sel_chargers:
        st.info("Select at least one city, operator, and charger type in the sidebar.")
        st.stop()

    where_clause = (
        f"city IN ({_sql_in(sel_cities)}) "
        f"AND operator IN ({_sql_in(sel_operators)}) "
        f"AND charger_type IN ({_sql_in(sel_chargers)}) "
        f"AND CAST(session_date AS VARCHAR) BETWEEN '{sel_dates[0]}' AND '{sel_dates[1]}'"
    )

    tab_overview, tab_grid, tab_reliability, tab_observability = st.tabs(
        [
            "Executive Overview",
            "Grid Load & Pricing",
            "Station Reliability & Faults",
            "Pipeline Observability & SCD2",
        ]
    )

    # ------------------------------------------------------------------
    # TAB 1: EXECUTIVE OVERVIEW
    # ------------------------------------------------------------------
    with tab_overview:
        kpi = query_duckdb(
            f"""
            SELECT
                COUNT(*) AS sessions,
                COALESCE(SUM(energy_kwh), 0) AS total_kwh,
                COALESCE(SUM(revenue_inr), 0) AS total_revenue,
                COALESCE(SUM(co2_saved_kg), 0) AS total_co2,
                COALESCE(AVG(CASE WHEN is_faulted THEN 0.0 ELSE 100.0 END), 0) AS uptime_pct,
                COALESCE(AVG(duration_minutes), 0) AS avg_duration
            FROM fact_charging_sessions
            WHERE {where_clause}
            """
        ).iloc[0]

        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Total Revenue", f"₹{kpi['total_revenue']:,.0f}")
        c2.metric("Energy Delivered", f"{kpi['total_kwh']:,.0f} kWh")
        c3.metric("Charging Sessions", f"{int(kpi['sessions']):,}")
        c4.metric("CO₂ Saved", f"{kpi['total_co2']:,.0f} kg")
        c5.metric("Network Uptime", f"{kpi['uptime_pct']:.2f}%")

        col_l, col_r = st.columns((1.4, 1))
        daily_df = query_duckdb(
            f"""
            SELECT
                CAST(session_date AS VARCHAR) AS session_date,
                ROUND(SUM(revenue_inr), 2) AS revenue_inr,
                ROUND(SUM(energy_kwh), 2) AS energy_kwh,
                COUNT(*) AS sessions
            FROM fact_charging_sessions
            WHERE {where_clause}
            GROUP BY 1
            ORDER BY 1
            """
        )
        with col_l:
            fig_trend = px.area(
                daily_df,
                x="session_date",
                y="revenue_inr",
                markers=True,
                title="Daily Charging Revenue (₹)",
                labels={"session_date": "Date", "revenue_inr": "Revenue (INR)"},
                color_discrete_sequence=["#14b8a6"],
            )
            fig_trend.update_layout(height=340, margin=dict(l=20, r=20, t=45, b=20))
            st.plotly_chart(fig_trend, use_container_width=True)

        city_df = query_duckdb(
            f"""
            SELECT
                city,
                ROUND(SUM(revenue_inr), 2) AS revenue_inr,
                ROUND(SUM(energy_kwh), 2) AS energy_kwh
            FROM fact_charging_sessions
            WHERE {where_clause}
            GROUP BY city
            ORDER BY revenue_inr DESC
            """
        )
        with col_r:
            fig_city = px.bar(
                city_df,
                x="revenue_inr",
                y="city",
                orientation="h",
                title="Revenue by City (₹)",
                labels={"revenue_inr": "Revenue (INR)", "city": ""},
                color="energy_kwh",
                color_continuous_scale="Tealgrn",
            )
            fig_city.update_layout(
                height=340,
                yaxis=dict(categoryorder="total ascending"),
                margin=dict(l=20, r=20, t=45, b=20),
            )
            st.plotly_chart(fig_city, use_container_width=True)

        col_b1, col_b2 = st.columns(2)
        pay_df = query_duckdb(
            f"""
            SELECT payment_method, COUNT(*) AS sessions, ROUND(SUM(revenue_inr), 2) AS revenue_inr
            FROM fact_charging_sessions
            WHERE {where_clause}
            GROUP BY payment_method
            ORDER BY sessions DESC
            """
        )
        with col_b1:
            fig_pay = px.pie(
                pay_df,
                names="payment_method",
                values="sessions",
                hole=0.48,
                title="Payment Method Share (Sessions)",
                color_discrete_sequence=px.colors.sequential.Teal,
            )
            fig_pay.update_layout(height=320, margin=dict(l=20, r=20, t=45, b=20))
            st.plotly_chart(fig_pay, use_container_width=True)

        op_df = query_duckdb(
            f"""
            SELECT operator, ROUND(SUM(revenue_inr), 2) AS revenue_inr, COUNT(*) AS sessions
            FROM fact_charging_sessions
            WHERE {where_clause}
            GROUP BY operator
            ORDER BY revenue_inr DESC
            """
        )
        with col_b2:
            fig_op = px.bar(
                op_df,
                x="operator",
                y="revenue_inr",
                color="operator",
                title="Revenue by Charging Operator (₹)",
                labels={"operator": "Operator", "revenue_inr": "Revenue (INR)"},
                color_discrete_sequence=["#0ea5e9", "#14b8a6", "#f59e0b"],
            )
            fig_op.update_layout(height=320, showlegend=False, margin=dict(l=20, r=20, t=45, b=20))
            st.plotly_chart(fig_op, use_container_width=True)

    # ------------------------------------------------------------------
    # TAB 2: GRID LOAD & PRICING
    # ------------------------------------------------------------------
    with tab_grid:
        heat_df = query_duckdb(
            f"""
            SELECT city, session_hour_ist, COUNT(*) AS sessions
            FROM fact_charging_sessions
            WHERE {where_clause}
            GROUP BY city, session_hour_ist
            ORDER BY city, session_hour_ist
            """
        )
        heat_pivot = heat_df.pivot(
            index="city", columns="session_hour_ist", values="sessions"
        ).fillna(0)
        fig_heat = px.imshow(
            heat_pivot,
            aspect="auto",
            color_continuous_scale="YlGnBu",
            title="Hourly Grid Demand Heatmap (IST Hour × City — Session Count)",
            labels=dict(x="Hour of Day (IST)", y="City", color="Sessions"),
        )
        fig_heat.update_layout(height=360, margin=dict(l=20, r=20, t=45, b=20))
        st.plotly_chart(fig_heat, use_container_width=True)

        g1, g2 = st.columns(2)
        peak_df = query_duckdb(
            f"""
            SELECT
                CASE WHEN is_peak_hour THEN 'Peak (08-11 & 18-22 IST)' ELSE 'Off-Peak' END AS tariff_window,
                COUNT(*) AS sessions,
                ROUND(SUM(revenue_inr), 2) AS revenue_inr,
                ROUND(AVG(applied_rate_inr), 2) AS avg_rate_inr
            FROM fact_charging_sessions
            WHERE {where_clause}
            GROUP BY tariff_window
            """
        )
        with g1:
            fig_peak = px.bar(
                peak_df,
                x="tariff_window",
                y="revenue_inr",
                color="tariff_window",
                text="avg_rate_inr",
                title="Peak vs Off-Peak Revenue & Avg Tariff (₹/kWh)",
                labels={"tariff_window": "", "revenue_inr": "Revenue (INR)"},
                color_discrete_sequence=["#0f766e", "#f97316"],
            )
            fig_peak.update_traces(texttemplate="₹%{text}/kWh", textposition="outside")
            fig_peak.update_layout(height=340, showlegend=False, margin=dict(l=20, r=20, t=45, b=20))
            st.plotly_chart(fig_peak, use_container_width=True)

        seg_df = query_duckdb(
            f"""
            SELECT
                vehicle_segment,
                ROUND(AVG(energy_kwh), 2) AS avg_kwh,
                ROUND(AVG(duration_minutes), 1) AS avg_duration_min,
                COUNT(*) AS sessions
            FROM fact_charging_sessions
            WHERE {where_clause}
            GROUP BY vehicle_segment
            ORDER BY avg_kwh DESC
            """
        )
        with g2:
            fig_seg = px.bar(
                seg_df,
                x="vehicle_segment",
                y="avg_kwh",
                color="avg_duration_min",
                title="Avg Energy Delivered per Session by Vehicle Segment",
                labels={
                    "vehicle_segment": "Vehicle Segment",
                    "avg_kwh": "Avg Energy (kWh)",
                    "avg_duration_min": "Avg Min",
                },
                color_continuous_scale="Mint",
            )
            fig_seg.update_layout(height=340, margin=dict(l=20, r=20, t=45, b=20))
            st.plotly_chart(fig_seg, use_container_width=True)

    # ------------------------------------------------------------------
    # TAB 3: STATION RELIABILITY & FAULTS
    # ------------------------------------------------------------------
    with tab_reliability:
        alerts_df = query_duckdb("SELECT * FROM vw_maintenance_alerts")
        breached = int(alerts_df["sla_breached"].sum())
        max_streak = int(alerts_df["max_consecutive_faults"].max()) if len(alerts_df) else 0
        worst_station = alerts_df.iloc[0]["station_id"] if len(alerts_df) else "N/A"

        r1, r2, r3 = st.columns(3)
        r1.metric("SLA Breached Stations (<95%)", breached)
        r2.metric("Worst Consecutive Fault Streak", f"{max_streak} sessions")
        r3.metric("Top Maintenance Priority", worst_station)

        st.subheader("Maintenance Priority Leaderboard (Consecutive Fault Streaks via PySpark lag())")
        st.dataframe(
            alerts_df.style.format(
                {
                    "fault_rate_pct": "{:.2f}%",
                    "uptime_pct": "{:.2f}%",
                    "maintenance_priority_score": "{:.1f}",
                }
            ),
            use_container_width=True,
            hide_index=True,
        )

        e1, e2 = st.columns(2)
        err_df = query_duckdb(
            f"""
            SELECT error_code, COUNT(*) AS fault_count
            FROM fact_charging_sessions
            WHERE is_faulted = TRUE AND error_code <> 'NONE' AND {where_clause}
            GROUP BY error_code
            ORDER BY fault_count DESC
            """
        )
        with e1:
            fig_err = px.bar(
                err_df,
                x="error_code",
                y="fault_count",
                color="error_code",
                title="Fault Error Code Breakdown",
                labels={"error_code": "Error Code", "fault_count": "Fault Count"},
                color_discrete_sequence=px.colors.sequential.OrRd_r,
            )
            fig_err.update_layout(height=320, showlegend=False, margin=dict(l=20, r=20, t=45, b=20))
            st.plotly_chart(fig_err, use_container_width=True)

        with e2:
            fig_scatter = px.scatter(
                alerts_df,
                x="fault_rate_pct",
                y="max_consecutive_faults",
                size="total_sessions",
                color="sla_breached",
                hover_name="station_id",
                hover_data=["station_name", "city", "last_error_code"],
                title="Station Risk Matrix: Fault Rate vs Consecutive Streak",
                labels={
                    "fault_rate_pct": "Fault Rate (%)",
                    "max_consecutive_faults": "Max Consecutive Faults",
                    "sla_breached": "SLA Breached",
                },
                color_discrete_map={True: "#ef4444", False: "#14b8a6"},
            )
            fig_scatter.update_layout(height=320, margin=dict(l=20, r=20, t=45, b=20))
            st.plotly_chart(fig_scatter, use_container_width=True)

    # ------------------------------------------------------------------
    # TAB 4: PIPELINE OBSERVABILITY & SCD TYPE 2
    # ------------------------------------------------------------------
    with tab_observability:
        audit_df = query_duckdb(
            "SELECT * FROM pipeline_audit_runs ORDER BY executed_at_utc DESC"
        )
        if len(audit_df) > 0:
            latest = audit_df.iloc[0]
            o1, o2, o3, o4, o5 = st.columns(5)
            o1.metric("Bronze Raw Rows", f"{int(latest['bronze_total']):,}")
            o2.metric("Silver Clean Rows", f"{int(latest['silver_clean']):,}")
            o3.metric("Quarantined (DLQ)", f"{int(latest['quarantine_rows']):,}")
            o4.metric("Duplicates Removed", f"{int(latest['duplicates_removed']):,}")
            o5.metric("DQ Pass Rate", f"{latest['dq_pass_rate_pct']:.2f}%")

            f_col, dq_col = st.columns(2)
            with f_col:
                fig_funnel = go.Figure(
                    go.Funnel(
                        y=[
                            "Bronze Raw Events",
                            "Passed DQ Validation",
                            "Silver Clean (Deduplicated)",
                            "Gold Fact Sessions",
                        ],
                        x=[
                            int(latest["bronze_total"]),
                            int(latest["bronze_total"]) - int(latest["quarantine_rows"]),
                            int(latest["silver_clean"]),
                            int(latest["fact_rows"]),
                        ],
                        textinfo="value+percent initial",
                        marker={"color": ["#0ea5e9", "#14b8a6", "#10b981", "#059669"]},
                    )
                )
                fig_funnel.update_layout(
                    title="Medallion Architecture Data Funnel (Latest Run)",
                    height=330,
                    margin=dict(l=20, r=20, t=45, b=20),
                )
                st.plotly_chart(fig_funnel, use_container_width=True)

            dq_df = query_duckdb(
                f"""
                SELECT rule_name, SUM(failed_count) AS failed_count
                FROM dq_rule_metrics
                WHERE run_id = '{latest['run_id']}'
                GROUP BY rule_name
                ORDER BY failed_count DESC
                """
            )
            with dq_col:
                fig_dq = px.bar(
                    dq_df,
                    x="failed_count",
                    y="rule_name",
                    orientation="h",
                    title="Quarantined Records by Failed DQ Rule",
                    labels={"failed_count": "Failed Rows", "rule_name": ""},
                    color_discrete_sequence=["#f97316"],
                )
                fig_dq.update_layout(
                    height=330,
                    yaxis=dict(categoryorder="total ascending"),
                    margin=dict(l=20, r=20, t=45, b=20),
                )
                st.plotly_chart(fig_dq, use_container_width=True)

        st.subheader("SCD Type 2 Dimension Audit Trail (Stations with Historical Changes)")
        scd_df = query_duckdb("SELECT * FROM vw_scd2_station_changes")
        if len(scd_df) > 0:
            st.dataframe(scd_df, use_container_width=True, hide_index=True)
        else:
            st.info(
                "No historical station changes detected yet (run with `--batches 2` or "
                "`--batches 3` to watch SCD Type 2 create new effective-dated versions!)."
            )

        st.subheader("Quarantine (Dead-Letter Queue) Sample Inspector")
        q_df = query_duckdb(
            """
            SELECT batch_id, station_id, session_status, energy_kwh, ambient_temp_c,
                   duration_minutes, dq_failed_rules, raw_snippet
            FROM silver_quarantine
            LIMIT 25
            """
        )
        st.dataframe(q_df, use_container_width=True, hide_index=True)

        st.subheader("Pipeline Audit Run History (Idempotency & Runtime Log)")
        st.dataframe(audit_df, use_container_width=True, hide_index=True)

        if EXPLAIN_PLAN_PATH.exists():
            with st.expander("View Spark Catalyst Formatted Query Plan (agg_city_daily_kpis)"):
                st.code(EXPLAIN_PLAN_PATH.read_text(encoding="utf-8"), language="text")


if __name__ == "__main__":
    main()
