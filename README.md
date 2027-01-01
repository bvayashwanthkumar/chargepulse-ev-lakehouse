# ⚡ ChargePulse — EV Charging Network Data Lakehouse

An end-to-end **Medallion Architecture (Bronze → Silver → Gold)** data engineering project built with **PySpark 3.5**, **Apache Parquet**, **DuckDB**, and **Streamlit/Plotly** — designed to showcase real-world data engineering patterns in a clean, runnable, interview-ready codebase.

---

## Architecture

```mermaid
flowchart LR
    A["Simulated IoT Telemetry<br/>(JSONL + Station CSV Batches)"] --> B["Bronze Layer<br/>(Raw Parquet + Lineage<br/>batch_id, _is_corrupt_json)"]
    B --> C["Silver Layer (PySpark)<br/>Schema Enforcement • Dedup<br/>YAML Data Quality Rules"]
    C -->|Passed| D["Silver Clean Sessions<br/>(Partitioned by session_date)"]
    C -->|Failed| Q["Quarantine / DLQ<br/>(Exact Failed Rule Codes)"]
    D --> E["Gold Star Schema (PySpark)<br/>dim_station (SCD Type 2)<br/>dim_date • fact_charging_sessions<br/>agg_city_daily_kpis • agg_station_health"]
    E --> F["DuckDB OLAP Warehouse<br/>Analytical Views + Audit Log<br/>& Idempotency Watermarks"]
    Q --> F
    F --> G["Streamlit + Plotly Dashboard<br/>KPIs • Grid Heatmap • SLA Alerts<br/>DQ Funnel • SCD2 History"]
```

---

## Why This Project Stands Out

Instead of another cliché CSV-to-chart notebook, **ChargePulse** solves a realistic IoT + FinOps problem across 6 Indian metro cities (Bengaluru, Mumbai, Delhi NCR, Hyderabad, Pune, Chennai) and implements core production DE patterns:

| Pattern | Implementation |
|---|---|
| **Medallion Architecture** | Separate Bronze (raw append-only), Silver (cleansed/typed), and Gold (star schema) Parquet layers |
| **Idempotency & Watermarking** | `processed_batches` table in DuckDB skips already-ingested batches on re-run (zero duplicates) |
| **Declarative Data Quality + DLQ** | Rules in `config/dq_rules.yaml` route corrupt JSON, negative kWh, `-999°C` sensor glitches, invalid durations, SoC inversions & ghost stations to `silver/quarantine` with exact failure codes |
| **SCD Type 2 Dimension** | `dim_station` uses SHA-256 hash-diff change detection (`effective_from`, `effective_to`, `is_current`, surrogate `station_sk`) to track tariff, power-capacity & operator upgrades over time |
| **Point-in-Time Fact Join** | `fact_charging_sessions` joins against the station version active on `session_date` so historical revenue stays accurate after tariff changes |
| **PySpark Window Functions** | `row_number()` deduplication, rolling 3-session power draw, `dense_rank()` city revenue rankings, and `lag()` gaps-and-islands consecutive fault streak detection |
| **Catalyst Query Plan Export** | Persists Spark's `explain("formatted")` output to `data/warehouse/spark_explain_plan.txt` |
| **Cross-Platform Parquet I/O** | Uses native Spark Parquet I/O and automatically falls back to Apache Arrow / PyArrow on Windows Hadoop ACL/version mismatches |
| **Pipeline Observability** | Streamlit dashboard exposes both business KPIs AND a Bronze → Silver → DLQ funnel, audit run history, and live SCD2 change trail |

---

## Project Structure

```
chargepulse-ev-lakehouse/
├── config/
│   ├── pipeline_config.yaml      # Paths, Spark settings, peak-hour & CO2 config
│   └── dq_rules.yaml             # Declarative Data Quality rules
├── src/
│   ├── data_generator.py         # Incremental EV batch generator + dirty data & SCD2 changes
│   ├── spark_session.py          # PySpark 3.5 session factory (Windows-safe)
│   ├── io_utils.py               # Hive-partitioned Parquet I/O (native Spark + Arrow fallback)
│   ├── bronze_ingest.py          # Raw JSONL/CSV -> Bronze Parquet + lineage metadata
│   ├── silver_transform.py       # Schema enforcement, dedup, DQ evaluation & Quarantine (DLQ)
│   ├── gold_model.py             # Star Schema, SCD2 dim_station, window KPIs, Catalyst plan
│   ├── warehouse_duckdb.py       # DuckDB OLAP views, audit log & watermark tables
│   └── pipeline.py               # End-to-end orchestrator
├── sql/
│   └── analytics_queries.sql     # 7 showcase SQL queries (CTEs, windows, SLA, SCD2)
├── dashboard/
│   └── app.py                    # 4-tab Streamlit + Plotly dashboard
├── tests/
│   └── test_pipeline.py          # Unit tests (DQ rules, dedup, SCD Type 2)
├── run_pipeline.py               # Simple CLI entry point
└── requirements.txt
```

---

## Quickstart

### 1. Run the End-to-End Pipeline
```powershell
python run_pipeline.py
```

### 2. Demo Incremental Processing + SCD Type 2 Step-by-Step
```powershell
python run_pipeline.py --reset --batches 1   # Ingest Day 1–3 only (no SCD2 changes yet)
python run_pipeline.py --batches 2           # Ingest Day 4–5 -> 4 stations get SCD2 v2 rows!
python run_pipeline.py --batches 3           # Ingest Day 6–7 -> 2 updates + 1 new station + fault streak!
python run_pipeline.py --batches 3           # Re-run -> Idempotent Skip (0 duplicate rows!)
```

### 3. Run Automated Unit Tests
```powershell
python -m unittest discover -s tests -v
```

### 4. Launch the Analytics & Observability Dashboard
```powershell
streamlit run dashboard/app.py
```

---

## Verified Sample Run Results

Running all 3 incremental batches (`--batches 1` → `--batches 2` → `--batches 3`):

| Batch Run | Bronze Raw | Silver Clean | Quarantined (DLQ) | Duplicates Removed | `dim_station` (SCD2) |
|---|---:|---:|---:|---:|---|
| Batch 1 (`batch_2026_12_01`) | 2,125 | 1,926 | 122 | 77 | 18 rows (0 updates) |
| Batch 2 (`batch_2026_12_04`) | 3,754 | 3,409 | 209 | 136 | 22 rows (4 updates) |
| Batch 3 (`batch_2026_12_06`) | 5,509 | 5,001 | 309 | 199 | 25 rows (6 updates + 1 new) |
| Re-run Batch 3 | — | — | — | — | **Idempotent Skip (0 duplicates)** |

*(Row reconciliation: `5,001 + 309 + 199 = 5,509` — zero silently dropped records.)*

A beginner-friendly walkthrough guide PDF is also included: [`ChargePulse_Project_Guide.pdf`](ChargePulse_Project_Guide.pdf).

---

## Sample Resume Bullet Points

You can copy and adapt these directly for your resume:

> **ChargePulse — EV Charging Network Data Lakehouse** | *PySpark, DuckDB, Parquet, Python, SQL, Streamlit*
> - Architected an idempotent **Medallion Data Lakehouse (Bronze → Silver → Gold)** in **PySpark 3.5** ingesting multi-batch EV telemetry JSONL and station master CSVs into **Hive-partitioned Parquet**.
> - Implemented a declarative **YAML-driven Data Quality & Dead-Letter Queue (Quarantine)** layer that isolates corrupt JSON, duplicate heartbeats, sensor glitches, and referential-integrity failures with rule-level audit codes instead of dropping data.
> - Engineered an **SCD Type 2** station dimension using SHA-256 hash-diff change detection and **point-in-time fact joins**, preserving accurate historical revenue across tariff and charger-capacity upgrades.
> - Built PySpark window analytics (**consecutive fault streak detection** via `lag()`, rolling 3-session power draw, `dense_rank()` city KPIs) served through **DuckDB** analytical views and a 4-tab **Streamlit/Plotly** observability dashboard.

---

## Interview Talking Points (Be Ready for These!)

1. **Why Medallion Architecture?** Isolates immutable raw data (Bronze) for replayability, applies cleaning/DQ once (Silver), and serves business-friendly star-schema models (Gold) cheaply.
2. **How did you guarantee idempotency?** DuckDB maintains a `processed_batches` watermark table. Re-running the pipeline checks this before ingesting, and dynamic partition overwrites guarantee no duplicated partitions.
3. **Why SCD Type 2 instead of overwriting `dim_station`?** If Bengaluru's `STN-BLR-01` jumps from ₹14.5/kWh to ₹18.5/kWh on Dec 4, overwriting would silently inflate Dec 1–3 revenue. Point-in-time joining against `[effective_from, effective_to]` keeps historical financials exact.
4. **Why Quarantine (DLQ) instead of `dropna()`?** Silently dropping bad rows hides broken firmware/sensors from Ops teams. Quarantining with `dq_failed_rules` lets engineers inspect root causes and replay fixed records.
5. **Why DuckDB on top of Parquet?** Zero-server OLAP engine that queries Hive-partitioned Parquet directly with predicate pushdown & columnar projection — ideal for local lakehouse serving without heavy cluster cost.
