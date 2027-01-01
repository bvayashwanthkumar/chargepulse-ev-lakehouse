# ChargePulse — EV Charging Network Data Lakehouse

An end-to-end **Data Engineering** project built with **PySpark 3.5**, **Apache Parquet**, **DuckDB**, and **Streamlit** using the **Medallion Architecture (Bronze → Silver → Gold)**.

## About This Repository

This repository implements an automated, idempotent batch ETL pipeline for a simulated EV charging network operating across **6 Indian metro cities** (*Bengaluru, Mumbai, Delhi NCR, Hyderabad, Pune, and Chennai*).

Raw IoT charging session logs (JSONL) and station master snapshots (CSV) arrive in incremental batches with realistic data issues — broken JSON lines, duplicate heartbeats, negative energy readings, impossible temperature glitches (`-999°C`), invalid durations, and unknown station IDs — alongside station upgrades and tariff changes over time.

ChargePulse ingests, validates, quarantines bad records instead of silently dropping them, preserves historical pricing accuracy using **SCD Type 2**, and serves clean analytical views to a **DuckDB** warehouse and **Streamlit + Plotly** dashboard.

---

## Pipeline Flowchart

```mermaid
flowchart TD
    A["1. Raw Landing Data<br/>Incremental Batches (JSONL Events + Station CSV)<br/>Includes dirty data & tariff/power updates"] --> B["2. Bronze Layer (bronze_ingest.py)<br/>Append-only raw Parquet<br/>Adds batch_id, source file, timestamp & corrupt JSON flag"]
    B --> C["3. Silver Layer (silver_transform.py)<br/>PySpark explicit schema enforcement<br/>Window deduplication (row_number)<br/>YAML Data Quality validation (dq_rules.yaml)"]
    C -->|Valid Records| D["Silver Clean Sessions<br/>Partitioned Parquet (session_date=...)"]
    C -->|Invalid / Corrupt| Q["Quarantine / Dead-Letter Queue<br/>Saved with exact dq_failed_rules"]
    D --> E["4. Gold Layer (gold_model.py)<br/>Star Schema: dim_station (SCD Type 2), dim_date,<br/>fact_charging_sessions (point-in-time tariff join)<br/>agg_city_daily_kpis & agg_station_health (fault streaks)"]
    E --> F["5. DuckDB OLAP Warehouse (warehouse_duckdb.py)<br/>Analytical SQL views • Audit run history<br/>Idempotency watermark table (processed_batches)"]
    Q --> F
    F --> G["6. Streamlit + Plotly Dashboard (dashboard/app.py)<br/>Executive KPIs • Hourly Grid Heatmap<br/>Station SLA Alerts • DQ Funnel & SCD2 History"]
```

---

## Key Features

| Feature | How It Works |
|---|---|
| **Medallion Architecture** | Clean separation across Bronze (raw), Silver (validated/deduplicated), and Gold (analytics-ready star schema) Hive-partitioned Parquet tables |
| **Declarative Data Quality + DLQ** | Rules live in `config/dq_rules.yaml`; failing rows are routed to `silver/quarantine` with exact failure codes instead of being silently dropped |
| **Idempotent Incremental Loads** | DuckDB tracks ingested batches in `processed_batches`; re-running an already-processed batch skips safely with zero duplicates |
| **SCD Type 2 Dimension** | `dim_station` uses SHA-256 hash-diff change detection (`effective_from`, `effective_to`, `is_current`, surrogate `station_sk`) to track tariff, operator, and capacity upgrades |
| **Point-in-Time Fact Joins** | `fact_charging_sessions` joins against the station version active on `session_date` so historical revenue stays exact after price changes |
| **PySpark Window Analytics** | `row_number()` deduplication, rolling 3-session power draw, `dense_rank()` city revenue ranking, and `lag()` consecutive fault-streak detection |
| **Catalyst Query Plan Export** | Persists Spark's `explain("formatted")` plan to `data/warehouse/spark_explain_plan.txt` |
| **Cross-Platform Parquet I/O** | Uses native Spark Parquet I/O and automatically falls back to Apache Arrow / PyArrow on Windows when Hadoop `winutils` hits permission/version mismatches |
| **Automated Unit Tests** | `unittest` suite covering DQ quarantine routing, deduplication, and SCD Type 2 transitions |

---

## Project Structure

```text
chargepulse-ev-lakehouse/
├── config/
│   ├── pipeline_config.yaml      # Paths, Spark config, peak-hour & CO2 settings
│   └── dq_rules.yaml             # Declarative Data Quality rules
├── src/
│   ├── data_generator.py         # Incremental EV batch generator + anomalies & SCD2 changes
│   ├── spark_session.py          # PySpark 3.5 session factory (Windows-safe)
│   ├── io_utils.py               # Hive-partitioned Parquet I/O (Spark native + Arrow fallback)
│   ├── bronze_ingest.py          # Raw JSONL/CSV -> Bronze Parquet + lineage metadata
│   ├── silver_transform.py       # Schema enforcement, dedup, DQ rules & Quarantine (DLQ)
│   ├── gold_model.py             # Star Schema, SCD Type 2, window KPIs & explain plan
│   ├── warehouse_duckdb.py       # DuckDB OLAP views, audit log & watermark tables
│   └── pipeline.py               # End-to-end orchestrator
├── sql/
│   └── analytics_queries.sql     # 7 analytical SQL queries (CTEs, windows, SLA, SCD2)
├── dashboard/
│   └── app.py                    # 4-tab Streamlit + Plotly dashboard
├── tests/
│   └── test_pipeline.py          # Automated unit tests
├── run_pipeline.py               # CLI entry point
├── requirements.txt
└── LICENSE
```

---

## Tech Stack

- **Processing:** Apache PySpark 3.5, Python 3.11
- **Storage:** Hive-Partitioned Apache Parquet (PyArrow)
- **Data Warehouse & SQL:** DuckDB 2.0
- **Configuration:** YAML
- **Dashboard:** Streamlit & Plotly
- **Testing:** Python `unittest`

---

## Verified Pipeline Results (3 Incremental Batches)

| Batch Run | Bronze Raw | Silver Clean | Quarantined (DLQ) | Duplicates Removed | DQ Pass Rate | `dim_station` (SCD2) |
|---|---:|---:|---:|---:|---:|---|
| Batch 1 (`batch_2026_12_01`) | 2,125 | 1,926 | 122 | 77 | 94.26% | 18 rows (0 updates) |
| Batch 2 (`batch_2026_12_04`) | 3,754 | 3,409 | 209 | 136 | 94.43% | 22 rows (4 updates) |
| Batch 3 (`batch_2026_12_06`) | 5,509 | 5,001 | 309 | 199 | 94.39% | 25 rows (6 updates + 1 new) |
| Re-run Batch 3 | — | — | — | — | — | **Idempotent Skip (0 duplicates)** |

*(Exact reconciliation: `5,001 + 309 + 199 = 5,509` — zero silently lost rows. Full local run time: ~27 seconds.)*

---

## How to Run

### 1. Install dependencies
```bash
git clone https://github.com/bvayashwanthkumar/chargepulse-ev-lakehouse.git
cd chargepulse-ev-lakehouse
pip install -r requirements.txt
```

### 2. Run the full pipeline
```bash
python run_pipeline.py
```

### 3. Demo incremental loading & SCD Type 2 step-by-step
```bash
python run_pipeline.py --reset --batches 1   # Day 1–3 only (no SCD2 changes yet)
python run_pipeline.py --batches 2           # Day 4–5 (4 stations get SCD2 v2 rows)
python run_pipeline.py --batches 3           # Day 6–7 (2 more updates + 1 new station)
python run_pipeline.py --batches 3           # Re-run -> Idempotent Skip
```

### 4. Run unit tests
```bash
python -m unittest discover -s tests -v
```

### 5. Launch the dashboard
```bash
streamlit run dashboard/app.py
```

---

## License

This project is licensed under the [MIT License](LICENSE).
