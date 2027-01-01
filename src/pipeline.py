"""End-to-end orchestrator for the ChargePulse EV Charging Lakehouse pipeline."""

from __future__ import annotations

import logging
import shutil
import time
import uuid
from pathlib import Path
from typing import Any

import yaml

from src.bronze_ingest import ingest_batch_to_bronze
from src.data_generator import BATCH_SPECS, generate_batch
from src.gold_model import run_gold_modeling
from src.io_utils import detect_io_mode
from src.silver_transform import run_silver_transform
from src.spark_session import build_spark_session
from src.warehouse_duckdb import (
    get_processed_batches,
    init_warehouse,
    mark_batch_processed,
    record_audit_run,
    register_lakehouse_views,
)

logger = logging.getLogger(__name__)


def load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def run_pipeline(
    project_root: Path,
    reset: bool = False,
    max_batches: int | None = None,
) -> dict[str, Any]:
    """Execute the full idempotent Bronze -> Silver -> Gold -> DuckDB pipeline.

    Args:
        project_root: Path to chargepulse-ev-lakehouse directory.
        reset: If True, wipe generated lakehouse & warehouse state before running.
        max_batches: Optionally limit how many batches (1..3) are generated/available
            so users can demo incremental ingestion + SCD Type 2 step-by-step!
    """
    t0 = time.perf_counter()
    cfg = load_yaml(project_root / "config" / "pipeline_config.yaml")
    dq_cfg = load_yaml(project_root / "config" / "dq_rules.yaml")

    landing_dir = project_root / cfg["paths"]["landing_dir"]
    bronze_dir = project_root / cfg["paths"]["bronze_dir"]
    silver_dir = project_root / cfg["paths"]["silver_dir"]
    gold_dir = project_root / cfg["paths"]["gold_dir"]
    db_path = project_root / cfg["paths"]["warehouse_db"]
    explain_plan_file = project_root / cfg["paths"]["explain_plan_file"]

    if reset:
        for folder in (landing_dir, bronze_dir, silver_dir, gold_dir):
            if folder.exists():
                shutil.rmtree(folder, ignore_errors=True)
        if db_path.exists():
            db_path.unlink()
        if explain_plan_file.exists():
            explain_plan_file.unlink()

    init_warehouse(db_path)

    # Ensure landing batches exist up to requested count
    batch_limit = max_batches if max_batches is not None else len(BATCH_SPECS)
    batch_limit = max(1, min(batch_limit, len(BATCH_SPECS)))
    generated_info: list[dict[str, Any]] = []
    for idx in range(batch_limit):
        b_dir = landing_dir / BATCH_SPECS[idx]["batch_id"]
        if not (b_dir / "charging_sessions.jsonl").exists():
            generated_info.append(generate_batch(landing_dir, idx))

    # Idempotency check: process only landing batches not yet recorded in DuckDB
    processed = get_processed_batches(db_path)
    available_dirs = sorted(
        [p for p in landing_dir.iterdir() if p.is_dir() and (p / "charging_sessions.jsonl").exists()]
    )
    pending_dirs = [p for p in available_dirs if p.name not in processed]

    if not pending_dirs:
        elapsed = time.perf_counter() - t0
        return {
            "status": "SKIPPED_IDEMPOTENT",
            "message": "All landing batches are already processed. Zero duplicate rows written.",
            "pending_batches": [],
            "already_processed": sorted(processed),
            "duration_seconds": round(elapsed, 2),
        }

    run_id = f"run_{uuid.uuid4().hex[:8]}"
    spark = build_spark_session(cfg["spark"])
    try:
        io_mode = detect_io_mode(spark, probe_dir=project_root / "data")

        # 1. Bronze: ingest each pending batch
        bronze_summaries: list[dict[str, Any]] = []
        for b_dir in pending_dirs:
            summary = ingest_batch_to_bronze(spark, b_dir, bronze_dir)
            bronze_summaries.append(summary)

        # 2. Silver: schema enforcement, dedup, declarative DQ & Quarantine (DLQ)
        silver_stats = run_silver_transform(spark, bronze_dir, silver_dir, dq_cfg)

        # 3. Gold: Star Schema, SCD Type 2, Window KPIs & Catalyst Explain Plan
        gold_stats = run_gold_modeling(
            spark,
            silver_dir,
            gold_dir,
            cfg["business"],
            explain_plan_file=explain_plan_file,
        )
    finally:
        spark.stop()

    # 4. DuckDB serving layer + idempotency watermarks + audit run log
    for b_sum in bronze_summaries:
        mark_batch_processed(db_path, b_sum["batch_id"], b_sum["bronze_events_count"])

    view_counts = register_lakehouse_views(db_path, silver_dir, gold_dir)
    elapsed = time.perf_counter() - t0

    processed_names = [b["batch_id"] for b in bronze_summaries]
    record_audit_run(
        db_path=db_path,
        run_id=run_id,
        batches_processed=processed_names,
        io_mode=io_mode,
        silver_stats=silver_stats,
        gold_stats=gold_stats,
        duration_seconds=elapsed,
        status="SUCCESS",
    )

    return {
        "status": "SUCCESS",
        "run_id": run_id,
        "io_mode": io_mode,
        "batches_processed": processed_names,
        "generated_batches": [g["batch_id"] for g in generated_info],
        "bronze": bronze_summaries,
        "silver": silver_stats,
        "gold": gold_stats,
        "warehouse_counts": view_counts,
        "explain_plan_file": str(explain_plan_file),
        "duration_seconds": round(elapsed, 2),
    }
