"""CLI entry point for running the ChargePulse EV Charging Lakehouse pipeline.

Examples:
    python run_pipeline.py                 # Generate missing batches (all 3) & run ETL
    python run_pipeline.py --batches 1     # Demo incremental run: ingest only Batch 1
    python run_pipeline.py --batches 2     # Now ingest Batch 2 & watch SCD Type 2 fire!
    python run_pipeline.py --reset         # Wipe lakehouse & rebuild everything from scratch
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from rich.console import Console
from rich.table import Table

from src.pipeline import run_pipeline

console = Console()


def main() -> None:
    parser = argparse.ArgumentParser(description="ChargePulse EV Charging Lakehouse Pipeline")
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Delete generated landing, lakehouse, and DuckDB warehouse files before running.",
    )
    parser.add_argument(
        "--batches",
        type=int,
        default=None,
        choices=[1, 2, 3],
        help="Limit number of landing batches generated (1..3) to demo incremental SCD2 runs.",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    project_root = Path(__file__).resolve().parent

    console.print("\n[bold cyan]ChargePulse EV Charging Lakehouse[/bold cyan] — starting Medallion ETL...\n")
    result = run_pipeline(project_root=project_root, reset=args.reset, max_batches=args.batches)

    if result["status"] == "SKIPPED_IDEMPOTENT":
        console.print(f"[bold yellow]Idempotent Skip:[/bold yellow] {result['message']}")
        console.print(f"Already processed batches: [cyan]{', '.join(result['already_processed'])}[/cyan]")
        return

    table = Table(title=f"Pipeline Run Summary — {result['run_id']}", show_header=True)
    table.add_column("Metric", style="bold")
    table.add_column("Value", style="green")

    silver = result["silver"]
    gold = result["gold"]
    table.add_row("I/O Engine Mode", result["io_mode"])
    table.add_row("Batches Processed", ", ".join(result["batches_processed"]))
    table.add_row("Bronze Raw Events", f"{silver['bronze_total']:,}")
    table.add_row("Silver Clean Sessions", f"{silver['silver_clean_count']:,}")
    table.add_row("Quarantined (DLQ)", f"{silver['quarantine_count']:,}")
    table.add_row("Duplicates Removed", f"{silver['duplicates_removed']:,}")
    table.add_row("DQ Pass Rate", f"{silver['dq_pass_rate_pct']:.2f}%")
    table.add_row("Gold dim_station Rows (SCD2)", f"{gold['dim_station_rows']:,} ({gold['scd2_version_changes']} historical updates)")
    table.add_row("Gold fact_charging_sessions", f"{gold['fact_sessions_rows']:,}")
    table.add_row("Total Duration", f"{result['duration_seconds']:.2f}s")
    table.add_row("Spark Explain Plan", result["explain_plan_file"])
    console.print(table)

    console.print("\n[bold]Launch the dashboard:[/bold] streamlit run dashboard/app.py\n")


if __name__ == "__main__":
    main()
