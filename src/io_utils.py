"""Cross-platform Parquet I/O utilities for PySpark.

On Linux/macOS and Windows environments where Hadoop native winutils matches Spark,
reads and writes use Spark's native Parquet engine directly. When Windows Hadoop
FileOutputCommitter/FileUtil hits a permission or version mismatch (e.g. Hadoop 3.4.x
with Spark 3.5.x's bundled Hadoop 3.3.x), this module cleanly falls back to Apache
Arrow / PyArrow so the exact same PySpark ETL logic runs reliably everywhere.
"""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
from pathlib import Path
from typing import Iterable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)

# Cached probe result per process
_IO_MODE: str | None = None


def detect_io_mode(spark: SparkSession, probe_dir: Path | None = None) -> str:
    """Probe once whether native Spark Parquet read/write works cleanly."""
    global _IO_MODE
    if _IO_MODE is not None:
        return _IO_MODE

    if os.name != "nt":
        _IO_MODE = "spark_native"
        return _IO_MODE

    tmp_root = Path(probe_dir) if probe_dir else Path(tempfile.gettempdir())
    test_path = tmp_root / "_chargepulse_io_probe"
    try:
        if test_path.exists():
            shutil.rmtree(test_path, ignore_errors=True)
        probe_df = spark.createDataFrame([(1, "ok")], ["id", "status"])
        probe_df.write.mode("overwrite").parquet(str(test_path))
        _ = spark.read.parquet(str(test_path)).count()
        _IO_MODE = "spark_native"
    except Exception:
        _IO_MODE = "arrow_fallback"
        logger.info(
            "Windows Hadoop native Parquet commit unavailable; using Apache Arrow "
            "Parquet I/O adapter while executing all transformations in PySpark."
        )
    finally:
        if test_path.exists():
            shutil.rmtree(test_path, ignore_errors=True)
    return _IO_MODE


def get_io_mode() -> str:
    return _IO_MODE or "unknown"


def parquet_exists(path: Path) -> bool:
    """Return True if path contains at least one non-empty .parquet file."""
    if not path.exists():
        return False
    return any(p.is_file() and p.suffix == ".parquet" for p in path.rglob("*.parquet"))


def _clean_partition_dirs(root: Path, partition_cols: list[str], pdf: pd.DataFrame) -> None:
    """Overwrite only matching partition folders (dynamic partition overwrite)."""
    if not partition_cols or not root.exists():
        return
    if len(partition_cols) == 1:
        col = partition_cols[0]
        for val in pdf[col].dropna().astype(str).unique():
            part_dir = root / f"{col}={val}"
            if part_dir.exists():
                shutil.rmtree(part_dir, ignore_errors=True)
    else:
        for keys in pdf[partition_cols].dropna().drop_duplicates().itertuples(index=False):
            part_dir = root
            for col, val in zip(partition_cols, keys):
                part_dir = part_dir / f"{col}={val}"
            if part_dir.exists():
                shutil.rmtree(part_dir, ignore_errors=True)


def _normalize_pandas_for_arrow(pdf: pd.DataFrame) -> pd.DataFrame:
    """Ensure datetime/object columns convert cleanly to Parquet without mixed-type errors."""
    out = pdf.copy()
    for col in out.columns:
        if pd.api.types.is_object_dtype(out[col]):
            # Check if column contains Python date objects (convert to ISO string or keep clean)
            non_null = out[col].dropna()
            if len(non_null) > 0:
                sample = non_null.iloc[0]
                if type(sample).__name__ == "date":
                    out[col] = out[col].astype("string")
    return out


def _coerce_datetime_for_spark(pdf: pd.DataFrame) -> pd.DataFrame:
    """Convert Arrow/Pandas columns into Spark-friendly types for roundtrip reads."""
    out = pdf.copy()
    for col in out.columns:
        if isinstance(out[col].dtype, pd.CategoricalDtype):
            out[col] = out[col].astype(str)
    return out


def write_parquet(
    df: DataFrame,
    target_path: Path,
    mode: str = "overwrite",
    partition_cols: Iterable[str] | None = None,
    spark: SparkSession | None = None,
) -> int:
    """Write a PySpark DataFrame to Parquet (supports overwrite & append + partitioning)."""
    target_path = Path(target_path)
    parts = list(partition_cols) if partition_cols else []
    spark_sess = spark or df.sparkSession
    io_mode = detect_io_mode(spark_sess)

    if io_mode == "spark_native":
        writer = df.write.mode(mode)
        if parts:
            writer = writer.partitionBy(*parts)
        writer.parquet(str(target_path))
        return df.count()

    # Arrow/PyArrow fallback (preserves Hive partitioning for DuckDB & Spark)
    pdf = df.toPandas()
    row_count = len(pdf)
    if row_count == 0 and mode == "append":
        return 0

    pdf = _normalize_pandas_for_arrow(pdf)
    target_path.parent.mkdir(parents=True, exist_ok=True)

    if mode == "overwrite":
        if target_path.exists():
            shutil.rmtree(target_path, ignore_errors=True)
        target_path.mkdir(parents=True, exist_ok=True)
    elif mode == "overwrite_partitions":
        target_path.mkdir(parents=True, exist_ok=True)
        _clean_partition_dirs(target_path, parts, pdf)
    else:
        target_path.mkdir(parents=True, exist_ok=True)

    if row_count == 0:
        # Write an empty schema-preserving parquet file so downstream readers succeed
        empty_table = pa.Table.from_pandas(pdf, preserve_index=False)
        pq.write_table(empty_table, target_path / "part-00000.parquet")
        return 0

    table = pa.Table.from_pandas(pdf, preserve_index=False)
    if parts:
        pq.write_to_dataset(
            table,
            root_path=str(target_path),
            partition_cols=parts,
            existing_data_behavior="overwrite_or_ignore",
        )
    else:
        # Unique filename prevents accidental overwrite during append mode
        existing = list(target_path.glob("part-*.parquet"))
        part_name = f"part-{len(existing):05d}.parquet"
        pq.write_table(table, target_path / part_name)

    return row_count


def read_parquet(
    spark: SparkSession,
    source_path: Path,
    schema=None,
) -> DataFrame:
    """Read a Parquet dataset into a PySpark DataFrame."""
    source_path = Path(source_path)
    io_mode = detect_io_mode(spark)
    if io_mode == "spark_native":
        reader = spark.read
        if schema is not None:
            reader = reader.schema(schema)
        return reader.parquet(str(source_path))

    table = pq.read_table(str(source_path))
    pdf = _coerce_datetime_for_spark(table.to_pandas())
    if schema is not None:
        return spark.createDataFrame(pdf, schema=schema)
    return spark.createDataFrame(pdf)
