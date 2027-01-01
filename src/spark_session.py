"""PySpark session factory with clean cross-platform Windows configuration."""

from __future__ import annotations

import os
import sys
from typing import Any

from pyspark.sql import SparkSession


def build_spark_session(spark_cfg: dict[str, Any] | None = None) -> SparkSession:
    """Create and configure a local SparkSession tuned for fast ETL & Arrow I/O."""
    cfg = spark_cfg or {}

    # Ensure driver and workers always use the exact same Python interpreter
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # Prefer pip-bundled PySpark jars on Windows to prevent SPARK_HOME classpath clashes
    if os.name == "nt":
        os.environ.pop("SPARK_HOME", None)

    builder = (
        SparkSession.builder
        .appName(cfg.get("app_name", "ChargePulse-EV-Lakehouse"))
        .master(cfg.get("master", "local[2]"))
        .config("spark.sql.session.timeZone", cfg.get("timezone", "UTC"))
        .config("spark.sql.shuffle.partitions", str(cfg.get("shuffle_partitions", 4)))
        .config("spark.driver.memory", cfg.get("driver_memory", "2g"))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
