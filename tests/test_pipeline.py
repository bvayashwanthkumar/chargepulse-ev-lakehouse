"""Automated unit & integration tests for ChargePulse EV Charging Lakehouse.

Run with:
    python -m unittest discover -s tests -v
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import yaml
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from src.gold_model import build_dim_station_scd2
from src.silver_transform import deduplicate_sessions, evaluate_dq_rules
from src.spark_session import build_spark_session


class TestChargePulseTransforms(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = build_spark_session({"app_name": "ChargePulse-Tests", "shuffle_partitions": 2})
        with (PROJECT_ROOT / "config" / "dq_rules.yaml").open("r", encoding="utf-8") as fh:
            cls.dq_cfg = yaml.safe_load(fh)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_dq_rules_quarantine_bad_records(self) -> None:
        schema = StructType([
            StructField("event_id", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("station_id", StringType(), True),
            StructField("connector_id", IntegerType(), True),
            StructField("vehicle_segment", StringType(), True),
            StructField("session_start_ts", StringType(), True),
            StructField("session_end_ts", StringType(), True),
            StructField("energy_kwh", DoubleType(), True),
            StructField("peak_power_kw", DoubleType(), True),
            StructField("battery_start_pct", DoubleType(), True),
            StructField("battery_end_pct", DoubleType(), True),
            StructField("ambient_temp_c", DoubleType(), True),
            StructField("payment_method", StringType(), True),
            StructField("session_status", StringType(), True),
            StructField("error_code", StringType(), True),
            StructField("firmware_version", StringType(), True),
            StructField("raw_payload", StringType(), True),
            StructField("_is_corrupt_json", IntegerType(), False),
            StructField("batch_id", StringType(), False),
            StructField("_source_file", StringType(), False),
            StructField("_ingested_at_utc", StringType(), False),
        ])

        rows = [
            # Valid completed session
            ("E1", "S1", "STN-BLR-01", 1, "SUV", "2026-12-01T10:00:00Z", "2026-12-01T10:40:00Z",
             24.5, 45.0, 20.0, 65.0, 26.0, "UPI", "COMPLETED", None, "fw-2.4.1",
             "{}", 0, "b1", "f.jsonl", "2026-12-01T11:00:00Z"),
            # Negative energy + impossible temp
            ("E2", "S2", "STN-BLR-01", 1, "SUV", "2026-12-01T10:00:00Z", "2026-12-01T10:40:00Z",
             -5.0, 45.0, 20.0, 65.0, -999.0, "UPI", "COMPLETED", None, "fw-2.4.1",
             "{}", 0, "b1", "f.jsonl", "2026-12-01T11:00:00Z"),
            # Unknown station referential integrity violation
            ("E3", "S3", "STN-GHOST-99", 1, "Sedan", "2026-12-01T10:00:00Z", "2026-12-01T10:30:00Z",
             15.0, 35.0, 30.0, 70.0, 28.0, "UPI", "COMPLETED", None, "fw-2.4.1",
             "{}", 0, "b1", "f.jsonl", "2026-12-01T11:00:00Z"),
            # Corrupt JSON line
            (None, None, None, None, None, None, None,
             None, None, None, None, None, None, None, None, None,
             "{broken", 1, "b1", "f.jsonl", "2026-12-01T11:00:00Z"),
        ]
        parsed_df = self.spark.createDataFrame(rows, schema=schema)
        valid_stations = self.spark.createDataFrame([("STN-BLR-01",)], ["station_id"])

        clean_df, quarantined_df = evaluate_dq_rules(parsed_df, valid_stations, self.dq_cfg)
        self.assertEqual(clean_df.count(), 1)
        self.assertEqual(clean_df.first()["session_id"], "S1")

        q_map = {
            (r["session_id"] if r["session_id"] is not None else "CORRUPT"): r["dq_failed_rules"]
            for r in quarantined_df.collect()
        }
        self.assertEqual(len(q_map), 3)
        self.assertIn("VALID_ENERGY_RANGE", q_map["S2"])
        self.assertIn("VALID_TEMPERATURE", q_map["S2"])
        self.assertIn("VALID_STATION_REF", q_map["S3"])
        self.assertEqual(q_map["CORRUPT"], "CORRUPT_JSON")

    def test_deduplicate_sessions_keeps_single_latest_row(self) -> None:
        df = self.spark.createDataFrame(
            [
                ("S1", "E1-A", "2026-12-01T10:00:00Z"),
                ("S1", "E1-B", "2026-12-01T10:05:00Z"),
                ("S2", "E2-A", "2026-12-01T10:00:00Z"),
            ],
            ["session_id", "event_id", "_ingested_at_utc"],
        )
        dedup_df, removed = deduplicate_sessions(df)
        self.assertEqual(removed, 1)
        self.assertEqual(dedup_df.count(), 2)
        s1_event = dedup_df.filter(F.col("session_id") == "S1").first()["event_id"]
        self.assertEqual(s1_event, "E1-B")

    def test_scd2_tracks_only_actual_attribute_changes(self) -> None:
        df = self.spark.createDataFrame(
            [
                ("STN-1", "Hub", "Bengaluru", "East", "ChargePulse", "DC_FAST_60KW", 60, 4, "Standard", 14.0, "ACTIVE", "2026-12-01"),
                # Identical attributes -> should NOT create a new version!
                ("STN-1", "Hub", "Bengaluru", "East", "ChargePulse", "DC_FAST_60KW", 60, 4, "Standard", 14.0, "ACTIVE", "2026-12-02"),
                # Upgraded charger & tariff -> MUST create version 2 and close version 1!
                ("STN-1", "Hub", "Bengaluru", "East", "ChargePulse", "DC_ULTRA_150KW", 150, 4, "Premium", 18.5, "ACTIVE", "2026-12-04"),
            ],
            [
                "station_id", "station_name", "city", "zone", "operator",
                "charger_type", "max_power_kw", "connectors", "tariff_tier",
                "rate_per_kwh_inr", "status", "effective_date",
            ],
        )
        dim = build_dim_station_scd2(df).orderBy("version_num").collect()
        self.assertEqual(len(dim), 2)
        self.assertEqual(dim[0]["effective_from"], "2026-12-01")
        self.assertEqual(dim[0]["effective_to"], "2026-12-03")
        self.assertFalse(dim[0]["is_current"])
        self.assertEqual(dim[1]["effective_from"], "2026-12-04")
        self.assertEqual(dim[1]["effective_to"], "9999-12-31")
        self.assertTrue(dim[1]["is_current"])
        self.assertEqual(dim[1]["charger_type"], "DC_ULTRA_150KW")


if __name__ == "__main__":
    unittest.main()
