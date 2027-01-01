"""Realistic EV charging telemetry and station master batch generator.

Generates incremental landing batches (JSONL telemetry + CSV station snapshots)
with:
  - Realistic diurnal demand (morning & evening commute peaks in IST)
  - Deliberate data-quality anomalies (corrupt JSON, duplicates, sensor glitches,
    negative energy, invalid durations, orphan station IDs, SoC inversions)
  - Realistic SCD Type 2 station master changes across batches (tariff upgrades,
    charger capacity upgrades, operator transitions, and a new station)
"""

from __future__ import annotations

import csv
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

# Base station catalog (18 stations across 6 Indian metro cities)
BASE_STATIONS: list[dict[str, Any]] = [
    # Bengaluru
    {"station_id": "STN-BLR-01", "station_name": "Indiranagar Hub", "city": "Bengaluru", "zone": "East", "operator": "ChargePulse", "charger_type": "DC_FAST_60KW", "max_power_kw": 60, "connectors": 4, "tariff_tier": "Standard", "rate_per_kwh_inr": 14.5, "status": "ACTIVE"},
    {"station_id": "STN-BLR-02", "station_name": "Electronic City Phase 1", "city": "Bengaluru", "zone": "South", "operator": "VoltGrid", "charger_type": "DC_ULTRA_150KW", "max_power_kw": 150, "connectors": 4, "tariff_tier": "Premium", "rate_per_kwh_inr": 18.0, "status": "ACTIVE"},
    {"station_id": "STN-BLR-03", "station_name": "Whitefield Tech Park", "city": "Bengaluru", "zone": "East", "operator": "ChargePulse", "charger_type": "AC_SLOW_22KW", "max_power_kw": 22, "connectors": 4, "tariff_tier": "Eco", "rate_per_kwh_inr": 11.0, "status": "ACTIVE"},
    # Mumbai
    {"station_id": "STN-MUM-01", "station_name": "Bandra Kurla Complex", "city": "Mumbai", "zone": "Central", "operator": "ChargePulse", "charger_type": "DC_ULTRA_150KW", "max_power_kw": 150, "connectors": 4, "tariff_tier": "Premium", "rate_per_kwh_inr": 19.5, "status": "ACTIVE"},
    {"station_id": "STN-MUM-02", "station_name": "Andheri West Plaza", "city": "Mumbai", "zone": "West", "operator": "EcoCharge", "charger_type": "DC_FAST_60KW", "max_power_kw": 60, "connectors": 3, "tariff_tier": "Standard", "rate_per_kwh_inr": 15.0, "status": "ACTIVE"},
    {"station_id": "STN-MUM-03", "station_name": "Powai Lakeside Mall", "city": "Mumbai", "zone": "East", "operator": "VoltGrid", "charger_type": "AC_SLOW_22KW", "max_power_kw": 22, "connectors": 4, "tariff_tier": "Eco", "rate_per_kwh_inr": 11.5, "status": "ACTIVE"},
    # Delhi NCR
    {"station_id": "STN-DEL-01", "station_name": "CyberHub Gurugram", "city": "Delhi NCR", "zone": "South", "operator": "EcoCharge", "charger_type": "DC_ULTRA_150KW", "max_power_kw": 150, "connectors": 4, "tariff_tier": "Premium", "rate_per_kwh_inr": 17.5, "status": "ACTIVE"},
    {"station_id": "STN-DEL-02", "station_name": "Noida Sector 18", "city": "Delhi NCR", "zone": "East", "operator": "ChargePulse", "charger_type": "DC_FAST_60KW", "max_power_kw": 60, "connectors": 4, "tariff_tier": "Standard", "rate_per_kwh_inr": 13.5, "status": "ACTIVE"},
    {"station_id": "STN-DEL-03", "station_name": "Connaught Place Deck", "city": "Delhi NCR", "zone": "Central", "operator": "VoltGrid", "charger_type": "DC_FAST_60KW", "max_power_kw": 60, "connectors": 3, "tariff_tier": "Standard", "rate_per_kwh_inr": 14.0, "status": "ACTIVE"},
    # Hyderabad
    {"station_id": "STN-HYD-01", "station_name": "HITEC City Gateway", "city": "Hyderabad", "zone": "West", "operator": "ChargePulse", "charger_type": "DC_ULTRA_150KW", "max_power_kw": 150, "connectors": 4, "tariff_tier": "Premium", "rate_per_kwh_inr": 16.5, "status": "ACTIVE"},
    {"station_id": "STN-HYD-02", "station_name": "Gachibowli Sports Arena", "city": "Hyderabad", "zone": "West", "operator": "EcoCharge", "charger_type": "DC_FAST_60KW", "max_power_kw": 60, "connectors": 4, "tariff_tier": "Standard", "rate_per_kwh_inr": 13.0, "status": "ACTIVE"},
    {"station_id": "STN-HYD-03", "station_name": "Banjara Hills Central", "city": "Hyderabad", "zone": "Central", "operator": "ChargePulse", "charger_type": "AC_SLOW_22KW", "max_power_kw": 22, "connectors": 3, "tariff_tier": "Eco", "rate_per_kwh_inr": 10.5, "status": "ACTIVE"},
    # Pune
    {"station_id": "STN-PUN-01", "station_name": "Hinjewadi IT Park", "city": "Pune", "zone": "West", "operator": "VoltGrid", "charger_type": "DC_FAST_60KW", "max_power_kw": 60, "connectors": 4, "tariff_tier": "Standard", "rate_per_kwh_inr": 13.5, "status": "ACTIVE"},
    {"station_id": "STN-PUN-02", "station_name": "Koregaon Park Annex", "city": "Pune", "zone": "Central", "operator": "EcoCharge", "charger_type": "DC_FAST_60KW", "max_power_kw": 60, "connectors": 3, "tariff_tier": "Standard", "rate_per_kwh_inr": 14.0, "status": "ACTIVE"},
    {"station_id": "STN-PUN-03", "station_name": "Viman Nagar Depot", "city": "Pune", "zone": "East", "operator": "ChargePulse", "charger_type": "DC_ULTRA_150KW", "max_power_kw": 150, "connectors": 4, "tariff_tier": "Premium", "rate_per_kwh_inr": 17.0, "status": "ACTIVE"},
    # Chennai
    {"station_id": "STN-CHE-01", "station_name": "OMR Sholinganallur", "city": "Chennai", "zone": "South", "operator": "ChargePulse", "charger_type": "DC_FAST_60KW", "max_power_kw": 60, "connectors": 4, "tariff_tier": "Standard", "rate_per_kwh_inr": 13.8, "status": "ACTIVE"},
    {"station_id": "STN-CHE-02", "station_name": "Guindy Transit Hub", "city": "Chennai", "zone": "Central", "operator": "VoltGrid", "charger_type": "DC_ULTRA_150KW", "max_power_kw": 150, "connectors": 4, "tariff_tier": "Premium", "rate_per_kwh_inr": 17.2, "status": "ACTIVE"},
    {"station_id": "STN-CHE-03", "station_name": "Adyar Coastal Plaza", "city": "Chennai", "zone": "South", "operator": "EcoCharge", "charger_type": "AC_SLOW_22KW", "max_power_kw": 22, "connectors": 3, "tariff_tier": "Eco", "rate_per_kwh_inr": 10.8, "status": "ACTIVE"},
]

BATCH_SPECS: list[dict[str, Any]] = [
    {
        "batch_id": "batch_2026_12_01",
        "start_date": "2026-12-01",
        "days": 3,
        "sessions_per_day": 680,
        "seed": 101,
        "station_updates": {},
        "new_stations": [],
        "hot_fault_station": None,
    },
    {
        "batch_id": "batch_2026_12_04",
        "start_date": "2026-12-04",
        "days": 2,
        "sessions_per_day": 780,
        "seed": 202,
        "station_updates": {
            "STN-BLR-01": {
                "charger_type": "DC_ULTRA_150KW",
                "max_power_kw": 150,
                "tariff_tier": "Premium",
                "rate_per_kwh_inr": 18.5,
            },
            "STN-MUM-02": {
                "tariff_tier": "Premium",
                "rate_per_kwh_inr": 17.8,
            },
            "STN-DEL-01": {
                "operator": "ChargePulse",
                "rate_per_kwh_inr": 18.2,
            },
            "STN-HYD-03": {
                "charger_type": "DC_FAST_60KW",
                "max_power_kw": 60,
                "tariff_tier": "Standard",
                "rate_per_kwh_inr": 13.5,
            },
        },
        "new_stations": [],
        "hot_fault_station": "STN-PUN-02",
    },
    {
        "batch_id": "batch_2026_12_06",
        "start_date": "2026-12-06",
        "days": 2,
        "sessions_per_day": 840,
        "seed": 303,
        "station_updates": {
            "STN-PUN-02": {
                "status": "MAINTENANCE",
                "rate_per_kwh_inr": 12.5,
            },
            "STN-CHE-01": {
                "operator": "VoltGrid",
                "tariff_tier": "Eco",
                "rate_per_kwh_inr": 11.9,
            },
        },
        "new_stations": [
            {
                "station_id": "STN-CHE-04",
                "station_name": "Velachery Metro Plaza",
                "city": "Chennai",
                "zone": "South",
                "operator": "ChargePulse",
                "charger_type": "DC_ULTRA_150KW",
                "max_power_kw": 150,
                "connectors": 4,
                "tariff_tier": "Premium",
                "rate_per_kwh_inr": 17.9,
                "status": "ACTIVE",
            }
        ],
        "hot_fault_station": "STN-PUN-02",
    },
]

VEHICLE_SEGMENTS = [
    ("Hatchback", 0.26, 22.0, 38.0),
    ("Sedan", 0.22, 30.0, 52.0),
    ("SUV", 0.24, 42.0, 72.0),
    ("Commercial_Fleet", 0.16, 28.0, 60.0),
    ("Two_Wheeler", 0.12, 2.5, 5.5),
]

PAYMENT_METHODS = ["UPI", "RFID_Card", "Credit_Card", "Fleet_Wallet"]
PAYMENT_WEIGHTS = [0.54, 0.20, 0.14, 0.12]
CITY_TEMP_BASE = {
    "Bengaluru": 25.0,
    "Mumbai": 30.0,
    "Delhi NCR": 19.0,
    "Hyderabad": 27.5,
    "Pune": 24.5,
    "Chennai": 31.0,
}
ERROR_CODES = ["ERR_OVERHEAT", "ERR_GRID_DROP", "ERR_COMM_TIMEOUT", "ERR_CONNECTOR_LOCK"]
FIRMWARE_VERSIONS = ["fw-2.4.1", "fw-2.4.3", "fw-2.5.0-rc1"]

# Weighted IST hours to produce realistic morning & evening EV charging peaks
IST_HOUR_WEIGHTS = [
    0.8, 0.6, 0.5, 0.5, 0.7, 1.2,
    2.4, 4.0, 5.8, 6.2, 5.0, 3.8,
    3.5, 3.4, 3.6, 4.2, 5.2, 6.4,
    7.6, 8.2, 7.2, 5.0, 2.8, 1.5,
]


def _build_station_snapshot(batch_index: int) -> list[dict[str, Any]]:
    """Apply cumulative SCD Type 2 changes up to batch_index."""
    stations: dict[str, dict[str, Any]] = {
        s["station_id"]: dict(s) for s in BASE_STATIONS
    }
    for idx in range(batch_index + 1):
        spec = BATCH_SPECS[idx]
        for stn_id, updates in spec["station_updates"].items():
            if stn_id in stations:
                stations[stn_id].update(updates)
        for new_stn in spec["new_stations"]:
            stations[new_stn["station_id"]] = dict(new_stn)
    return list(stations.values())


def _pick_weighted_vehicle(rng: random.Random) -> tuple[str, float, float]:
    weights = [v[1] for v in VEHICLE_SEGMENTS]
    choice = rng.choices(VEHICLE_SEGMENTS, weights=weights, k=1)[0]
    return choice[0], choice[2], choice[3]


def _generate_clean_session(
    rng: random.Random,
    station: dict[str, Any],
    day_dt: datetime,
    seq: int,
    batch_id: str,
    hot_fault_station: str | None,
) -> dict[str, Any]:
    ist_hour = rng.choices(list(range(24)), weights=IST_HOUR_WEIGHTS, k=1)[0]
    ist_minute = rng.randint(0, 59)
    ist_second = rng.randint(0, 59)

    # Convert IST hour to UTC timestamp
    ist_start = datetime(
        day_dt.year, day_dt.month, day_dt.day, ist_hour, ist_minute, ist_second,
        tzinfo=timezone(timedelta(hours=5, minutes=30)),
    )
    utc_start = ist_start.astimezone(timezone.utc)

    segment, min_cap, max_cap = _pick_weighted_vehicle(rng)
    battery_cap = rng.uniform(min_cap, max_cap)
    battery_start = round(rng.uniform(8.0, 58.0), 1)

    # Fault probability elevated on hot_fault_station to create clear reliability signals
    base_fault_prob = 0.045
    if station["charger_type"] == "DC_ULTRA_150KW":
        base_fault_prob = 0.055
    if hot_fault_station and station["station_id"] == hot_fault_station:
        base_fault_prob = 0.34

    roll = rng.random()
    if roll < base_fault_prob:
        session_status = "FAULTED"
        error_code = (
            rng.choices(ERROR_CODES, weights=[0.42, 0.25, 0.20, 0.13], k=1)[0]
            if station["station_id"] == hot_fault_station
            else rng.choice(ERROR_CODES)
        )
        duration_min = rng.randint(3, 18)
        energy_kwh = round(rng.uniform(0.4, min(6.5, battery_cap * 0.18)), 2)
        battery_end = round(min(100.0, battery_start + (energy_kwh / battery_cap) * 100), 1)
    elif roll < base_fault_prob + 0.08:
        session_status = "INTERRUPTED"
        error_code = rng.choice(["ERR_COMM_TIMEOUT", None, "ERR_GRID_DROP"])
        duration_min = rng.randint(10, 38)
        soc_gain = rng.uniform(8.0, 32.0)
        battery_end = round(min(98.0, battery_start + soc_gain), 1)
        energy_kwh = round(battery_cap * (battery_end - battery_start) / 100.0, 2)
    else:
        session_status = "COMPLETED"
        error_code = None
        target_soc = rng.uniform(max(battery_start + 18.0, 62.0), 98.0)
        battery_end = round(min(100.0, target_soc), 1)
        energy_kwh = round(battery_cap * (battery_end - battery_start) / 100.0, 2)
        max_kw = float(station["max_power_kw"])
        avg_eff_kw = max_kw * rng.uniform(0.55, 0.85)
        duration_min = max(8, int(round((energy_kwh / max(avg_eff_kw, 5.0)) * 60.0)))
        duration_min = min(duration_min, 320)

    utc_end = utc_start + timedelta(minutes=duration_min)
    max_kw = float(station["max_power_kw"])
    peak_power_kw = round(
        min(max_kw, max(2.2, (energy_kwh / max(duration_min / 60.0, 0.1)) * rng.uniform(1.05, 1.32))),
        2,
    )

    temp_base = CITY_TEMP_BASE.get(station["city"], 26.0)
    diurnal_shift = 4.5 if 11 <= ist_hour <= 16 else (-3.0 if ist_hour <= 6 else 0.5)
    ambient_temp_c = round(temp_base + diurnal_shift + rng.uniform(-2.8, 3.2), 1)

    payment_method = rng.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS, k=1)[0]
    firmware = rng.choices(FIRMWARE_VERSIONS, weights=[0.50, 0.35, 0.15], k=1)[0]

    session_id = f"SES-{batch_id[-5:]}-{day_dt.strftime('%d')}-{seq:05d}"
    event_id = f"EVT-{batch_id[-5:]}-{day_dt.strftime('%d')}-{seq:05d}-A"

    return {
        "event_id": event_id,
        "session_id": session_id,
        "station_id": station["station_id"],
        "connector_id": rng.randint(1, int(station["connectors"])),
        "vehicle_segment": segment,
        "session_start_ts": utc_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "session_end_ts": utc_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "energy_kwh": energy_kwh,
        "peak_power_kw": peak_power_kw,
        "battery_start_pct": battery_start,
        "battery_end_pct": battery_end,
        "ambient_temp_c": ambient_temp_c,
        "payment_method": payment_method,
        "session_status": session_status,
        "error_code": error_code,
        "firmware_version": firmware,
    }


def _inject_anomaly(rng: random.Random, record: dict[str, Any]) -> dict[str, Any]:
    """Mutate a copy of a clean record to inject realistic IoT/pipeline dirty data."""
    bad = dict(record)
    defect = rng.choices(
        [
            "negative_energy",
            "impossible_temp",
            "invalid_duration",
            "soc_inversion",
            "missing_station",
            "ghost_station",
            "bad_status",
            "zero_energy_completed",
        ],
        weights=[0.18, 0.16, 0.15, 0.13, 0.10, 0.10, 0.08, 0.10],
        k=1,
    )[0]

    if defect == "negative_energy":
        bad["energy_kwh"] = round(-rng.uniform(2.5, 42.0), 2)
    elif defect == "impossible_temp":
        bad["ambient_temp_c"] = rng.choice([-999.0, 128.5, -45.2])
    elif defect == "invalid_duration":
        # End timestamp before start timestamp
        bad["session_end_ts"] = bad["session_start_ts"]
    elif defect == "soc_inversion":
        bad["session_status"] = "COMPLETED"
        bad["battery_start_pct"] = 78.0
        bad["battery_end_pct"] = 34.0
    elif defect == "missing_station":
        bad["station_id"] = None
    elif defect == "ghost_station":
        bad["station_id"] = "STN-GHOST-99"
    elif defect == "bad_status":
        bad["session_status"] = "UNKNOWN_STATE"
    elif defect == "zero_energy_completed":
        bad["session_status"] = "COMPLETED"
        bad["energy_kwh"] = 0.0
    return bad


def generate_batch(landing_dir: Path, batch_index: int) -> dict[str, Any]:
    """Generate one incremental landing batch (station CSV + telemetry JSONL)."""
    spec = BATCH_SPECS[batch_index]
    rng = random.Random(spec["seed"])
    batch_id = spec["batch_id"]
    batch_dir = landing_dir / batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)

    stations = _build_station_snapshot(batch_index)
    start_dt = datetime.strptime(spec["start_date"], "%Y-%m-%d")
    snapshot_date = spec["start_date"]

    # 1. Write station master snapshot CSV (feeds SCD Type 2 dim_station)
    stations_csv = batch_dir / "stations_snapshot.csv"
    fieldnames = [
        "station_id", "station_name", "city", "zone", "operator",
        "charger_type", "max_power_kw", "connectors", "tariff_tier",
        "rate_per_kwh_inr", "status", "effective_date",
    ]
    with stations_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for stn in stations:
            row = dict(stn)
            row["effective_date"] = snapshot_date
            writer.writerow(row)

    # 2. Write telemetry JSONL with clean records, duplicates, anomalies & corrupt lines
    events_path = batch_dir / "charging_sessions.jsonl"
    raw_lines: list[str] = []
    clean_pool: list[dict[str, Any]] = []
    stats = {
        "batch_id": batch_id,
        "snapshot_date": snapshot_date,
        "stations": len(stations),
        "generated_clean": 0,
        "injected_duplicates": 0,
        "injected_anomalies": 0,
        "injected_corrupt_json": 0,
    }

    for day_offset in range(spec["days"]):
        day_dt = start_dt + timedelta(days=day_offset)
        for seq in range(1, spec["sessions_per_day"] + 1):
            station = rng.choice(stations)
            rec = _generate_clean_session(
                rng, station, day_dt, seq, batch_id, spec["hot_fault_station"]
            )
            if rng.random() < 0.055:
                bad = _inject_anomaly(rng, rec)
                raw_lines.append(json.dumps(bad))
                stats["injected_anomalies"] += 1
            else:
                raw_lines.append(json.dumps(rec))
                clean_pool.append(rec)
                stats["generated_clean"] += 1

    # Duplicate heartbeats (~4.0% of clean events)
    dup_count = max(1, int(len(clean_pool) * 0.04))
    for rec in rng.sample(clean_pool, k=dup_count):
        dup = dict(rec)
        dup["event_id"] = rec["event_id"].replace("-A", "-B")
        raw_lines.append(json.dumps(dup))
        stats["injected_duplicates"] += 1

    # Corrupt / truncated JSON lines (simulates flaky cellular MQTT/gateway packet loss)
    corrupt_samples = [
        '{"event_id": "EVT-CORRUPT-01", "session_id": "SES-BROKEN',
        '{"station_id": "STN-BLR-01", "energy_kwh": NaN_ERR, ',
        'CORRUPT_FRAME::0xDEADBEEF::GATEWAY_TIMEOUT',
    ]
    corrupt_count = 8 + batch_index * 2
    for i in range(corrupt_count):
        sample = corrupt_samples[i % len(corrupt_samples)]
        raw_lines.append(f"{sample}_{i}")
        stats["injected_corrupt_json"] += 1

    rng.shuffle(raw_lines)
    with events_path.open("w", encoding="utf-8") as fh:
        for line in raw_lines:
            fh.write(line + "\n")

    stats["total_raw_lines"] = len(raw_lines)
    return stats


def generate_all_batches(landing_dir: Path) -> list[dict[str, Any]]:
    """Generate all configured incremental batches under landing_dir."""
    return [generate_batch(landing_dir, idx) for idx in range(len(BATCH_SPECS))]
