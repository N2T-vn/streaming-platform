"""Write a small lakehouse (same tables and columns as S1/S2/B1) for tests and UI checks.

    python tests/fixture_lakehouse.py /tmp/lakehouse      (from services/web-api)
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import write_deltalake

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO / "services" / "spark-jobs"))
from region_rules import COLUMNS, GoldDaily, Region, build_rows  # noqa: E402  (pure Python part of job B2)

ARROW_TYPES = {"date": pa.date32(), "string": pa.string(), "int": pa.int32(), "double": pa.float64(),
               "boolean": pa.bool_(), "timestamp": pa.timestamp("us", tz="UTC")}
VN = timezone(timedelta(hours=7))

FARM = "DT-TMU-01"
BLOCKS = ("DT-TMU-01-B01", "DT-TMU-01-B02")


def write_region(root: Path, gold: list[dict], alerts: list[dict], min_farms: int) -> None:
    """gold/region_daily as job B2 writes it: Spark's daily reduction redone in plain Python."""
    daily = GoldDaily()
    moisture: dict = {}
    for row in gold:
        day = row["window_start"].astimezone(VN).date()
        moisture.setdefault((day, row["block_id"]), []).append(row["soil_moisture_avg"])
        daily.completeness[day] = 100.0
    daily.block_moisture = {key: sum(values) / len(values) for key, values in moisture.items()}
    for (farm, start) in {(row["farm_id"], row["window_start"]) for row in gold}:
        row = next(r for r in gold if r["farm_id"] == farm and r["window_start"] == start)
        day = start.astimezone(VN).date()
        daily.farm_rain[(farm, day)] = daily.farm_rain.get((farm, day), 0.0) + row["rain_sum_mm"]
        total, n = daily.farm_temp.get((farm, day), (0.0, 0))
        daily.farm_temp[(farm, day)] = (total + row["air_temp_avg"], n + 1)
    for alert in alerts:
        key = (alert["detected_at"].astimezone(VN).date(), alert["alert_type"])
        daily.alerts[key] = daily.alerts.get(key, 0) + 1
    rows = build_rows(Region.load(REPO / "data" / "reference"), daily, min_farms)
    schema = pa.schema([(name, ARROW_TYPES[kind]) for name, kind in COLUMNS])
    table = pa.Table.from_pylist(rows, schema=schema)
    write_deltalake(str(root / "gold" / "region_daily"), table, mode="overwrite")


def build(root: Path, now: datetime | None = None, hours: int = 24, region_min_farms: int | None = 3) -> None:
    now = (now or datetime.now(timezone.utc)).replace(microsecond=0)
    event_end = datetime(2026, 1, 10, 1, 0, tzinfo=timezone.utc)  # 08:00 Vietnam, flowering for B01
    soil, weather, bronze, gold = [], [], [], []
    for step in range(hours * 4):
        event_time = event_end - timedelta(minutes=15 * (hours * 4 - 1 - step))
        ingested = now - timedelta(seconds=15 * (hours * 4 - 1 - step))
        for index, block in enumerate(BLOCKS):
            moisture = 30.0 + 4 * index - step * 0.03
            soil.append({"farm_id": FARM, "block_id": block, "event_time": event_time, "ingested_at": ingested,
                         "soil_moisture_pct": round(moisture, 2), "soil_temp_c": 28.0, "soil_ec_ds_m": 0.6,
                         "battery_v": 4.0, "rssi_dbm": -91, "measurement_valid": True,
                         "ingest_client_id": FARM})
            sent = ingested - timedelta(seconds=3)
            bronze.append({"topic": "soil-readings", "partition": 0, "offset": len(bronze),
                           "kafka_timestamp": ingested - timedelta(seconds=1), "ingested_at": ingested,
                           "kafka_key": block, "event_id": f"s-{step}-{index}",
                           "raw_value": json.dumps({"farm_id": FARM, "block_id": block, "sent_at": sent.isoformat(),
                                                    "iot_received_at_ms": int((sent + timedelta(seconds=0.4)).timestamp() * 1000)})})
        weather.append({"farm_id": FARM, "event_time": event_time, "ingested_at": ingested, "air_temp_c": 29.5,
                        "air_rh_pct": 72.0, "rain_mm": 0.0, "wind_speed_ms": 2.4, "solar_rad_wm2": 410.0,
                        "measurement_valid": True, "ingest_client_id": FARM})
    for hour in range(hours):
        start = event_end - timedelta(hours=hours - 1 - hour)
        start = start.replace(minute=0)
        for index, block in enumerate(BLOCKS):
            gold.append({"tenant_id": "TEN-001", "farm_id": FARM, "block_id": block, "window_start": start,
                         "window_end": start + timedelta(hours=1), "soil_moisture_avg": 31.0 + 4 * index - hour * 0.12,
                         "soil_moisture_min": 30.0, "soil_moisture_max": 32.0, "soil_temp_avg": 28.0,
                         "soil_completeness_pct": 100.0, "weather_completeness_pct": 100.0, "air_temp_avg": 29.5,
                         "rain_sum_mm": 0.0, "days_after_sowing": 37, "crop_stage": "flowering"})
        # A second farm in Gold only, so regional figures can pass a two-farm threshold.
        gold.append({"tenant_id": "TEN-002", "farm_id": "DT-CLA-02", "block_id": "DT-CLA-02-B01", "window_start": start,
                     "window_end": start + timedelta(hours=1), "soil_moisture_avg": 50.0, "soil_moisture_min": 49.0,
                     "soil_moisture_max": 51.0, "soil_temp_avg": 27.0, "soil_completeness_pct": 100.0,
                     "weather_completeness_pct": 100.0, "air_temp_avg": 28.5, "rain_sum_mm": 1.0,
                     "days_after_sowing": 32, "crop_stage": "flowering"})
    alerts = [{"farm_id": FARM, "block_id": BLOCKS[0], "detected_at": event_end, "alert_type": "drought_at_flowering",
               "severity": "critical", "message": "Ô B01 dưới ngưỡng hạn khi ra hoa"},
              {"farm_id": "DT-CLA-02", "block_id": "DT-CLA-02-B01", "detected_at": event_end, "alert_type": "waterlogging",
               "severity": "warning", "message": "Ô B01 ngập úng"}]
    activities = [{"farm_id": FARM, "block_id": BLOCKS[0], "event_time": event_end - timedelta(days=2),
                   "activity_type": "irrigation", "details_json": json.dumps({"method": "furrow", "water_mm": 18.0})}]
    quarantine = [{"topic": "soil-readings", "quarantine_reason": "ingest_client_mismatch", "farm_id": FARM,
                   "raw_value": "{}", "kafka_key": BLOCKS[0]}]
    tables = {
        "bronze/events": bronze, "silver/soil_readings": soil, "silver/weather_readings": weather,
        "silver/farm_activities": activities, "quarantine": quarantine,
        "gold/block_hourly_metrics": gold, "gold/block_alerts": alerts,
    }
    for name, rows in tables.items():
        write_deltalake(str(root / name), pd.DataFrame(rows), mode="overwrite")
    if region_min_farms is not None:  # None: B2 has not run yet
        write_region(root, gold, alerts, region_min_farms)


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("/tmp/agristream-lakehouse")
    build(target, region_min_farms=int(sys.argv[2]) if len(sys.argv) > 2 else 3)
