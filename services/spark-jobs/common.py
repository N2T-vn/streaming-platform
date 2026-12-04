"""Shared schemas, paths, and local identity rules for Spark jobs."""

from __future__ import annotations

from pathlib import Path
import json

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


TOPICS = ("soil-readings", "weather-readings", "farm-activities")
TENANT_BY_FARM = {
    "DT-TMU-01": "TEN-001",
    "DT-CLA-02": "TEN-002",
    "DT-LVO-03": "TEN-003",
}

REFERENCE_DIR = Path(__file__).resolve().parents[2] / "data" / "reference"
with (REFERENCE_DIR / "farms.json").open(encoding="utf-8") as file:
    FARMS = json.load(file)["farms"]
with (REFERENCE_DIR / "blocks.json").open(encoding="utf-8") as file:
    BLOCKS = json.load(file)["blocks"]
with (REFERENCE_DIR / "varieties.json").open(encoding="utf-8") as file:
    VARIETIES = json.load(file)["varieties"]


def topic_path_name(topic: str) -> str:
    return topic.replace("-", "_")


def soil_schema() -> StructType:
    return StructType(
        [
            StructField("schema_version", StringType()),
            StructField("event_id", StringType()),
            StructField("node_id", StringType()),
            StructField("farm_id", StringType()),
            StructField("block_id", StringType()),
            StructField("measured_at", StringType()),
            StructField("soil_moisture_pct", DoubleType()),
            StructField("soil_temp_c", DoubleType()),
            StructField("soil_ec_ds_m", DoubleType()),
            StructField("battery_v", DoubleType()),
            StructField("rssi_dbm", IntegerType()),
        ]
    )


def weather_schema() -> StructType:
    return StructType(
        [
            StructField("schema_version", StringType()),
            StructField("event_id", StringType()),
            StructField("station_id", StringType()),
            StructField("farm_id", StringType()),
            StructField("observed_at", StringType()),
            StructField("air_temp_c", DoubleType()),
            StructField("air_rh_pct", DoubleType()),
            StructField("rain_mm", DoubleType()),
            StructField("wind_speed_ms", DoubleType()),
            StructField("solar_rad_wm2", DoubleType()),
        ]
    )


def activity_schema() -> StructType:
    # details is intentionally kept as raw JSON. Its shape depends on
    # activity_type and is parsed by a future activity-specific job.
    return StructType(
        [
            StructField("schema_version", StringType()),
            StructField("event_id", StringType()),
            StructField("activity_id", StringType()),
            StructField("farm_id", StringType()),
            StructField("block_id", StringType()),
            StructField("activity_type", StringType()),
            StructField("performed_at", StringType()),
            StructField("recorded_at", StringType()),
            StructField("actor_id", StringType()),
        ]
    )


def default_paths(root: str | Path) -> dict[str, Path]:
    base = Path(root)
    return {
        "bronze": base / "bronze" / "events",
        "silver": base / "silver",
        "quarantine": base / "quarantine",
        "gold": base / "gold" / "block_hourly_metrics",
        "gold_alerts": base / "gold" / "block_alerts",
        "checkpoints": base / "checkpoints",
    }
