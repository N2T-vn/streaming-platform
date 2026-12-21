"""A small lakehouse with Gold tables of two tenants, written with delta-rs (same columns as job B1)."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

AGENT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(AGENT_DIR))

END = datetime(2026, 1, 10, 6, 0, tzinfo=timezone.utc)  # 13:00 Vietnam time; DT-TMU-01-B01 is flowering (DAS 37)


def gold_rows() -> list[dict]:
    rows = []
    for hour in range(48):
        start = END - timedelta(hours=48 - hour)
        for block, base in (("DT-TMU-01-B01", 30.0), ("DT-TMU-01-B02", 33.0)):
            # B01 dries out during the last six hours (below the 28 % drought threshold)
            moisture = base - (4.0 if block.endswith("B01") and hour >= 42 else 0.0) + (hour % 3) * 0.1
            rows.append({"tenant_id": "TEN-001", "farm_id": "DT-TMU-01", "block_id": block, "window_start": start,
                         "window_end": start + timedelta(hours=1), "soil_moisture_avg": moisture,
                         "soil_moisture_min": moisture - 0.5, "soil_moisture_max": moisture + 0.5,
                         "soil_temp_avg": 28.0, "soil_ec_avg": 0.6, "valid_count": 4, "invalid_count": 0,
                         "soil_completeness_pct": 100.0, "air_temp_avg": 30.0 + (hour % 24) / 10,
                         "rain_sum_mm": 1.5 if hour == 20 else 0.0, "weather_valid_count": 4,
                         "weather_completeness_pct": 100.0, "variety_code": "DH-1", "days_after_sowing": 37,
                         "crop_stage": "flowering"})
        rows.append({"tenant_id": "TEN-002", "farm_id": "DT-CLA-02", "block_id": "DT-CLA-02-B01", "window_start": start,
                     "window_end": start + timedelta(hours=1), "soil_moisture_avg": 50.0, "soil_moisture_min": 49.0,
                     "soil_moisture_max": 51.0, "soil_temp_avg": 27.0, "soil_ec_avg": 0.5, "valid_count": 4,
                     "invalid_count": 0, "soil_completeness_pct": 100.0, "air_temp_avg": 29.0, "rain_sum_mm": 3.0,
                     "weather_valid_count": 4, "weather_completeness_pct": 100.0, "variety_code": "HLVD-78",
                     "days_after_sowing": 32, "crop_stage": "vegetative"})
    # A mistagged row: a TEN-001 block written under TEN-002 must never reach TEN-001's tools as its own data.
    rows.append({**rows[-1], "block_id": "DT-TMU-01-B01", "soil_moisture_avg": 99.0, "window_start": END,
                 "window_end": END + timedelta(hours=1)})
    return rows


def alert_rows() -> list[dict]:
    return [
        {"schema_version": "1.0", "alert_id": "DT-TMU-01-B01:drought_at_flowering:x", "tenant_id": "TEN-001",
         "farm_id": "DT-TMU-01", "block_id": "DT-TMU-01-B01", "alert_type": "drought_at_flowering",
         "severity": "warning", "detected_at": END - timedelta(hours=4), "window_start": END - timedelta(hours=5),
         "window_end": END - timedelta(hours=4),
         "message": "Độ ẩm đất trung bình 26.1 % < ngưỡng khô hạn 28.0 % ở giai đoạn flowering trong 2 giờ liên tiếp.",
         "evidence_json": json.dumps({"soil_moisture_avg": 26.1, "threshold_pct": 28.0, "consecutive_hours": 2})},
        {"schema_version": "1.0", "alert_id": "DT-TMU-01-B02:waterlogging:old", "tenant_id": "TEN-001",
         "farm_id": "DT-TMU-01", "block_id": "DT-TMU-01-B02", "alert_type": "waterlogging", "severity": "critical",
         "detected_at": END - timedelta(days=5), "window_start": END - timedelta(days=5, hours=1),
         "window_end": END - timedelta(days=5), "message": "Độ ẩm đất trung bình 49.0 % ≥ ngưỡng úng 48.0 %.",
         "evidence_json": "{}"},
        {"schema_version": "1.0", "alert_id": "DT-CLA-02-B01:waterlogging:y", "tenant_id": "TEN-002",
         "farm_id": "DT-CLA-02", "block_id": "DT-CLA-02-B01", "alert_type": "waterlogging", "severity": "critical",
         "detected_at": END - timedelta(hours=2), "window_start": END - timedelta(hours=3),
         "window_end": END - timedelta(hours=2), "message": "secret of farm 2", "evidence_json": "{}"},
    ]


def find_reference() -> Path:
    for parent in AGENT_DIR.parents:
        candidate = parent / "data" / "reference"
        if (candidate / "blocks.json").is_file():
            return candidate
    raise RuntimeError("data/reference not found")


@pytest.fixture(scope="session")
def reference_dir() -> Path:
    return find_reference()


@pytest.fixture(scope="session")
def lakehouse(tmp_path_factory) -> Path:
    from deltalake import write_deltalake

    root = tmp_path_factory.mktemp("lakehouse")
    write_deltalake(str(root / "gold" / "block_hourly_metrics"), pd.DataFrame(gold_rows()), mode="overwrite")
    write_deltalake(str(root / "gold" / "block_alerts"), pd.DataFrame(alert_rows()), mode="overwrite")
    return root


@pytest.fixture()
def tools(lakehouse, reference_dir):
    from agent.tools import TenantTools

    return TenantTools("TEN-001", storage_root=str(lakehouse), reference_dir=reference_dir)
