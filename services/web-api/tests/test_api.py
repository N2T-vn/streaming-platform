"""API against a local fixture lakehouse, with the Kafka consumer disabled and events injected."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from fixture_lakehouse import build  # noqa: E402


@pytest.fixture()
def client(tmp_path, monkeypatch):
    build(tmp_path)
    monkeypatch.setenv("WEB_STORAGE_ROOT", str(tmp_path))
    monkeypatch.setenv("WEB_KAFKA_ENABLED", "false")
    monkeypatch.setenv("WEB_FARMS", "DT-TMU-01,DT-CLA-02")
    monkeypatch.setenv("WEB_LIVE_WINDOW_SECONDS", "3600")
    from app.main import app

    with TestClient(app) as test_client:
        yield test_client


def test_health_reports_storage_and_disabled_consumer(client):
    body = client.get("/api/health").json()
    assert body["storage_error"] is None
    assert body["kafka"]["state"] == "disabled"


def test_farms_come_from_reference_data(client):
    farms = client.get("/api/farms").json()["farms"]
    assert [farm["farm_id"] for farm in farms] == ["DT-TMU-01", "DT-CLA-02"]
    assert farms[0]["blocks"][0]["drought_threshold"] == 28.0


def test_live_falls_back_to_recent_silver_then_prefers_the_stream(client):
    body = client.get("/api/farms/DT-TMU-01/live").json()
    b01 = next(block for block in body["blocks"] if block["block_id"] == "DT-TMU-01-B01")
    assert b01["latest"]["source"] == "silver"
    assert b01["latest"]["crop_stage"] == "Ra hoa"

    hub = client.app.state.agri.hub
    hub.ingest_raw("soil-readings", json.dumps({
        "schema_version": "1.0", "event_id": "live-1", "node_id": "SN-DT-TMU-01-B01",
        "farm_id": "DT-TMU-01", "block_id": "DT-TMU-01-B01",
        "measured_at": "2026-01-10T09:00:00+07:00", "soil_moisture_pct": 22.0, "soil_temp_c": 30.0,
        "soil_ec_ds_m": 0.6, "battery_v": 4.0, "rssi_dbm": -90,
    }), b"DT-TMU-01-B01", None)
    body = client.get("/api/farms/DT-TMU-01/live").json()
    b01 = next(block for block in body["blocks"] if block["block_id"] == "DT-TMU-01-B01")
    assert b01["latest"]["values"]["soil_moisture_pct"] == 22.0
    assert b01["latest"]["state"] == "watch"  # below the 28 % drought threshold
    assert body["recent"][0]["event_id"] == "live-1"


def test_analytics_returns_gold_series_alerts_and_activities(client):
    body = client.get("/api/farms/DT-TMU-01/analytics").json()
    assert body["gold"]["exists"] and len(body["hours"]) == 24
    assert {block["block_id"] for block in body["blocks"]} == {"DT-TMU-01-B01", "DT-TMU-01-B02"}
    assert body["blocks"][0]["latest"]["crop_stage"] == "Ra hoa"
    assert body["alerts"][0]["alert_type"] == "drought_at_flowering"
    assert body["activities"][0]["details"]["water_mm"] == 18.0


def test_pipeline_reports_latency_and_quality(client):
    body = client.get("/api/farms/DT-TMU-01/pipeline").json()
    assert body["bronze_per_topic"]["soil-readings"] > 0
    assert body["latency"]["sent_to_bronze"]["p50"] == pytest.approx(3.0)
    assert body["quality"]["quarantine_reasons"] == {"ingest_client_mismatch": 1}
    assert body["quality"]["gateways"] == ["DT-TMU-01"]


def test_unknown_farm_is_404(client):
    assert client.get("/api/farms/XX/live").status_code == 404


def region_client(tmp_path, monkeypatch, min_farms):
    build(tmp_path, region_min_farms=min_farms)
    monkeypatch.setenv("WEB_STORAGE_ROOT", str(tmp_path))
    monkeypatch.setenv("WEB_KAFKA_ENABLED", "false")
    from app.main import app

    return TestClient(app)


def test_region_hides_sensor_figures_below_the_farm_threshold(client):
    body = client.get("/api/region").json()
    assert body["source"] == "gold/region_daily" and body["as_of"] == "2026-01-10"
    assert body["days"] == ["2026-01-09", "2026-01-10"]
    assert body["rules"]["min_farms"] == 3
    assert body["scale"]["published"] and body["scale"]["farms"] == 3  # all registered farms
    assert body["scale"]["area_ha"] == 29.5
    assert body["progress"]["published"] and body["harvest"]["published"]
    assert body["risk"]["published"] is False and "2 trang trại" in body["risk"]["reason"]
    assert "drought_pct" not in body["risk"]
    assert all(not district["published"] for district in body["districts"])  # one farm per district


def test_region_publishes_aggregates_without_farm_identifiers(tmp_path, monkeypatch):
    with region_client(tmp_path, monkeypatch, 2) as client:
        body = client.get("/api/region").json()
        earlier = client.get("/api/region", params={"day": "2026-01-09"}).json()
    assert body["rules"]["min_farms"] == 2
    assert body["risk"]["published"] and body["weather"]["published"] and body["alerts"]["published"]
    assert body["alerts"]["by_type"] == {"drought_at_flowering": 1, "waterlogging": 1}
    assert body["risk"]["drought_pct"] + body["risk"]["waterlogging_pct"] + body["risk"]["ok_pct"] in (95, 100, 105)
    assert earlier["as_of"] == "2026-01-09" and earlier["alerts"]["total"] == 0
    dumped = json.dumps(body, ensure_ascii=False)
    for secret in ("DT-TMU", "DT-CLA", "DT-LVO", "HTX", "THT", "B01"):
        assert secret not in dumped


def test_region_without_b2_table(tmp_path, monkeypatch):
    build(tmp_path, region_min_farms=None)
    monkeypatch.setenv("WEB_STORAGE_ROOT", str(tmp_path))
    monkeypatch.setenv("WEB_KAFKA_ENABLED", "false")
    from app.main import app

    with TestClient(app) as client:
        body = client.get("/api/region").json()
    assert body["as_of"] is None and not body["scale"]["published"]
    assert "B2" in body["scale"]["reason"]
