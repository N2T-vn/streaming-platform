"""LiveHub: normalisation, duplicate removal, latest-by-event-time, farm snapshots, fan-out."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.live import LiveHub, Registry, normalize, rejection_reason  # noqa: E402


def soil(event_id: str, block: str, measured_at: str, moisture: float, sent_at: str = "2026-01-10T08:00:00+07:00") -> bytes:
    return json.dumps({
        "schema_version": "1.0", "event_id": event_id, "node_id": f"SN-{block}", "farm_id": block[:9],
        "block_id": block, "measured_at": measured_at, "soil_moisture_pct": moisture, "soil_temp_c": 28.1,
        "soil_ec_ds_m": 0.6, "battery_v": 4.0, "rssi_dbm": -90, "sent_at": sent_at,
    }).encode()


class Clock:
    def __init__(self, now: float):
        self.now = now

    def __call__(self) -> float:
        return self.now


def test_normalize_flags_out_of_range_and_measures_latency():
    payload = json.loads(soil("e1", "DT-TMU-01-B01", "2026-01-10T08:00:00+07:00", 140))
    sent = 1768006800.0  # 2026-01-10T01:00:00Z
    event = normalize("soil-readings", payload, "DT-TMU-01-B01", None, received_at=sent + 2.5)
    assert event["farm_id"] == "DT-TMU-01"
    assert event["valid"] is False and any("soil_moisture_pct" in flag for flag in event["flags"])
    assert event["latency_s"] == 2.5


def test_duplicates_are_dropped_and_counted():
    hub = LiveHub(clock=Clock(1768006800.0))
    raw = soil("e1", "DT-TMU-01-B01", "2026-01-10T08:00:00+07:00", 31.0)
    assert hub.ingest_raw("soil-readings", raw, b"DT-TMU-01-B01", None) is not None
    assert hub.ingest_raw("soil-readings", raw, b"DT-TMU-01-B01", None) is None
    assert hub.counters["received"] == 1 and hub.counters["duplicates"] == 1


def test_late_reading_does_not_replace_a_newer_one():
    hub = LiveHub(clock=Clock(1768006800.0))
    hub.ingest_raw("soil-readings", soil("new", "DT-TMU-01-B01", "2026-01-10T08:15:00+07:00", 30.0), None, None)
    hub.ingest_raw("soil-readings", soil("old", "DT-TMU-01-B01", "2026-01-10T08:00:00+07:00", 35.0), None, None)
    latest = hub.farm_snapshot("DT-TMU-01")["soil"]["DT-TMU-01-B01"]["latest"]
    assert latest["values"]["soil_moisture_pct"] == 30.0


def test_snapshot_keeps_only_the_farm_and_the_live_window():
    clock = Clock(1768006800.0)
    hub = LiveHub(live_window_seconds=600, clock=clock)
    hub.ingest_raw("soil-readings", soil("a", "DT-TMU-01-B01", "2026-01-10T08:00:00+07:00", 31.0), None, None)
    hub.ingest_raw("soil-readings", soil("b", "DT-CLA-02-B01", "2026-01-10T08:00:00+07:00", 33.0), None, None)
    snapshot = hub.farm_snapshot("DT-TMU-01")
    assert list(snapshot["soil"]) == ["DT-TMU-01-B01"] and snapshot["events_last_60s"] == 1
    clock.now += 601  # pipeline idle for longer than the live window: nothing current to show
    assert hub.farm_snapshot("DT-TMU-01")["soil"] == {}
    assert hub.status()["receiving"] is False


def test_subscribers_only_receive_their_farm():
    async def scenario():
        hub = LiveHub(clock=Clock(1768006800.0))
        loop = asyncio.get_running_loop()
        tmu = hub.subscribe(loop, "DT-TMU-01")
        everyone = hub.subscribe(loop, None)
        hub.ingest_raw("soil-readings", soil("a", "DT-CLA-02-B01", "2026-01-10T08:00:00+07:00", 33.0), None, None)
        await asyncio.sleep(0)
        assert tmu.empty()
        message = await asyncio.wait_for(everyone.get(), 1)
        assert message["event"]["block_id"] == "DT-CLA-02-B01"

    asyncio.run(scenario())


def test_unparsable_message_is_counted_not_raised():
    hub = LiveHub(clock=Clock(1768006800.0))
    assert hub.ingest_raw("soil-readings", b"{not json", None, None) is None
    assert hub.counters["unparsed"] == 1


REGISTRY = Registry(
    stations={"DT-TMU-01": "WS-DT-TMU-01", "DT-CLA-02": "WS-DT-CLA-02"},
    blocks={"DT-TMU-01-B01": ("DT-TMU-01", "SN-DT-TMU-01-B01"), "DT-CLA-02-B01": ("DT-CLA-02", "SN-DT-CLA-02-B01")},
)


def with_fields(raw: bytes, **fields) -> bytes:
    payload = json.loads(raw)
    payload.update(fields)
    return json.dumps(payload).encode()


def test_spoofed_message_never_reaches_the_spoofed_farm():
    """A gateway (DT-CLA-02) publishing a reading that claims DT-TMU-01: not stored, not pushed."""
    async def scenario():
        hub = LiveHub(clock=Clock(1768006800.0), registry=REGISTRY)
        loop = asyncio.get_running_loop()
        victim = hub.subscribe(loop, "DT-TMU-01")
        everyone = hub.subscribe(loop, None)
        spoofed = with_fields(soil("s1", "DT-TMU-01-B01", "2026-01-10T08:00:00+07:00", 5.0),
                              ingest_client_id="DT-CLA-02")
        assert hub.ingest_raw("soil-readings", spoofed, b"DT-TMU-01-B01", None) is None
        await asyncio.sleep(0)
        assert victim.empty() and everyone.empty()
        assert hub.farm_snapshot("DT-TMU-01")["soil"] == {}
        assert hub.counters["rejected"] == 1 and hub.rejections["ingest_client_mismatch"] == 1
        genuine = with_fields(soil("g1", "DT-TMU-01-B01", "2026-01-10T08:00:00+07:00", 31.0),
                              ingest_client_id="DT-TMU-01")
        assert hub.ingest_raw("soil-readings", genuine, b"DT-TMU-01-B01", None) is not None
        message = await asyncio.wait_for(victim.get(), 1)
        assert message["event"]["values"]["soil_moisture_pct"] == 31.0

    asyncio.run(scenario())


def test_registry_and_schema_checks_match_s2():
    ok = json.loads(soil("e1", "DT-TMU-01-B01", "2026-01-10T08:00:00+07:00", 31.0))
    assert rejection_reason("soil-readings", ok, REGISTRY) is None
    cases = {
        "unsupported_schema_version": dict(schema_version="2.0"),
        "missing_event_id": dict(event_id=None),
        "unrecognized_farm": dict(farm_id="DT-XXX-99"),
        "unrecognized_block_or_farm": dict(block_id="DT-CLA-02-B01"),
        "unrecognized_node": dict(node_id="SN-DT-CLA-02-B01"),
        "missing_or_invalid_event_time": dict(measured_at="yesterday"),
    }
    for reason, fields in cases.items():
        assert rejection_reason("soil-readings", {**ok, **fields}, REGISTRY) == reason, reason
    weather = {"schema_version": "1.0", "event_id": "w1", "farm_id": "DT-TMU-01", "station_id": "WS-DT-CLA-02",
               "observed_at": "2026-01-10T08:00:00+07:00"}
    assert rejection_reason("weather-readings", weather, REGISTRY) == "unrecognized_station"


def test_same_event_id_on_two_farms_is_not_a_duplicate():
    hub = LiveHub(clock=Clock(1768006800.0), registry=REGISTRY)
    a = soil("same", "DT-TMU-01-B01", "2026-01-10T08:00:00+07:00", 31.0)
    b = soil("same", "DT-CLA-02-B01", "2026-01-10T08:00:00+07:00", 33.0)
    assert hub.ingest_raw("soil-readings", b, None, None) is not None
    assert hub.ingest_raw("soil-readings", a, None, None) is not None
    assert hub.counters["duplicates"] == 0 and list(hub.farm_snapshot("DT-TMU-01")["soil"]) == ["DT-TMU-01-B01"]
