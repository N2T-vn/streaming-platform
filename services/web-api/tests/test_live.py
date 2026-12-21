"""LiveHub: normalisation, duplicate removal, latest-by-event-time, farm snapshots, fan-out."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.live import LiveHub, normalize  # noqa: E402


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
