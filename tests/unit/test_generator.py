"""Deterministic contract checks for the synthetic Kafka producer."""

from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "services" / "replayer"))

from generator import generate_events  # noqa: E402


def normalized(events):
    return [(event.topic, event.key, event.event_time.isoformat(), event.payload) for event in events]


def main() -> None:
    start = datetime.fromisoformat("2026-01-10T08:00:00+07:00")
    first = generate_events(start, start, 4, 900, 15, 42, 4)
    second = generate_events(start, start, 4, 900, 15, 42, 4)

    assert normalized(first) == normalized(second)
    assert len(first) == 25
    assert {event.topic for event in first} == {"soil-readings", "weather-readings", "farm-activities"}
    assert {event.payload["farm_id"] for event in first} == {"DT-TMU-01", "DT-CLA-02"}

    event_times = {event.payload.get("measured_at", event.payload.get("observed_at", event.payload.get("performed_at"))) for event in first}
    assert len(event_times) == 4
    send_times = {event.send_time for event in first}
    assert len(send_times) == 4
    assert all(event.send_time is not None for event in first)
    assert all("sent_at" not in event.payload for event in first)

    json.dumps(first[0].payload)
    print("Generator contract tests passed")


if __name__ == "__main__":
    main()
