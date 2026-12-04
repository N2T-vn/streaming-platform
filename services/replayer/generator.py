"""Generate or replay JSON events into the Kafka input topics.

Default mode generates synthetic events.  The event timestamp models the
sensor clock (15 minutes between readings), while the simulated send clock
can use a much smaller interval (15 seconds by default) for real-time demos.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable


INPUTS = (
    ("soil-readings", "soil-readings.jsonl", "block_id", "measured_at"),
    ("weather-readings", "weather-readings.jsonl", "farm_id", "observed_at"),
    ("farm-activities", "farm-activities.jsonl", "block_id", "performed_at"),
)
FARMS = ("DT-TMU-01", "DT-CLA-02")
BLOCKS = tuple(f"{farm}-B{block:02d}" for farm in FARMS for block in (1, 2))
ACTIVITY_TYPES = ("irrigation", "soil_test", "pest_scouting", "weeding", "top_dressing")
VN_TIMEZONE = timezone(timedelta(hours=7))


@dataclass(frozen=True)
class SoilAnomaly:
    """Ground truth: hold one block's soil moisture at a fixed level."""

    block_id: str
    alert_type: str
    first_tick: int
    last_tick: int  # inclusive
    moisture_level: float


# Scenario "agronomic-alerts" needs --start-at inside the 2025-2026 season so
# that DT-TMU-01-B01 (DH-1, sown 2025-12-04) is flowering, for example
# 2026-01-10T08:00:00+07:00 (37 days after sowing).  Ticks 4-15 cover the
# event-time hours 09:00, 10:00 and 11:00.
SCENARIOS: dict[str, tuple[SoilAnomaly, ...]] = {
    "normal": (),
    "agronomic-alerts": (
        SoilAnomaly("DT-TMU-01-B01", "drought_at_flowering", 4, 15, 22.0),
        SoilAnomaly("DT-CLA-02-B02", "waterlogging", 4, 15, 52.0),
    ),
}


def scenario_min_ticks(scenario: str) -> int:
    anomalies = SCENARIOS[scenario]
    return max((anomaly.last_tick + 1 for anomaly in anomalies), default=1)


def moisture_override(anomalies: tuple[SoilAnomaly, ...], block_id: str, tick: int) -> float | None:
    for anomaly in anomalies:
        if anomaly.block_id == block_id and anomaly.first_tick <= tick <= anomaly.last_tick:
            return anomaly.moisture_level
    return None


@dataclass(frozen=True)
class ReplayEvent:
    topic: str
    key: str
    event_time: datetime
    payload: dict[str, Any]
    source: str
    line_number: int
    send_time: datetime | None = None


def deterministic_event_id(rng: random.Random) -> str:
    """Return a UUID-shaped id that is reproducible for a seeded generator."""
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def parse_timestamp(value: str, source: str = "argument", line_number: int = 0) -> datetime:
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError as exc:
        location = f"{source}:{line_number}" if line_number else source
        raise ValueError(f"{location}: invalid timestamp {value!r}") from exc
    if timestamp.tzinfo is None:
        raise ValueError(f"{source}: timestamp must include a timezone")
    return timestamp


def clamp(value: float, minimum: float, maximum: float) -> float:
    return max(minimum, min(maximum, value))


def load_events(data_dir: Path) -> list[ReplayEvent]:
    """Load and validate the existing JSONL datasets for replay mode."""
    events: list[ReplayEvent] = []
    for topic, filename, key_field, time_field in INPUTS:
        path = data_dir / filename
        if not path.is_file():
            raise FileNotFoundError(f"Input dataset not found: {path}")
        with path.open("r", encoding="utf-8") as stream:
            for line_number, raw_line in enumerate(stream, start=1):
                if not raw_line.strip():
                    continue
                try:
                    payload = json.loads(raw_line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"{path}:{line_number}: invalid JSON") from exc
                if not isinstance(payload, dict):
                    raise ValueError(f"{path}:{line_number}: event must be a JSON object")
                key = payload.get(key_field)
                if not isinstance(key, str) or not key:
                    raise ValueError(f"{path}:{line_number}: missing key {key_field!r}")
                timestamp = payload.get(time_field)
                if not isinstance(timestamp, str):
                    raise ValueError(f"{path}:{line_number}: missing timestamp {time_field!r}")
                events.append(
                    ReplayEvent(
                        topic=topic,
                        key=key,
                        event_time=parse_timestamp(timestamp, str(path), line_number),
                        payload=payload,
                        source=str(path),
                        line_number=line_number,
                    )
                )
    events.sort(key=lambda event: (event.event_time, event.topic, event.key))
    return events


def soil_event(
    block_id: str,
    event_time: datetime,
    rng: random.Random,
    tick: int,
    send_time: datetime,
    moisture_level: float | None = None,
) -> ReplayEvent:
    """Build one soil reading.

    ``moisture_level`` replaces the normal daily moisture curve while keeping
    the same random noise.  The random calls happen in exactly the same order
    as before, so scenario data never changes the other generated values.
    """
    farm_id = block_id.rsplit("-B", 1)[0]
    daily_wave = 2 * math.pi * (tick % 96) / 96
    event_id = deterministic_event_id(rng)
    moisture_noise = rng.gauss(0, 1.2)
    moisture_base = 38 + 8 * math.sin(daily_wave) if moisture_level is None else moisture_level
    payload = {
        "schema_version": "1.0",
        "event_id": event_id,
        "node_id": f"SN-{block_id}",
        "farm_id": farm_id,
        "block_id": block_id,
        "measured_at": event_time.isoformat(timespec="seconds"),
        "soil_moisture_pct": round(clamp(moisture_base + moisture_noise, 0, 100), 2),
        "soil_temp_c": round(clamp(28 + 3 * math.sin(daily_wave) + rng.gauss(0, 0.5), 5, 60), 2),
        "soil_ec_ds_m": round(clamp(0.65 + rng.gauss(0, 0.08), 0, 10), 2),
        "battery_v": round(clamp(4.05 - tick * 0.001 + rng.gauss(0, 0.01), 2.8, 4.2), 2),
        "rssi_dbm": int(clamp(-92 + rng.gauss(0, 5), -140, -30)),
    }
    return ReplayEvent("soil-readings", block_id, event_time, payload, "generated", tick, send_time)


def weather_event(farm_id: str, event_time: datetime, rng: random.Random, tick: int, send_time: datetime) -> ReplayEvent:
    hour = event_time.hour + event_time.minute / 60
    daylight = math.sin(2 * math.pi * (hour - 6) / 24)
    rain = max(0.0, rng.gauss(0.5 if rng.random() < 0.15 else 0.0, 1.2))
    payload = {
        "schema_version": "1.0",
        "event_id": deterministic_event_id(rng),
        "station_id": f"WS-{farm_id}",
        "farm_id": farm_id,
        "observed_at": event_time.isoformat(timespec="seconds"),
        "air_temp_c": round(clamp(28 + 4 * daylight + rng.gauss(0, 0.6), 5, 50), 2),
        "air_rh_pct": round(clamp(76 - 12 * daylight + rng.gauss(0, 2), 0, 100), 2),
        "rain_mm": round(clamp(rain, 0, 150), 2),
        "wind_speed_ms": round(clamp(2.5 + rng.gauss(0, 0.8), 0, 60), 2),
        "solar_rad_wm2": round(clamp(550 * max(0, daylight) + rng.gauss(0, 25), 0, 1400), 2),
    }
    return ReplayEvent("weather-readings", farm_id, event_time, payload, "generated", tick, send_time)


def activity_details(activity_type: str, rng: random.Random) -> dict[str, Any]:
    if activity_type == "irrigation":
        return {"method": rng.choice(("sprinkler", "furrow")), "water_mm": round(rng.uniform(8, 25), 1)}
    if activity_type == "soil_test":
        return {"ph": round(rng.uniform(5.8, 7.2), 2), "ec_ds_m": round(rng.uniform(0.3, 1.2), 2)}
    if activity_type == "pest_scouting":
        return {"pest": "none", "disease": "none", "severity": 0, "affected_pct": 0.0}
    if activity_type == "weeding":
        return {"method": rng.choice(("manual", "tool")), "herbicide": None}
    return {
        "round": 1,
        "products": [{"name": "Urea", "amount_kg_ha": round(rng.uniform(40, 90), 1)}],
        "n_kg_ha": round(rng.uniform(15, 40), 1),
        "k2o_kg_ha": round(rng.uniform(5, 20), 1),
    }


def activity_event(block_id: str, event_time: datetime, rng: random.Random, tick: int, send_time: datetime) -> ReplayEvent:
    activity_type = ACTIVITY_TYPES[tick % len(ACTIVITY_TYPES)]
    farm_id = block_id.rsplit("-B", 1)[0]
    payload = {
        "schema_version": "1.0",
        "event_id": deterministic_event_id(rng),
        "activity_id": f"ACT-{block_id}-{activity_type}-{tick}",
        "farm_id": farm_id,
        "block_id": block_id,
        "activity_type": activity_type,
        "performed_at": event_time.isoformat(timespec="seconds"),
        "recorded_at": (event_time + timedelta(minutes=30)).isoformat(timespec="seconds"),
        "actor_id": "FARMER-017",
        "details": activity_details(activity_type, rng),
    }
    return ReplayEvent("farm-activities", block_id, event_time, payload, "generated", tick, send_time)


def generate_events(
    event_start: datetime,
    send_start: datetime,
    ticks: int,
    event_interval_seconds: int,
    send_interval_seconds: int,
    seed: int,
    activity_every: int,
    scenario: str = "normal",
) -> list[ReplayEvent]:
    """Generate events with independent sensor and producer clocks."""
    if min(ticks, event_interval_seconds, send_interval_seconds, activity_every) <= 0:
        raise ValueError("ticks, intervals, and activity-every must be greater than 0")
    if scenario not in SCENARIOS:
        raise ValueError(f"unknown scenario {scenario!r}; choose one of {', '.join(SCENARIOS)}")
    if ticks < scenario_min_ticks(scenario):
        raise ValueError(f"scenario {scenario!r} needs at least {scenario_min_ticks(scenario)} ticks")
    anomalies = SCENARIOS[scenario]

    rng = random.Random(seed)
    events: list[ReplayEvent] = []
    for tick in range(ticks):
        event_time = event_start + timedelta(seconds=tick * event_interval_seconds)
        send_time = send_start + timedelta(seconds=tick * send_interval_seconds)
        events.extend(weather_event(farm, event_time, rng, tick, send_time) for farm in FARMS)
        events.extend(
            soil_event(block, event_time, rng, tick, send_time, moisture_override(anomalies, block, tick))
            for block in BLOCKS
        )
        if tick % activity_every == 0:
            block = BLOCKS[(tick // activity_every) % len(BLOCKS)]
            events.append(activity_event(block, event_time, rng, tick, send_time))

    # All events in the same sensor interval share one send time.  Topic/key
    # make the order deterministic without changing the simulated timestamps.
    events.sort(key=lambda event: (event.send_time or event.event_time, event.topic, event.key))
    return events


def publish_events(events: Iterable[ReplayEvent], producer: Any, speed: float, max_events: int | None) -> int:
    """Send events, using send_time for generated data and event_time for replay data."""
    previous_schedule: datetime | None = None
    published = 0
    for event in events:
        if max_events is not None and published >= max_events:
            break

        schedule_time = event.send_time or event.event_time
        if previous_schedule is not None:
            delay = (schedule_time - previous_schedule).total_seconds() / speed
            if delay > 0:
                time.sleep(delay)

        payload = dict(event.payload)
        # send_time schedules replay; sent_at records the actual producer clock.
        payload["sent_at"] = datetime.now(VN_TIMEZONE).isoformat(timespec="milliseconds")
        future = producer.send(
            event.topic,
            key=event.key,
            value=payload,
            headers=[("schema_version", str(payload["schema_version"]).encode("utf-8"))],
        )
        metadata = future.get(timeout=30)
        published += 1
        previous_schedule = schedule_time
        print(
            f"[{published}] {event.topic} key={event.key} "
            f"partition={metadata.partition} offset={metadata.offset} "
            f"event_time={event.event_time.isoformat()} sent_at={payload['sent_at']}",
            flush=True,
        )

    producer.flush()
    return published


def write_generated_events(events: Iterable[ReplayEvent], output_dir: Path) -> None:
    """Write deterministic generated payloads as JSONL contract fixtures."""
    output_dir.mkdir(parents=True, exist_ok=True)
    handles: dict[str, Any] = {}
    try:
        for topic, filename, _, _ in INPUTS:
            handles[topic] = (output_dir / filename).open("w", encoding="utf-8")
        for event in events:
            payload = dict(event.payload)
            if event.send_time is not None:
                payload["sent_at"] = event.send_time.isoformat(timespec="seconds")
            handles[event.topic].write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n")
    finally:
        for handle in handles.values():
            handle.close()


def write_ground_truth(scenario: str, event_start: datetime, event_interval_seconds: int, output_dir: Path) -> None:
    """Record which anomalies a scenario injected, in event time."""
    output_dir.mkdir(parents=True, exist_ok=True)
    interval = timedelta(seconds=event_interval_seconds)
    anomalies = [
        {
            "block_id": anomaly.block_id,
            "expected_alert_type": anomaly.alert_type,
            "moisture_level_pct": anomaly.moisture_level,
            "first_event_time": (event_start + anomaly.first_tick * interval).isoformat(timespec="seconds"),
            "last_event_time": (event_start + anomaly.last_tick * interval).isoformat(timespec="seconds"),
        }
        for anomaly in SCENARIOS[scenario]
    ]
    document = {"scenario": scenario, "event_start": event_start.isoformat(timespec="seconds"), "anomalies": anomalies}
    (output_dir / "ground-truth.json").write_text(json.dumps(document, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("generate", "replay"), default="generate")
    parser.add_argument("--bootstrap-server", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    parser.add_argument("--data-dir", type=Path, default=Path("data/sample"))
    parser.add_argument("--speed", type=float, default=float(os.getenv("REPLAY_SPEED", "1")))
    parser.add_argument("--max-events", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--ticks", type=int, default=10, help="Number of simulated sensor intervals")
    parser.add_argument("--event-interval-seconds", type=int, default=900, help="Sensor event interval; default 15 minutes")
    parser.add_argument("--send-interval-seconds", type=int, default=15, help="Simulated send interval; default 15 seconds")
    parser.add_argument("--activity-every", type=int, default=4, help="Generate one activity every N intervals")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for repeatable values")
    parser.add_argument("--start-at", default=None, help="Event start time, ISO-8601 with timezone")
    parser.add_argument("--send-start-at", default=None, help="Simulated producer start time, ISO-8601 with timezone")
    parser.add_argument("--write-dir", type=Path, default=None, help="Write generated JSONL payloads to this directory")
    parser.add_argument(
        "--scenario",
        choices=tuple(SCENARIOS),
        default="normal",
        help="Inject ground-truth anomalies; agronomic-alerts needs >=16 ticks and --start-at inside the season",
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.speed <= 0:
        raise ValueError("--speed must be greater than 0")
    if args.max_events is not None and args.max_events <= 0:
        raise ValueError("--max-events must be greater than 0")

    if args.mode == "generate":
        event_start = parse_timestamp(args.start_at, "--start-at") if args.start_at else datetime.now(VN_TIMEZONE)
        send_start = parse_timestamp(args.send_start_at, "--send-start-at") if args.send_start_at else datetime.now(VN_TIMEZONE)
        events = generate_events(
            event_start=event_start,
            send_start=send_start,
            ticks=args.ticks,
            event_interval_seconds=args.event_interval_seconds,
            send_interval_seconds=args.send_interval_seconds,
            seed=args.seed,
            activity_every=args.activity_every,
            scenario=args.scenario,
        )
    else:
        events = load_events(args.data_dir)

    print(f"Prepared {len(events)} events in {args.mode} mode")
    for topic, _, _, _ in INPUTS:
        print(f"  {topic}: {sum(event.topic == topic for event in events)}")
    if args.write_dir is not None:
        write_generated_events(events, args.write_dir)
        if args.mode == "generate" and args.scenario != "normal":
            write_ground_truth(args.scenario, event_start, args.event_interval_seconds, args.write_dir)
        print(f"Wrote generated fixtures to {args.write_dir}")
    if args.dry_run:
        return 0

    try:
        from kafka import KafkaProducer
    except ImportError as exc:
        raise RuntimeError(
            "Missing dependency 'kafka-python'. Install it with: "
            "python -m pip install -r services/replayer/requirements.txt"
        ) from exc

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_server,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        acks="all",
        retries=5,
    )
    try:
        published = publish_events(events, producer, args.speed, args.max_events)
    finally:
        producer.close()
    print(f"Published {published} events to Kafka at {args.bootstrap_server}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (FileNotFoundError, ValueError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
