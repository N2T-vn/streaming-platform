"""Message plan of one run: what each gateway publishes, when, and what must come out of S2.

Payloads come from the project generator (services/replayer/generator.py), so they match the
data contract. Event time follows the wall clock (one tick per 'tick_seconds'), which keeps every
run after the previous one in event time: S2 drops events older than its 2-hour watermark.

Expected outcome per message:
  silver                               valid, exactly one Silver row (duplicates removed)
  silver_flagged                       in Silver with measurement_valid = false
  quarantine:<reason>                  in Quarantine with that reason, not in Silver
  denied                               refused by IoT Core, must not reach Kafka
"""

from __future__ import annotations

import copy
import random
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional

from .scenarios import Scenario

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services" / "replayer"))

import generator  # noqa: E402  (project generator, standard library only at import time)

VN = timezone(timedelta(hours=7))


@dataclass
class Message:
    at: float  # seconds after the run start
    via: str  # farm whose gateway connection publishes it
    topic: str  # Kafka topic / stream
    payload: dict
    expect: str
    copy: int = 0  # 0 = original, 1 = QoS 1 style resend of the same event
    topic_farm: Optional[str] = None  # farm in the MQTT topic when it differs from the gateway (probe)

    @property
    def event_id(self) -> str:
        return self.payload.get("event_id", "")

    def mqtt_topic(self, prefix: str = "agristream") -> str:
        return f"{prefix}/{self.topic_farm or self.via}/{self.topic}"


def _tick_events(tick: int, event_time: datetime, rng: random.Random, activity_every: int):
    send_time = event_time
    events = [generator.weather_event(farm, event_time, rng, tick, send_time) for farm in generator.FARMS]
    events += [generator.soil_event(block, event_time, rng, tick, send_time) for block in generator.BLOCKS]
    if tick % activity_every == 0:
        block = generator.BLOCKS[(tick // activity_every) % len(generator.BLOCKS)]
        events.append(generator.activity_event(block, event_time, rng, tick, send_time))
    return events


def build_plan(scenario: Scenario, seed: int, start: Optional[datetime] = None, activity_every: int = 8) -> List[Message]:
    """All messages of the run, sorted by send offset."""
    rng = random.Random(seed)
    mix = random.Random(seed + 1)
    start = (start or datetime.now(VN)).astimezone(VN).replace(microsecond=0)
    per_tick = len(generator.FARMS) + len(generator.BLOCKS) + 1.0 / activity_every
    tick_seconds = per_tick / scenario.rate
    total = int(scenario.rate * scenario.duration)
    farms = list(generator.FARMS)

    messages: List[Message] = []
    tick = 0
    while len(messages) < total:
        offset = tick * tick_seconds
        events = _tick_events(tick, start + timedelta(seconds=offset), rng, activity_every)
        step = tick_seconds / len(events)
        for index, event in enumerate(events):
            if len(messages) >= total:
                break
            payload = copy.deepcopy(event.payload)
            farm = payload["farm_id"]
            message = Message(at=offset + index * step, via=farm, topic=event.topic, payload=payload, expect="silver")
            roll = mix.uniform(0, 100)
            if roll < scenario.out_of_range_pct:
                if event.topic == "soil-readings":
                    payload["soil_moisture_pct"] = 150.0
                    message.expect = "silver_flagged"
            elif roll < scenario.out_of_range_pct + scenario.bad_schema_pct:
                payload["schema_version"] = "9.9"
                message.expect = "quarantine:unsupported_schema_version"
            elif roll < scenario.out_of_range_pct + scenario.bad_schema_pct + scenario.mismatch_pct:
                # Published by the other farm's gateway on its own topic: allowed by the IoT Policy,
                # but ingest_client_id (that gateway) differs from farm_id in the payload.
                message.via = next(other for other in farms if other != farm)
                message.expect = "quarantine:ingest_client_mismatch"
            messages.append(message)
            if mix.uniform(0, 100) < scenario.duplicate_pct:
                messages.append(Message(at=message.at + mix.uniform(0.5, 3.0), via=message.via, topic=message.topic,
                                        payload=copy.deepcopy(payload), expect=message.expect, copy=1))
        tick += 1
    messages.sort(key=lambda item: item.at)
    return messages


def probe_message(seed: int, via: str, target_farm: str) -> Message:
    """A soil reading of target_farm published by via's gateway on target_farm's topic (must be denied)."""
    rng = random.Random(seed + 2)
    block = next(block for block in generator.BLOCKS if block.startswith(target_farm))
    event = generator.soil_event(block, datetime.now(VN).replace(microsecond=0), rng, 0, datetime.now(VN))
    return Message(at=0.0, via=via, topic=event.topic, payload=dict(event.payload), expect="denied",
                   topic_farm=target_farm)


def expected_counts(messages: List[Message]) -> Dict[str, int]:
    """Unique events per expected outcome."""
    seen: Dict[str, str] = {}
    for message in messages:
        seen.setdefault(message.event_id, message.expect)
    counts: Dict[str, int] = {}
    for expect in seen.values():
        counts[expect] = counts.get(expect, 0) + 1
    return counts
