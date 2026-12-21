"""Live data: a Kafka consumer thread feeding an in-memory hub that pushes to SSE clients.

The consumer reads the three input topics (the raw stream, before S2 validates
it). Before anything reaches a browser, each message goes through the same
structural checks as S2 (rejection_reason): schema version, event ID, a farm
known to the registry, a block/node/station that belongs to that farm, and the
gateway identity added by the IoT Rule (ingest_client_id must equal farm_id).
A message that fails is counted and dropped, so a gateway cannot put data on
another farm's page. The hub keeps the latest reading of each block and weather
station, drops duplicates by topic:farm_id:event_id (MQTT QoS 1 may deliver
twice) and forwards every new event to the browsers connected to /api/stream.
Out-of-range values are shown with a flag, as S2 keeps them in Silver with
measurement_valid = false. It never writes anywhere: the lakehouse on S3 stays
the source of truth, written only by Spark.
"""

from __future__ import annotations

import asyncio
import json
import logging
import socket
import threading
import time
from collections import Counter, OrderedDict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from .reference import farm_of

log = logging.getLogger("agristream.live")

# Expected ranges from docs/data-contract.md; outside → flagged, still shown.
RANGES = {
    "soil_moisture_pct": (0, 100),
    "soil_temp_c": (5, 60),
    "soil_ec_ds_m": (0, 10),
    "battery_v": (2.8, 4.2),
    "rssi_dbm": (-140, -30),
    "air_temp_c": (-10, 60),
    "air_rh_pct": (0, 100),
    "rain_mm": (0, 200),
    "wind_speed_ms": (0, 80),
    "solar_rad_wm2": (0, 1500),
}
SOIL_FIELDS = ("soil_moisture_pct", "soil_temp_c", "soil_ec_ds_m", "battery_v", "rssi_dbm")
WEATHER_FIELDS = ("air_temp_c", "air_rh_pct", "rain_mm", "wind_speed_ms", "solar_rad_wm2")
TIME_FIELD = {"soil-readings": "measured_at", "weather-readings": "observed_at", "farm-activities": "performed_at"}


SCHEMA_VERSION = "1.0"


@dataclass(frozen=True)
class Registry:
    """Trusted catalogue of farms, blocks, nodes and stations (data/reference), as used by S2."""

    stations: dict[str, str] = field(default_factory=dict)  # farm_id -> station_id
    blocks: dict[str, tuple[str, str]] = field(default_factory=dict)  # block_id -> (farm_id, node_id)

    @classmethod
    def from_reference(cls, reference: Any) -> "Registry":
        stations = {farm.farm_id: farm.station_id for farm in reference.farms.values()}
        blocks = {block.block_id: (block.farm_id, block.node_id)
                  for farm in reference.farms.values() for block in farm.blocks.values()}
        return cls(stations=stations, blocks=blocks)


def rejection_reason(topic: str, payload: dict, registry: Registry | None) -> str | None:
    """Why a raw message must not be shown, mirroring S2's structural_error; None if it may be."""
    farm_id = payload.get("farm_id")
    if payload.get("schema_version") != SCHEMA_VERSION:
        return "unsupported_schema_version"
    if not payload.get("event_id"):
        return "missing_event_id"
    if not isinstance(farm_id, str) or not farm_id:
        return "missing_farm_id"
    if registry is not None and farm_id not in registry.stations:
        return "unrecognized_farm"
    client = payload.get("ingest_client_id")
    if client is not None and client != farm_id:
        return "ingest_client_mismatch"  # a gateway publishing data that claims another farm
    if _parse_time(payload.get(TIME_FIELD[topic])) is None:
        return "missing_or_invalid_event_time"
    if registry is not None:
        block = registry.blocks.get(payload.get("block_id"))
        if topic in ("soil-readings", "farm-activities") and (block is None or block[0] != farm_id):
            return "unrecognized_block_or_farm"
        if topic == "soil-readings" and payload.get("node_id") != block[1]:
            return "unrecognized_node"
        if topic == "weather-readings" and payload.get("station_id") != registry.stations[farm_id]:
            return "unrecognized_station"
    return None


def _parse_time(value: Any) -> float | None:
    """Epoch seconds of an ISO-8601 string (with timezone), else None."""
    if not isinstance(value, str) or not value:
        return None
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is None:
        return None
    return moment.timestamp()


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def normalize(topic: str, payload: dict, kafka_key: str | None, kafka_time_ms: int | None,
              received_at: float) -> dict | None:
    """Turn one raw Kafka message into the event shape the browser receives."""
    if topic not in TIME_FIELD or not isinstance(payload, dict):
        return None
    farm_id = farm_of(payload.get("farm_id"), payload.get("block_id"), kafka_key)
    event_time = _parse_time(payload.get(TIME_FIELD[topic]))
    sent_at = _parse_time(payload.get("sent_at"))
    iot_ms = _number(payload.get("iot_received_at_ms"))
    event: dict[str, Any] = {
        "topic": topic,
        "event_id": payload.get("event_id"),
        "farm_id": farm_id,
        "block_id": payload.get("block_id"),
        "event_time": event_time,
        "sent_at": sent_at,
        "iot_received_at": iot_ms / 1000 if iot_ms else None,
        "kafka_time": kafka_time_ms / 1000 if kafka_time_ms else None,
        "received_at": received_at,
        "gateway": payload.get("ingest_client_id"),
        "values": {},
        "flags": [],
    }
    fields = SOIL_FIELDS if topic == "soil-readings" else WEATHER_FIELDS if topic == "weather-readings" else ()
    for name in fields:
        value = _number(payload.get(name))
        event["values"][name] = value
        low, high = RANGES[name]
        if value is None:
            event["flags"].append(f"{name}: thiếu")
        elif not low <= value <= high:
            event["flags"].append(f"{name}: ngoài khoảng {low}–{high}")
    if topic == "farm-activities":
        details = payload.get("details") if isinstance(payload.get("details"), dict) else {}
        event["values"] = {
            "activity_type": payload.get("activity_type"),
            "details": {k: v for k, v in details.items() if not isinstance(v, (list, dict))},
            "recorded_at": _parse_time(payload.get("recorded_at")),
        }
    if event_time is None:
        event["flags"].append("thời gian sự kiện không hợp lệ")
    if not event["event_id"]:
        event["flags"].append("thiếu event_id")
    event["valid"] = not event["flags"]
    # End-to-end: producer clock → this backend. Different clocks, so small negatives are skew.
    event["latency_s"] = round(received_at - sent_at, 3) if sent_at else None
    return event


class LiveHub:
    """Thread-safe store of the latest live readings plus the SSE subscriber list."""

    def __init__(self, live_window_seconds: int = 1800, idle_seconds: int = 120,
                 clock: Callable[[], float] = time.time, registry: Registry | None = None):
        self.registry = registry
        self.live_window = live_window_seconds
        self.idle_seconds = idle_seconds
        self.clock = clock
        self._lock = threading.Lock()
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._soil: dict[str, tuple[dict, dict | None]] = {}
        self._weather: dict[str, tuple[dict, dict | None]] = {}
        self._recent: deque[dict] = deque(maxlen=500)
        self._arrivals: deque[tuple[float, str, str | None]] = deque(maxlen=100_000)
        self._subscribers: list[tuple[asyncio.AbstractEventLoop, asyncio.Queue, str | None]] = []
        self.counters = {"received": 0, "duplicates": 0, "flagged": 0, "unparsed": 0, "rejected": 0}
        self.rejections: Counter[str] = Counter()
        self.last_message_at: float | None = None
        self.state = "disabled"
        self.detail = "Kafka consumer chưa chạy"

    # -- ingestion (consumer thread) -------------------------------------------------

    def set_state(self, state: str, detail: str = "") -> None:
        with self._lock:
            self.state, self.detail = state, detail
        self._broadcast({"kind": "status", **self.status()})

    def ingest_raw(self, topic: str, raw: bytes | str | None, key: bytes | str | None,
                   kafka_time_ms: int | None) -> dict | None:
        now = self.clock()
        try:
            text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
            payload = json.loads(text) if text else None
        except (UnicodeDecodeError, json.JSONDecodeError):
            payload = None
        key_text = key.decode("utf-8", "replace") if isinstance(key, bytes) else key
        if isinstance(payload, dict) and topic in TIME_FIELD:
            reason = rejection_reason(topic, payload, self.registry)
            if reason is not None:
                with self._lock:
                    self.counters["rejected"] += 1
                    self.rejections[reason] += 1
                    self.last_message_at = now
                return None
        event = normalize(topic, payload, key_text, kafka_time_ms, now) if isinstance(payload, dict) else None
        if event is None:
            with self._lock:
                self.counters["unparsed"] += 1
                self.last_message_at = now
            return None
        return self.ingest(event)

    def ingest(self, event: dict) -> dict | None:
        """Store one normalized event; None if it is a duplicate."""
        with self._lock:
            event_id = event.get("event_id")
            if event_id:
                dedup_key = f"{event['topic']}:{event['farm_id']}:{event_id}"
                if dedup_key in self._seen:
                    self.counters["duplicates"] += 1
                    return None
                self._seen[dedup_key] = None
                if len(self._seen) > 50_000:
                    self._seen.popitem(last=False)
            self.counters["received"] += 1
            if not event["valid"]:
                self.counters["flagged"] += 1
            self.last_message_at = event["received_at"]
            self._arrivals.append((event["received_at"], event["topic"], event["farm_id"]))
            self._recent.append(event)
            if event["topic"] == "soil-readings" and event.get("block_id"):
                self._keep_latest(self._soil, event["block_id"], event)
            elif event["topic"] == "weather-readings" and event.get("farm_id"):
                self._keep_latest(self._weather, event["farm_id"], event)
        self._broadcast({"kind": "event", "event": event})
        return event

    @staticmethod
    def _keep_latest(store: dict, key: str, event: dict) -> None:
        """Latest by event time (a late message does not replace a newer reading)."""
        current = store.get(key)
        if current is None:
            store[key] = (event, None)
            return
        latest, _ = current
        if (event.get("event_time") or 0) >= (latest.get("event_time") or 0):
            store[key] = (event, latest)

    # -- subscribers (asyncio side) ---------------------------------------------------

    def subscribe(self, loop: asyncio.AbstractEventLoop, farm_id: str | None) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
        with self._lock:
            self._subscribers.append((loop, queue, farm_id))
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        with self._lock:
            self._subscribers = [item for item in self._subscribers if item[1] is not queue]

    def _broadcast(self, message: dict) -> None:
        farm = message.get("event", {}).get("farm_id") if message.get("kind") == "event" else None
        with self._lock:
            targets = [(loop, queue) for loop, queue, wanted in self._subscribers
                       if message.get("kind") != "event" or wanted in (None, farm)]
        for loop, queue in targets:
            try:
                loop.call_soon_threadsafe(_offer, queue, message)
            except RuntimeError:  # loop closed: the client is gone
                self.unsubscribe(queue)

    # -- read side --------------------------------------------------------------------

    def status(self) -> dict:
        now = self.clock()
        with self._lock:
            last = self.last_message_at
            recent = [item for item in self._arrivals if item[0] >= now - 60]
            per_topic: dict[str, int] = {}
            for _, topic, _farm in recent:
                per_topic[topic] = per_topic.get(topic, 0) + 1
            receiving = last is not None and now - last <= self.idle_seconds
            return {
                "state": self.state,
                "detail": self.detail,
                "receiving": receiving,
                "last_message_at": last,
                "events_last_60s": len(recent),
                "per_topic_last_60s": per_topic,
                "counters": dict(self.counters),
                "rejections": dict(self.rejections),
                "subscribers": len(self._subscribers),
                "server_time": now,
            }

    def farm_snapshot(self, farm_id: str, recent_limit: int = 40) -> dict:
        """Current live readings of one farm: only readings received within the live window."""
        now = self.clock()
        horizon = now - self.live_window
        with self._lock:
            soil = {
                block_id: {"latest": latest, "previous": previous}
                for block_id, (latest, previous) in self._soil.items()
                if latest["farm_id"] == farm_id and latest["received_at"] >= horizon
            }
            weather_pair = self._weather.get(farm_id)
            weather = None
            if weather_pair and weather_pair[0]["received_at"] >= horizon:
                weather = {"latest": weather_pair[0], "previous": weather_pair[1]}
            events = [event for event in self._recent if event["farm_id"] == farm_id and event["received_at"] >= horizon]
            arrivals = [item for item in self._arrivals if item[2] == farm_id and item[0] >= now - 60]
            latencies = sorted(event["latency_s"] for event in events if event.get("latency_s") is not None)
            last_farm = max((event["received_at"] for event in events), default=None)
        per_topic: dict[str, int] = {}
        for _, topic, _farm in arrivals:
            per_topic[topic] = per_topic.get(topic, 0) + 1
        return {
            "farm_id": farm_id,
            "soil": soil,
            "weather": weather,
            "recent": list(reversed(events[-recent_limit:])),
            "events_last_60s": len(arrivals),
            "per_topic_last_60s": per_topic,
            "last_message_at": last_farm,
            "latency_s": _quantiles(latencies),
            "status": self.status(),
        }


def _offer(queue: asyncio.Queue, message: dict) -> None:
    try:
        queue.put_nowait(message)
    except asyncio.QueueFull:  # slow client: drop rather than block the consumer
        pass


def _quantiles(values: list[float]) -> dict | None:
    if not values:
        return None

    def pick(q: float) -> float:
        return values[min(len(values) - 1, int(round(q * (len(values) - 1))))]

    return {"p50": round(pick(0.5), 3), "p95": round(pick(0.95), 3), "count": len(values)}


# -- Kafka consumer thread ----------------------------------------------------------------


def kafka_security_config(auth: str, region: str) -> dict[str, Any]:
    """kafka-python settings: local Kafka (none) or Amazon MSK (iam on 9098, scram on 9096).

    Same options as services/replayer/generator.py, so both clients behave alike.
    """
    import os

    if auth == "none":
        return {}
    if auth == "scram":
        username = os.getenv("KAFKA_SASL_USERNAME", "")
        password = os.getenv("KAFKA_SASL_PASSWORD", "")
        if not username or not password:
            raise ValueError("KAFKA_AUTH=scram needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")
        return {"security_protocol": "SASL_SSL", "sasl_mechanism": "SCRAM-SHA-512",
                "sasl_plain_username": username, "sasl_plain_password": password}
    if auth == "iam":
        from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

        try:
            from kafka.sasl.oauth import AbstractTokenProvider
        except ImportError:
            try:
                from kafka.oauth.abstract import AbstractTokenProvider
            except ImportError:
                AbstractTokenProvider = object

        class MSKTokenProvider(AbstractTokenProvider):  # type: ignore[misc, valid-type]
            def token(self) -> str:
                token, _expiry_ms = MSKAuthTokenProvider.generate_auth_token(region)
                return token

        return {"security_protocol": "SASL_SSL", "sasl_mechanism": "OAUTHBEARER",
                "sasl_oauth_token_provider": MSKTokenProvider()}
    raise ValueError(f"unknown KAFKA_AUTH {auth!r}")


class KafkaFeed(threading.Thread):
    """Consume the input topics from the newest offset and hand every message to the hub."""

    def __init__(self, hub: LiveHub, bootstrap: str, topics: tuple[str, ...], auth: str, region: str):
        super().__init__(name="kafka-feed", daemon=True)
        self.hub, self.bootstrap, self.topics, self.auth, self.region = hub, bootstrap, topics, auth, region
        self._stopping = threading.Event()

    def stop(self) -> None:
        self._stopping.set()

    def run(self) -> None:
        from kafka import KafkaConsumer

        backoff = 1.0
        while not self._stopping.is_set():
            consumer = None
            try:
                self.hub.set_state("connecting", f"Đang kết nối {self.bootstrap}")
                consumer = KafkaConsumer(
                    *self.topics,
                    bootstrap_servers=self.bootstrap.split(","),
                    # One group per host, offsets never committed: every start reads from
                    # the newest message, and S1's processing is never affected.
                    group_id=f"agristream-web-{socket.gethostname()}",
                    enable_auto_commit=False,
                    auto_offset_reset="latest",
                    client_id="agristream-web",
                    reconnect_backoff_ms=1000,  # MSK t3 brokers allow few new IAM connections/s
                    **kafka_security_config(self.auth, self.region),
                )
                self.hub.set_state("connected", f"Đang nghe {', '.join(self.topics)}")
                backoff = 1.0
                while not self._stopping.is_set():
                    batches = consumer.poll(timeout_ms=1000, max_records=500)
                    for records in batches.values():
                        for record in records:
                            self.hub.ingest_raw(record.topic, record.value, record.key, record.timestamp)
            except Exception as error:  # broker unreachable, auth failure…: retry with backoff
                log.warning("Kafka consumer error: %s", error)
                self.hub.set_state("error", f"{type(error).__name__}: {error}")
                self._stopping.wait(backoff)
                backoff = min(backoff * 2, 30.0)
            finally:
                if consumer is not None:
                    try:
                        consumer.close(autocommit=False)
                    except Exception:  # noqa: BLE001 - closing a broken client
                        pass


def utc_iso(epoch: float | None) -> str | None:
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat() if epoch is not None else None
