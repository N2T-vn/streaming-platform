"""Publish a message plan as the farm gateways, with per-second statistics and optional faults."""

from __future__ import annotations

import csv
import json
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from .events import VN, Message
from .mqtt import Gateway, MqttError

TOPIC_PREFIX = "agristream"


def percentile(values: List[float], pct: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round(pct / 100 * (len(ordered) - 1)))))
    return ordered[index]


class Stats:
    """Counters per elapsed second, thread-safe (acks arrive on the MQTT network threads)."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.seconds: Dict[int, Dict[str, Any]] = {}
        self.start = time.monotonic()
        self.ack_latencies: List[float] = []

    def _row(self, second: int) -> Dict[str, Any]:
        return self.seconds.setdefault(second, {"sent": 0, "acked": 0, "errors": 0, "lat": []})

    def sent(self) -> None:
        with self.lock:
            self._row(int(time.monotonic() - self.start))["sent"] += 1

    def error(self) -> None:
        with self.lock:
            self._row(int(time.monotonic() - self.start))["errors"] += 1

    def acked(self, latency: float) -> None:
        with self.lock:
            row = self._row(int(time.monotonic() - self.start))
            row["acked"] += 1
            row["lat"].append(latency)
            self.ack_latencies.append(latency)

    def write_csv(self, path: Path) -> None:
        with self.lock, path.open("w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["second", "sent", "acked", "errors", "ack_p50_ms", "ack_p95_ms", "ack_max_ms"])
            for second in range(0, max(self.seconds, default=-1) + 1):
                row = self.seconds.get(second, {"sent": 0, "acked": 0, "errors": 0, "lat": []})
                lat = row["lat"]
                fmt = lambda v: "" if v is None else round(v * 1000, 1)  # noqa: E731
                writer.writerow([second, row["sent"], row["acked"], row["errors"], fmt(percentile(lat, 50)),
                                 fmt(percentile(lat, 95)), fmt(max(lat) if lat else None)])


class Publisher:
    """One Gateway per farm; reconnects once if IoT Core closes a connection during the run."""

    def __init__(self, endpoint: str, cert_dir: str, farms: List[str], stats: Stats, window: int = 50,
                 gateway_factory: Callable[..., Gateway] = Gateway, port: int = 8883):
        self.endpoint, self.cert_dir, self.port = endpoint, cert_dir, port
        self.stats = stats
        self.window = window
        self.factory = gateway_factory
        self.acked: Dict[int, float] = {}  # plan index -> ack latency
        self.reconnects = 0
        self.gateways: Dict[str, Gateway] = {farm: self._connect(farm) for farm in farms}

    def _files(self, identity: str):
        base = Path(self.cert_dir)
        return str(base / "AmazonRootCA1.pem"), str(base / f"{identity}.cert.pem"), str(base / f"{identity}.private.key")

    def _connect(self, farm: str, client_id: Optional[str] = None) -> Gateway:
        ca, cert, key = self._files(farm)
        return self.factory(client_id=client_id or farm, host=self.endpoint, port=self.port, ca_file=ca, cert_file=cert,
                            key_file=key, window=self.window, on_ack=self._on_ack)

    def _on_ack(self, tag: object, latency: float) -> None:
        if isinstance(tag, int):
            self.acked[tag] = latency
        self.stats.acked(latency)

    def publish(self, index: int, message: Message) -> bool:
        payload = dict(message.payload)
        payload["sent_at"] = datetime.now(VN).isoformat(timespec="milliseconds")
        message.payload["sent_at"] = payload["sent_at"]
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        for attempt in (1, 2):
            gateway = self.gateways[message.via]
            try:
                gateway.publish(message.mqtt_topic(TOPIC_PREFIX), body, tag=index)
                self.stats.sent()
                return True
            except MqttError:
                if attempt == 2:
                    break
                try:
                    gateway.close()
                    self.gateways[message.via] = self._connect(message.via)
                    self.reconnects += 1
                except (MqttError, OSError):
                    break
        self.stats.error()
        return False

    def close(self, drain_seconds: float = 15.0) -> int:
        """Wait for outstanding PUBACKs, then disconnect; return the number never acknowledged."""
        left = sum(gateway.drain(drain_seconds) for gateway in self.gateways.values())
        for gateway in self.gateways.values():
            gateway.close()
        return left


def publish_plan(plan: List[Message], publisher: Publisher, on_progress: Optional[Callable[[int, float], None]] = None) -> Dict[str, Any]:
    """Send each message at its offset; returns timing facts. Late messages are sent at once."""
    started = time.monotonic()
    started_at = datetime.now(timezone.utc)
    lag_max = 0.0
    failed = 0
    for index, message in enumerate(plan):
        delay = message.at - (time.monotonic() - started)
        if delay > 0:
            time.sleep(delay)
        else:
            lag_max = max(lag_max, -delay)
        if not publisher.publish(index, message):
            failed += 1
        if on_progress and index % 500 == 0:
            on_progress(index, time.monotonic() - started)
    elapsed = time.monotonic() - started
    return {"started_at": started_at.isoformat(), "publish_seconds": round(elapsed, 3),
            "ended_at": (started_at + timedelta(seconds=elapsed)).isoformat(),
            "schedule_lag_max_s": round(lag_max, 3), "publish_failed": failed}


def security_probes(endpoint: str, cert_dir: str, farms: List[str], probe: Message, factory: Callable[..., Gateway] = Gateway,
                    port: int = 8883) -> Dict[str, Any]:
    """Run after the main gateways disconnected (one connection per client ID at a time).

    1. farms[0]'s gateway publishes to farms[1]'s topic: the IoT Policy must refuse (no PUBACK,
       connection closed);
    2. farms[0]'s certificate connects with a client ID that is not its thing name: refused.
    """
    base = Path(cert_dir)
    ca, cert, key = str(base / "AmazonRootCA1.pem"), str(base / f"{farms[0]}.cert.pem"), str(base / f"{farms[0]}.private.key")
    result: Dict[str, Any] = {}
    acked = threading.Event()
    try:
        gateway = factory(client_id=farms[0], host=endpoint, port=port, ca_file=ca, cert_file=cert, key_file=key,
                          on_ack=lambda tag, latency: acked.set())
        payload = dict(probe.payload)
        payload["sent_at"] = datetime.now(VN).isoformat(timespec="milliseconds")
        probe.payload["sent_at"] = payload["sent_at"]
        try:
            gateway.publish(probe.mqtt_topic(TOPIC_PREFIX), json.dumps(payload).encode("utf-8"), tag="probe")
            gateway.drain(8.0)
        except MqttError:
            pass
        result["cross_farm_publish"] = "ACCEPTED (policy too broad)" if acked.is_set() else "denied"
        result["cross_farm_topic"] = probe.mqtt_topic(TOPIC_PREFIX)
        result["cross_farm_connection_closed"] = gateway.closed.is_set()
        gateway.close()
    except MqttError as error:
        result["cross_farm_publish"] = f"connect failed: {error}"
    try:
        intruder = factory(client_id=f"{farms[0]}-intruder", host=endpoint, port=port, ca_file=ca, cert_file=cert, key_file=key)
        result["foreign_client_id"] = "ACCEPTED (policy too broad)"
        intruder.close()
    except MqttError as error:
        result["foreign_client_id"] = "refused"
        result["foreign_client_id_detail"] = str(error)
    return result


class Faults(threading.Thread):
    """Inject the scenario's fault at its offset (seconds from the publish start)."""

    def __init__(self, fault, dep, aws, started: float):
        super().__init__(daemon=True, name="fault")
        self.fault, self.dep, self.aws, self.started = fault, dep, aws, started
        self.log: List[Dict[str, Any]] = []

    def _at(self, offset: float) -> None:
        delay = offset - (time.monotonic() - self.started)
        if delay > 0:
            time.sleep(delay)

    def _record(self, action: str, **extra: Any) -> None:
        self.log.append({"action": action, "at": datetime.now(timezone.utc).isoformat(),
                         "offset_s": round(time.monotonic() - self.started, 1), **extra})

    def run(self) -> None:
        name, start, length = self.fault
        try:
            if name == "stop-s1":
                self._at(start)
                result = self.aws.run_shell(self.dep.spark_instance_id, ["/usr/local/bin/agristream-compose stop s1-bronze"], 120)
                self._record("stop s1-bronze", status=result["status"])
                self._at(start + length)
                result = self.aws.run_shell(self.dep.spark_instance_id, ["/usr/local/bin/agristream-compose start s1-bronze"], 120)
                self._record("start s1-bronze", status=result["status"])
            elif name == "restart-broker":
                self._at(start)
                if self.dep.architecture == "msk":
                    kafka = self.aws.client("kafka")
                    kafka.reboot_broker(ClusterArn=self.dep.msk_cluster_arn, BrokerIds=["1"])
                    self._record("reboot MSK broker 1")
                    while True:  # REBOOTING_BROKER -> ACTIVE
                        time.sleep(15)
                        state = kafka.describe_cluster_v2(ClusterArn=self.dep.msk_cluster_arn)["ClusterInfo"]["State"]
                        if state == "ACTIVE":
                            self._record("MSK cluster ACTIVE again")
                            break
                else:
                    result = self.aws.run_shell(self.dep.kafka_instance_id, [
                        "systemctl restart kafka",
                        "for i in $(seq 1 60); do /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server $(hostname -I | awk '{print $1}'):9092 >/dev/null 2>&1 && break; sleep 2; done",
                    ], 240)
                    self._record("systemctl restart kafka (single broker)", status=result["status"])
                    self._record("Kafka answering again")
        except Exception as error:  # noqa: BLE001 - a failed fault must not kill the run
            self._record("fault failed", error=str(error))


class DockerSampler(threading.Thread):
    """Every `every` seconds: `docker stats` of the Spark EC2 containers (CPU %, memory) via SSM."""

    def __init__(self, dep, aws, every: int = 30):
        super().__init__(daemon=True, name="docker-stats")
        self.dep, self.aws, self.every = dep, aws, every
        self.rows: List[Dict[str, Any]] = []
        self.stop = threading.Event()

    def run(self) -> None:
        while not self.stop.is_set():
            at = datetime.now(timezone.utc).isoformat()
            try:
                result = self.aws.run_shell(self.dep.spark_instance_id,
                                            ["docker stats --no-stream --format '{{json .}}'"], 60)
                for line in result["stdout"].splitlines():
                    line = line.strip()
                    if not line.startswith("{"):
                        continue
                    item = json.loads(line)
                    self.rows.append({"at": at, "container": item.get("Name", ""),
                                      "cpu_pct": _number(item.get("CPUPerc")), "mem_pct": _number(item.get("MemPerc")),
                                      "mem_usage": item.get("MemUsage", "")})
            except Exception:  # noqa: BLE001 - sampling must not stop the run
                pass
            self.stop.wait(self.every)

    def write_csv(self, path: Path) -> None:
        with path.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=["at", "container", "cpu_pct", "mem_pct", "mem_usage"])
            writer.writeheader()
            writer.writerows(self.rows)

    def peaks(self) -> Dict[str, Dict[str, float]]:
        out: Dict[str, Dict[str, float]] = {}
        for row in self.rows:
            name = row["container"].replace("streaming-", "").rsplit("-", 1)[0]
            entry = out.setdefault(name, {"cpu_pct_max": 0.0, "mem_pct_max": 0.0})
            entry["cpu_pct_max"] = max(entry["cpu_pct_max"], row["cpu_pct"] or 0.0)
            entry["mem_pct_max"] = max(entry["mem_pct_max"], row["mem_pct"] or 0.0)
        return out


def _number(text: Any) -> Optional[float]:
    try:
        return float(str(text).strip().rstrip("%"))
    except ValueError:
        return None
