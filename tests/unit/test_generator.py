"""Deterministic contract checks for the synthetic Kafka producer."""

from __future__ import annotations

import json
import sys
import tempfile
from dataclasses import replace
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "services" / "replayer"))

from generator import MqttSettings, MqttSink, generate_events, publish_events  # noqa: E402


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
    check_mqtt_sink(first)
    print("Generator contract tests passed")


class FakeGateway:
    """Stands in for the paho client: records what would be published."""

    def __init__(self, client_id, endpoint, port, ca_file, cert_file, key_file, timeout):
        self.client_id = client_id
        self.cert_file = cert_file
        self.published = []
        self.closed = False

    def publish_qos1(self, topic, body):
        self.published.append((topic, json.loads(body)))

    def close(self):
        self.closed = True


def mqtt_settings(cert_dir, client_farm=None):
    return MqttSettings(
        endpoint="example-ats.iot.ap-southeast-1.amazonaws.com", port=8883, cert_dir=cert_dir,
        topic_prefix="agristream", ca_file="AmazonRootCA1.pem", cert_template="{farm_id}.cert.pem",
        key_template="{farm_id}.private.key", client_farm=client_farm, timeout_seconds=1.0,
    )


def check_mqtt_sink(events) -> None:
    farms = {event.payload["farm_id"] for event in events}
    with tempfile.TemporaryDirectory() as tmp:
        cert_dir = Path(tmp)
        # Missing credentials are reported before any connection is attempted.
        try:
            MqttSink(mqtt_settings(cert_dir), client_factory=FakeGateway).check_credentials(farms)
            raise AssertionError("missing certificate files were not detected")
        except FileNotFoundError as exc:
            assert "DT-TMU-01.cert.pem" in str(exc)
        for name in ["AmazonRootCA1.pem"] + [f"{farm}.{suffix}" for farm in farms for suffix in ("cert.pem", "private.key")]:
            (cert_dir / name).write_text("test", encoding="utf-8")

        sink = MqttSink(mqtt_settings(cert_dir), client_factory=FakeGateway)
        sink.check_credentials(farms)
        published = publish_events(events, sink, speed=1_000_000, max_events=None)
        sink.close()
        assert published == len(events)
        # One gateway (client ID = thing name = farm id) per farm, each publishing only its own farm topics.
        assert set(sink.clients) == farms
        for farm, gateway in sink.clients.items():
            assert gateway.closed and gateway.cert_file.name == f"{farm}.cert.pem"
            for topic, payload in gateway.published:
                prefix, topic_farm, stream = topic.split("/")
                assert (prefix, topic_farm) == ("agristream", farm)
                assert stream in {"soil-readings", "weather-readings", "farm-activities"}
                assert payload["farm_id"] == farm and "sent_at" in payload
        sent = [payload for gateway in sink.clients.values() for _, payload in gateway.published]
        assert {payload["event_id"] for payload in sent} == {event.payload["event_id"] for event in events}

        # E7 helper: every message goes out with DT-TMU-01's identity, including DT-CLA-02 topics.
        spoof = MqttSink(mqtt_settings(cert_dir, client_farm="DT-TMU-01"), client_factory=FakeGateway)
        publish_events(events, spoof, speed=1_000_000, max_events=None)
        assert set(spoof.clients) == {"DT-TMU-01"}
        assert any(topic.startswith("agristream/DT-CLA-02/") for topic, _ in spoof.clients["DT-TMU-01"].published)

    try:
        MqttSink(replace(mqtt_settings(Path(".")), endpoint=""), client_factory=FakeGateway)
        raise AssertionError("empty endpoint was accepted")
    except ValueError:
        pass


if __name__ == "__main__":
    main()
