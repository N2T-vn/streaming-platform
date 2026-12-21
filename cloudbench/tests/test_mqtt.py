import json
import time
from pathlib import Path

import pytest

from cloudbench.events import build_plan, probe_message
from cloudbench.mqtt import Gateway, MqttError, encode_length, split_packets
from cloudbench.runner import Publisher, Stats, publish_plan, security_probes
from cloudbench.scenarios import Scenario

FARMS = ["DT-TMU-01", "DT-CLA-02"]


def test_remaining_length_round_trip():
    for length in (0, 1, 127, 128, 16383, 16384, 2_097_151, 2_097_152):
        packet = bytearray(bytes([0x30]) + encode_length(length) + bytes(length))
        packets = split_packets(packet)
        assert len(packets) == 1 and len(packets[0][1]) == length and not packet


def test_split_packets_waits_for_complete_packets():
    buffer = bytearray(bytes([0x40, 0x02, 0x00]))
    assert split_packets(buffer) == [] and len(buffer) == 3
    buffer.extend(bytes([0x07, 0x40, 0x02, 0x00, 0x08]))
    assert [body for _, body in split_packets(buffer)] == [b"\x00\x07", b"\x00\x08"]


def gateway(pki, iot, client_id, farm=None, **kwargs):
    farm = farm or client_id
    base = Path(pki["dir"])
    return Gateway(client_id, "localhost", iot.port, pki["ca"], str(base / f"{farm}.cert.pem"),
                   str(base / f"{farm}.private.key"), **kwargs)


def test_publish_qos1_and_acks(pki, iot):
    acks = []
    gw = gateway(pki, iot, "DT-TMU-01", window=5, on_ack=lambda tag, latency: acks.append((tag, latency)))
    for index in range(40):
        gw.publish("agristream/DT-TMU-01/soil-readings", json.dumps({"event_id": str(index)}).encode(), tag=index)
    assert gw.drain(5) == 0
    gw.close()
    assert sorted(tag for tag, _ in acks) == list(range(40))
    assert all(latency >= 0 for _, latency in acks)
    assert len(iot.received["soil-readings"]) == 40
    assert iot.received["soil-readings"][0]["ingest_client_id"] == "DT-TMU-01"


def test_policy_denial_closes_connection(pki, iot):
    acks = []
    gw = gateway(pki, iot, "DT-TMU-01", on_ack=lambda tag, latency: acks.append(tag))
    gw.publish("agristream/DT-CLA-02/soil-readings", b'{"event_id":"x"}', tag="probe")
    assert gw.drain(3) == 1
    assert gw.closed.is_set() and not acks
    with pytest.raises(MqttError):
        gw.publish("agristream/DT-TMU-01/soil-readings", b"{}")
    gw.close()


def test_foreign_client_id_is_refused(pki, iot):
    with pytest.raises(MqttError):
        gateway(pki, iot, "intruder", farm="DT-TMU-01")


def test_publish_plan_with_two_gateways(pki, iot):
    scenario = Scenario("t", "test", rate=200, duration=1, duplicate_pct=10, mismatch_pct=5)
    plan = build_plan(scenario, seed=3)
    stats = Stats()
    publisher = Publisher("localhost", pki["dir"], FARMS, stats, port=iot.port)
    timing = publish_plan(plan, publisher)
    assert publisher.close(5) == 0
    assert timing["publish_failed"] == 0
    assert len(publisher.acked) == len(plan) == iot.publishes
    mismatched = [m for m in plan if m.expect == "quarantine:ingest_client_mismatch"]
    assert all(m.via != m.payload["farm_id"] for m in mismatched)
    received = [p for items in iot.received.values() for p in items]
    assert all("sent_at" in p for p in received)


def test_security_probes(pki, iot):
    probe = probe_message(5, "DT-TMU-01", "DT-CLA-02")
    result = security_probes("localhost", pki["dir"], FARMS, probe, port=iot.port)
    assert result["cross_farm_publish"] == "denied"
    assert result["foreign_client_id"] == "refused"
    assert iot.denied == ["agristream/DT-CLA-02/soil-readings"]


def test_stats_csv(tmp_path):
    stats = Stats()
    stats.sent()
    stats.acked(0.012)
    stats.error()
    stats.write_csv(tmp_path / "s.csv")
    lines = (tmp_path / "s.csv").read_text().splitlines()
    assert lines[0].startswith("second,sent,acked") and lines[1] == "0,1,1,1,12.0,12.0,12.0"
