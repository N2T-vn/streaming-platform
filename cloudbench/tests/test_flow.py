"""Full replay of `bench run` without AWS: moto for S3/CloudWatch, a fake IoT Core (MQTT over TLS),
stubs for the IoT control plane, EC2 and MSK, and SSM Run Command replaced by a local simulation:
the 'pipeline' turns what the fake IoT Core received into Bronze/Silver/Quarantine Delta tables,
and the real app.bench_verify reads them back."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pandas as pd
import pytest
from deltalake import write_deltalake
from moto import mock_aws

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "services" / "web-api"))

from app.bench_verify import check  # noqa: E402
from app.lakehouse import Lakehouse  # noqa: E402

from cloudbench import bench, report  # noqa: E402
from cloudbench.deploy import Aws, Deployment  # noqa: E402
from cloudbench.scenarios import Scenario  # noqa: E402

FARMS = ["DT-TMU-01", "DT-CLA-02"]
ARN = "arn:aws:iot:ap-southeast-1:123456789012:ruledestination/vpc/x"
RULES = ["agristream_msk_soil_readings", "agristream_msk_weather_readings", "agristream_msk_farm_activities"]


class IotStub:
    def get_topic_rule_destination(self, arn):
        return {"topicRuleDestination": {"status": "ENABLED"}}

    def get_topic_rule(self, ruleName):
        return {"rule": {"ruleDisabled": False, "actions": [{"kafka": {"destinationArn": ARN}}]}}

    def list_topic_rules(self):
        return {"rules": [{"ruleName": name} for name in RULES]}


class KafkaStub:
    def __init__(self):
        self.reboots = 0

    def describe_cluster_v2(self, ClusterArn):
        return {"ClusterInfo": {"State": "ACTIVE", "CreationTime": "2026-12-13T00:00:00Z"}}

    def reboot_broker(self, ClusterArn, BrokerIds):
        self.reboots += 1


class Ec2Stub:
    def describe_instances(self, InstanceIds):
        return {"Reservations": [{"Instances": [{"State": {"Name": "running"}, "LaunchTime": "2026-12-13T00:00:00Z"}]}]}


class FakeAws(Aws):
    """Real moto clients for S3 and CloudWatch; everything that needs the instance is simulated."""

    def __init__(self, iot_broker, lake_dir: Path):
        super().__init__("ap-southeast-1", session=boto3.session.Session(region_name="ap-southeast-1"))
        self.iot_broker = iot_broker
        self.lake_dir = lake_dir
        self.stubs = {"iot": IotStub(), "kafka": KafkaStub(), "ec2": Ec2Stub()}
        self.commands = []

    def client(self, name, region=None):
        return self.stubs.get(name) or super().client(name, region)

    def _pipeline(self) -> None:
        """What S1 + S2 would write for the messages IoT Core accepted."""
        now = datetime.now(timezone.utc)
        bronze, silver, quarantine = [], {"soil-readings": [], "weather-readings": [], "farm-activities": []}, []
        seen = set()
        for topic, payloads in self.iot_broker.received.items():
            for payload in payloads:
                bronze.append({"topic": topic, "event_id": payload["event_id"], "kafka_timestamp": now, "ingested_at": now,
                               "raw_value": json.dumps(payload)})
                if payload["schema_version"] != "1.0":
                    quarantine.append({"event_id": payload["event_id"], "quarantine_reason": "unsupported_schema_version", "ingested_at": now})
                elif payload["ingest_client_id"] != payload["farm_id"]:
                    quarantine.append({"event_id": payload["event_id"], "quarantine_reason": "ingest_client_mismatch", "ingested_at": now})
                elif payload["event_id"] not in seen:
                    seen.add(payload["event_id"])
                    silver[topic].append({"event_id": payload["event_id"], "ingested_at": now,
                                          "measurement_valid": payload.get("soil_moisture_pct", 0) <= 100})
        tables = {"bronze/events": bronze, "quarantine": quarantine, "silver/soil_readings": silver["soil-readings"],
                  "silver/weather_readings": silver["weather-readings"], "silver/farm_activities": silver["farm-activities"]}
        for name, rows in tables.items():
            if rows:
                write_deltalake(str(self.lake_dir / name), pd.DataFrame(rows), mode="overwrite")

    def run_shell(self, instance_id, commands, timeout=300):
        text = " ".join(commands)
        self.commands.append(text)
        if "boot-done" in text:
            ps = "\n".join(json.dumps({"Service": s, "State": "running"}) for s in ("s1-bronze", "s2-silver", "b1-gold", "b2-region", "web"))
            out = f"2026-12-13T00:15:00Z\n---\nKAFKA_AUTH=iam\nLAKEHOUSE_PREFIX=exp-msk\n---\n{ps}\n"
            return {"status": "Success", "stdout": out, "stderr": "", "code": 0}
        if "bench_verify offsets" in text:
            totals = {topic: len(items) for topic, items in self.iot_broker.received.items()}
            return {"status": "Success", "stdout": "log line\n" + json.dumps({"totals": totals, "offsets": {}}), "stderr": "", "code": 0}
        if "bench_verify check" in text:
            parts = text.split()
            manifest_key = parts[parts.index("--manifest") + 1].split("/", 3)[3]
            out_key = parts[parts.index("--out") + 1].split("/", 3)[3]
            self._pipeline()
            result = check(Lakehouse(str(self.lake_dir)), self.get_json("lab-bucket", manifest_key), quick="--quick" in parts)
            self.put_json("lab-bucket", out_key, result)
            return {"status": "Success", "stdout": "{}", "stderr": "", "code": 0}
        if "docker stats" in text:
            line = json.dumps({"Name": "streaming-s1-bronze-1", "CPUPerc": "12.5%", "MemPerc": "8.1%", "MemUsage": "650MiB / 7.6GiB"})
            return {"status": "Success", "stdout": line, "stderr": "", "code": 0}
        return {"status": "Success", "stdout": "", "stderr": "", "code": 0}


@pytest.fixture
def deployment(pki, iot):
    return Deployment(architecture="msk", region="ap-southeast-1", bucket="lab-bucket", prefix="exp-msk",
                      iot_endpoint="localhost", iot_port=iot.port, farms=FARMS, cert_dir=pki["dir"], rule_names=RULES,
                      destination_arn=ARN, spark_instance_id="i-spark", msk_cluster_arn="arn:msk", msk_cluster_name="agristream-msk",
                      instance_types={"spark": "t3.large", "msk_broker": "kafka.t3.small", "msk_brokers": 2, "msk_volume_gb": 10})


def test_full_run_and_report(deployment, iot, tmp_path, monkeypatch):
    monkeypatch.setattr(bench, "RESULTS", tmp_path / "results")
    scenario = Scenario("replay", "test", rate=100, duration=2, duplicate_pct=10, out_of_range_pct=10,
                        bad_schema_pct=5, mismatch_pct=5, security_probes=True, fault=("restart-broker", 1, 0), drain_timeout=30)
    args = argparse.Namespace(force=False, window=20, cloudwatch_delay=0, sample_every=1)
    with mock_aws():
        boto3.client("s3", region_name="ap-southeast-1").create_bucket(
            Bucket="lab-bucket", CreateBucketConfiguration={"LocationConstraint": "ap-southeast-1"})
        aws = FakeAws(iot, tmp_path / "lake")
        code = bench.run_one(deployment, aws, "replay-1", scenario, args)
        out = tmp_path / "results" / "msk" / "replay-1"
        summary = json.loads((out / "summary.json").read_text())
        verify = json.loads((out / "verify.json").read_text())
        assert code == 0, verify["evaluation"]
        assert summary["finished"] and summary["passed"]
        assert summary["acked"] == summary["planned"] == iot.publishes - 0
        assert summary["kafka_messages"] == iot.publishes
        assert summary["security"]["cross_farm_publish"] == "denied" and summary["security"]["foreign_client_id"] == "refused"
        assert verify["evaluation"]["silent_loss"] == 0 and verify["evaluation"]["denied_leaked"] == 0
        assert verify["check"]["duplicates_removed"] > 0
        outcomes = verify["check"]["outcomes"]
        assert outcomes.get("quarantine:ingest_client_mismatch -> quarantine:ingest_client_mismatch", 0) > 0
        assert outcomes.get("silver_flagged -> silver_flagged", 0) > 0
        assert outcomes.get("denied -> missing") == 1
        assert aws.stubs["kafka"].reboots == 1 and summary["faults"][0]["action"] == "reboot MSK broker 1"
        for name in ("per_second.csv", "docker_stats.csv", "cloudwatch.json", "precheck.json", "offsets_before.json"):
            assert (out / name).is_file(), name
        assert summary["containers_peak"]["s1-bronze"]["cpu_pct_max"] == 12.5

        # A second label refuses to overwrite.
        with pytest.raises(Exception):
            bench.run_one(deployment, aws, "replay-1", scenario, args)

    table = report.write(tmp_path / "results")
    assert table["rows"] == 1
    markdown = (tmp_path / "results" / "report.md").read_text()
    assert "replay-1" in markdown and "✔" in markdown


def test_silent_loss_fails_the_run(deployment, iot, tmp_path, monkeypatch):
    """A message acknowledged by IoT Core that never reaches the lakehouse must fail the run."""
    monkeypatch.setattr(bench, "RESULTS", tmp_path / "results")
    scenario = Scenario("loss", "test", rate=50, duration=1, drain_timeout=1)
    args = argparse.Namespace(force=False, window=20, cloudwatch_delay=0, sample_every=1)

    class LossyAws(FakeAws):
        def _pipeline(self):
            topic = next(iter(self.iot_broker.received))
            self.iot_broker.received[topic] = self.iot_broker.received[topic][1:]  # S1 "loses" one record
            super()._pipeline()

    monkeypatch.setattr("cloudbench.verify.time.sleep", lambda seconds: None)
    with mock_aws():
        boto3.client("s3", region_name="ap-southeast-1").create_bucket(
            Bucket="lab-bucket", CreateBucketConfiguration={"LocationConstraint": "ap-southeast-1"})
        code = bench.run_one(deployment, LossyAws(iot, tmp_path / "lake"), "loss-1", scenario, args)
    verify = json.loads((tmp_path / "results" / "msk" / "loss-1" / "verify.json").read_text())
    assert code == 1
    assert verify["evaluation"]["silent_loss"] >= 1 and not verify["evaluation"]["passed"]
