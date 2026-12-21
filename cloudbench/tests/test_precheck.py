import json

import boto3
from moto import mock_aws

from cloudbench import precheck
from cloudbench.deploy import Deployment
from cloudbench.tests.test_flow import ARN, FakeAws

RULES = ["agristream_kafka_ec2_soil_readings"]


def test_parse_compose_ps_both_formats():
    lines = '{"Service":"web","State":"running"}\n{"Service":"s1-bronze","State":"exited"}'
    assert precheck.parse_compose_ps(lines) == {"web": "running", "s1-bronze": "exited"}
    assert precheck.parse_compose_ps(json.dumps([{"Service": "web", "State": "running"}])) == {"web": "running"}
    assert precheck.parse_compose_ps("") == {}


def test_kafka_ec2_precheck_reports_missing_truststore_and_wrong_env(pki, iot, tmp_path):
    with mock_aws():
        secrets = boto3.client("secretsmanager", region_name="ap-southeast-1")
        secrets.create_secret(Name="agristream/kafka-ec2/truststore")  # no value yet
        dep = Deployment(architecture="kafka-ec2", region="ap-southeast-1", bucket="b", prefix="exp-kafka-ec2",
                         iot_endpoint="localhost", farms=["DT-TMU-01", "DT-CLA-02"], cert_dir=pki["dir"], rule_names=RULES,
                         destination_arn=ARN, spark_instance_id="i-spark", kafka_instance_id="i-kafka",
                         truststore_secret_name="agristream/kafka-ec2/truststore")

        class Aws(FakeAws):
            def run_shell(self, instance_id, commands, timeout=300):
                if instance_id == "i-kafka":
                    return {"status": "Success", "stdout": "active\n2026-12-13T00:05:00Z\n", "stderr": "", "code": 0}
                return super().run_shell(instance_id, commands, timeout)  # reports the MSK .env (wrong here)

        result = precheck.run(dep, Aws(iot, tmp_path))
    by_name = {check["check"]: check for check in result["checks"]}
    assert not result["ok"]
    assert by_name["Kafka broker service"]["ok"]
    assert not by_name["truststore in Secrets Manager"]["ok"]
    assert not by_name[".env matches Terraform"]["ok"] and "apply" in by_name[".env matches Terraform"]["fix"]
    assert not by_name["other architecture destroyed"]["ok"]  # the stub still lists agristream_msk_* rules
    assert by_name["gateway certificates"]["ok"] and by_name["pipeline containers"]["ok"]
