"""Before a run: the live deployment must be the one this bundle describes and fully started.

Every failed check comes with the command that fixes it, so a half-started or wrong stack can
never produce numbers that look like a result.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, List

from .deploy import Aws, Deployment

SERVICES = ("s1-bronze", "s2-silver", "b1-gold", "b2-region", "web")


def _check(name: str, ok: bool, detail: str, fix: str = "") -> Dict[str, Any]:
    return {"check": name, "ok": bool(ok), "detail": detail, "fix": "" if ok else fix}


def parse_compose_ps(text: str) -> Dict[str, str]:
    """`docker compose ps --format json` prints one JSON object per line (new) or one array (old)."""
    text = text.strip()
    if not text:
        return {}
    items: List[dict] = []
    if text.startswith("["):
        items = json.loads(text)
    else:
        for line in text.splitlines():
            line = line.strip()
            if line.startswith("{"):
                items.append(json.loads(line))
    return {item.get("Service", ""): item.get("State", "") for item in items}


def parse_env(text: str) -> Dict[str, str]:
    values = {}
    for line in text.splitlines():
        if "=" in line and not line.startswith("#"):
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    return values


def run(dep: Deployment, aws: Aws) -> Dict[str, Any]:
    tf = f"terraform -chdir=infra/aws/terraform/{dep.architecture}"
    checks: List[Dict[str, Any]] = []
    facts: Dict[str, Any] = {"architecture": dep.architecture, "prefix": dep.prefix,
                             "checked_at": datetime.now(timezone.utc).isoformat()}

    # Gateway credentials in CloudShell.
    missing = [path for farm in dep.farms for path in (f"{farm}.cert.pem", f"{farm}.private.key")
               if not os.path.isfile(os.path.join(dep.cert_dir, path))]
    if not os.path.isfile(os.path.join(dep.cert_dir, "AmazonRootCA1.pem")):
        missing.append("AmazonRootCA1.pem")
    checks.append(_check("gateway certificates", not missing, f"{dep.cert_dir}: " + (", ".join(missing) + " missing" if missing else "ok"),
                         f"bash infra/aws/terraform/scripts/make-csr.sh {dep.cert_dir} {' '.join(dep.farms)} && {tf} apply"))

    # IoT rules and VPC destination.
    iot = aws.client("iot")
    destination = iot.get_topic_rule_destination(arn=dep.destination_arn)["topicRuleDestination"]
    checks.append(_check("IoT VPC destination", destination.get("status") == "ENABLED",
                         f"status {destination.get('status')} {destination.get('statusReason', '')}".strip(),
                         f"wait 2-5 minutes if IN_PROGRESS; if ERROR: {tf} apply -replace=module.gateway_iot.aws_iot_topic_rule_destination.kafka"))
    for name in dep.rule_names:
        rule = iot.get_topic_rule(ruleName=name)["rule"]
        kafka = [action.get("kafka") for action in rule.get("actions", []) if action.get("kafka")]
        ok = not rule.get("ruleDisabled") and bool(kafka) and kafka[0].get("destinationArn") == dep.destination_arn
        checks.append(_check(f"IoT rule {name}", ok, "enabled, Kafka action on this destination" if ok else "disabled or wrong action",
                             f"{tf} apply"))
    other = "kafka_ec2" if dep.architecture == "msk" else "msk"
    others = [r["ruleName"] for r in iot.list_topic_rules().get("rules", []) if r["ruleName"].startswith(f"agristream_{other}_")]
    checks.append(_check("other architecture destroyed", not others,
                         "no rules of the other stack" if not others else f"still deployed: {', '.join(others)}",
                         "destroy the other bundle first (terraform destroy in its folder): both use the same IoT things"))

    # Broker.
    if dep.architecture == "msk":
        info = aws.client("kafka").describe_cluster_v2(ClusterArn=dep.msk_cluster_arn)["ClusterInfo"]
        facts["msk_created"] = str(info.get("CreationTime"))
        checks.append(_check("MSK cluster", info.get("State") == "ACTIVE", f"state {info.get('State')}",
                             "wait until ACTIVE (MSK console); if FAILED: " + f"{tf} apply -replace=aws_msk_cluster.main"))
    else:
        state = _instance_state(aws, dep.kafka_instance_id)
        checks.append(_check("Kafka EC2 running", state == "running", f"state {state}",
                             f"aws ec2 start-instances --instance-ids {dep.kafka_instance_id}"))
        if state == "running":
            result = aws.run_shell(dep.kafka_instance_id, ["systemctl is-active kafka", "cat /etc/agristream/boot-done"], 60)
            lines = result["stdout"].split()
            ok = result["status"] == "Success" and lines[:1] == ["active"]
            facts["kafka_boot_done"] = lines[1] if len(lines) > 1 else None
            checks.append(_check("Kafka broker service", ok, result["stdout"].strip() or result["stderr"].strip(),
                                 f"aws ssm start-session --target {dep.kafka_instance_id}  then: sudo tail -n 50 /var/log/cloud-init-output.log; sudo journalctl -u kafka -n 50"))
        secret = aws.client("secretsmanager").describe_secret(SecretId=dep.truststore_secret_name)
        has_value = bool(secret.get("VersionIdsToStages"))
        checks.append(_check("truststore in Secrets Manager", has_value, "uploaded by the Kafka EC2" if has_value else "no value yet",
                             "wait for the Kafka EC2 first boot (about 3 minutes), then run precheck again"))

    # Spark EC2 and its containers.
    state = _instance_state(aws, dep.spark_instance_id)
    checks.append(_check("Spark EC2 running", state == "running", f"state {state}",
                         f"aws ec2 start-instances --instance-ids {dep.spark_instance_id}"))
    if state == "running":
        result = aws.run_shell(dep.spark_instance_id, [
            "cat /opt/agristream/boot-done 2>/dev/null || echo NOT-DONE",
            "echo ---",
            "grep -E '^(KAFKA_AUTH|LAKEHOUSE_PREFIX|MSK_BOOTSTRAP_SERVERS|REGION_MIN_FARMS)=' /opt/agristream/app/.env || true",
            "echo ---",
            "/usr/local/bin/agristream-compose ps --format json 2>/dev/null || true",
        ], 90)
        parts = (result["stdout"] + "\n---\n---").split("---")
        boot = parts[0].strip()
        env = parse_env(parts[1])
        services = parse_compose_ps(parts[2])
        facts.update({"spark_boot_done": boot, "spark_env": env, "containers": services,
                      "spark_launch": str(_instance(aws, dep.spark_instance_id).get("LaunchTime"))})
        checks.append(_check("Spark EC2 first boot", boot != "NOT-DONE" and result["status"] == "Success",
                             boot or result["stderr"][:200],
                             f"still building (about 15 min after apply); follow: aws ssm start-session --target {dep.spark_instance_id}  then: sudo tail -f /var/log/cloud-init-output.log"))
        expected_auth = "iam" if dep.architecture == "msk" else "none"
        ok = env.get("LAKEHOUSE_PREFIX") == dep.prefix and env.get("KAFKA_AUTH") == expected_auth
        checks.append(_check(".env matches Terraform", ok, f"prefix {env.get('LAKEHOUSE_PREFIX')}, auth {env.get('KAFKA_AUTH')}",
                             f"{tf} apply  (the instance is replaced when its configuration changes)"))
        down = [name for name in SERVICES if services.get(name) != "running"]
        checks.append(_check("pipeline containers", not down, "all running" if not down else f"not running: {', '.join(down)}",
                             f"aws ssm start-session --target {dep.spark_instance_id}  then: sudo agristream-compose up -d {' '.join(SERVICES)}"))

    return {"ok": all(check["ok"] for check in checks), "checks": checks, "facts": facts}


def _instance(aws: Aws, instance_id: str) -> Dict[str, Any]:
    reservations = aws.client("ec2").describe_instances(InstanceIds=[instance_id])["Reservations"]
    return reservations[0]["Instances"][0] if reservations else {}


def _instance_state(aws: Aws, instance_id: str) -> str:
    return _instance(aws, instance_id).get("State", {}).get("Name", "unknown")


def format_checks(result: Dict[str, Any]) -> str:
    lines = []
    for check in result["checks"]:
        lines.append(f"  [{'OK ' if check['ok'] else 'ERR'}] {check['check']}: {check['detail']}")
        if check["fix"]:
            lines.append(f"        fix: {check['fix']}")
    return "\n".join(lines)
