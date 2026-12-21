"""The deployment under test, from `terraform output -json`, and small AWS helpers (boto3 only)."""

from __future__ import annotations

import gzip
import json
import os
import shutil
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parents[1]
ARCHITECTURES = ("msk", "kafka-ec2")


class BenchError(RuntimeError):
    """A problem the user must fix; the message says how."""


@dataclass
class Deployment:
    architecture: str
    region: str
    bucket: str
    prefix: str
    iot_endpoint: str
    farms: List[str]
    cert_dir: str
    rule_names: List[str]
    destination_arn: str
    spark_instance_id: str
    kafka_instance_id: Optional[str] = None
    msk_cluster_arn: Optional[str] = None
    msk_cluster_name: Optional[str] = None
    truststore_secret_name: Optional[str] = None
    instance_types: Dict[str, Any] = field(default_factory=dict)
    spark_volume_gb: int = 30
    iot_port: int = 8883

    @property
    def tf_dir(self) -> Path:
        return ROOT / "infra" / "aws" / "terraform" / self.architecture

    def s3_key(self, label: str, name: str) -> str:
        return f"{self.prefix}/_bench/{label}/{name}"


def terraform_dir(architecture: str) -> Path:
    return ROOT / "infra" / "aws" / "terraform" / architecture


def detect_architecture() -> str:
    """The bundle contains exactly one Terraform root; AGRI_ARCH (activate.sh) wins."""
    wanted = os.getenv("AGRI_ARCH")
    if wanted:
        return wanted
    present = [name for name in ARCHITECTURES if (terraform_dir(name) / "main.tf").is_file()]
    if len(present) != 1:
        raise BenchError("Cannot tell the architecture: run `source activate.sh` in the bundle folder first.")
    return present[0]


def load_outputs(architecture: str, outputs_file: Optional[str] = None) -> Dict[str, Any]:
    if outputs_file:
        raw = json.loads(Path(outputs_file).read_text())
    else:
        if not shutil.which("terraform"):
            raise BenchError("terraform not found: run `source activate.sh` (adds ~/bin to PATH).")
        tf_dir = terraform_dir(architecture)
        proc = subprocess.run(["terraform", f"-chdir={tf_dir}", "output", "-json"], capture_output=True, text=True)
        if proc.returncode != 0:
            raise BenchError(f"terraform output failed:\n{proc.stderr.strip()}\n"
                             f"Fix: terraform -chdir={tf_dir} init  (after a CloudShell restart)")
        raw = json.loads(proc.stdout or "{}")
    values = {name: item.get("value") if isinstance(item, dict) and "value" in item else item for name, item in raw.items()}
    if not values:
        raise BenchError(f"No Terraform outputs: the stack is not deployed.\n"
                         f"Fix: terraform -chdir={terraform_dir(architecture)} apply")
    return values


def load_deployment(outputs_file: Optional[str] = None) -> Deployment:
    architecture = detect_architecture()
    out = load_outputs(architecture, outputs_file)
    if out.get("architecture") != architecture:
        raise BenchError(f"Terraform outputs describe {out.get('architecture')!r}, this bundle is {architecture!r}.")
    return Deployment(
        architecture=architecture, region=out["region"], bucket=out["lakehouse_bucket"], prefix=out["lakehouse_prefix"],
        iot_endpoint=out["iot_endpoint"], farms=list(out["farms"]), cert_dir=os.path.expanduser(out["cert_dir"]),
        rule_names=list(out["rule_names"]), destination_arn=out["destination_arn"],
        spark_instance_id=out["spark_instance_id"], kafka_instance_id=out.get("kafka_instance_id"),
        msk_cluster_arn=out.get("msk_cluster_arn"), msk_cluster_name=out.get("msk_cluster_name"),
        truststore_secret_name=out.get("truststore_secret_name"),
        instance_types=dict(out.get("broker_instance_types") or {}), spark_volume_gb=int(out.get("spark_volume_gb") or 30),
    )


class Aws:
    """boto3 clients for one region (CloudShell credentials)."""

    def __init__(self, region: str, session: Any = None):
        import boto3

        self.region = region
        self.session = session or boto3.session.Session(region_name=region)
        self._clients: Dict[str, Any] = {}

    def client(self, name: str, region: Optional[str] = None) -> Any:
        key = f"{name}@{region or self.region}"
        if key not in self._clients:
            self._clients[key] = self.session.client(name, region_name=region or self.region)
        return self._clients[key]

    # -- S3 ------------------------------------------------------------------------------------------
    def put_json(self, bucket: str, key: str, value: Any, compress: bool = False) -> None:
        body = json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8")
        if compress:
            body = gzip.compress(body)
        self.client("s3").put_object(Bucket=bucket, Key=key, Body=body)

    def get_json(self, bucket: str, key: str) -> Any:
        body = self.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
        if key.endswith(".gz"):
            body = gzip.decompress(body)
        return json.loads(body)

    # -- SSM Run Command ---------------------------------------------------------------------------------
    def run_shell(self, instance_id: str, commands: List[str], timeout: int = 300) -> Dict[str, Any]:
        """Run shell commands as root on the instance; return status and output (stdout max ~24 KB)."""
        ssm = self.client("ssm")
        try:
            command_id = ssm.send_command(
                InstanceIds=[instance_id], DocumentName="AWS-RunShellScript",
                Parameters={"commands": commands, "executionTimeout": [str(timeout)]},
                TimeoutSeconds=max(30, timeout),
            )["Command"]["CommandId"]
        except Exception as error:  # noqa: BLE001 - boto3 raises service-specific classes
            raise BenchError(f"SSM send-command to {instance_id} failed: {error}\n"
                             "Check that the instance is running and shows as Online in Systems Manager > Fleet Manager.") from error
        deadline = time.time() + timeout + 60
        while True:
            time.sleep(2)
            try:
                result = ssm.get_command_invocation(CommandId=command_id, InstanceId=instance_id)
            except Exception as error:  # InvocationDoesNotExist right after send
                if "InvocationDoesNotExist" in str(error) and time.time() < deadline:
                    continue
                raise
            status = result["Status"]
            if status not in ("Pending", "InProgress", "Delayed"):
                return {"status": status, "stdout": result.get("StandardOutputContent", ""),
                        "stderr": result.get("StandardErrorContent", ""), "code": result.get("ResponseCode")}
            if time.time() > deadline:
                return {"status": "Timeout", "stdout": "", "stderr": "no result before the deadline", "code": -1}
