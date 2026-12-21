"""End-to-end read-back of one run.

The lakehouse is read on the Spark EC2 (app.bench_verify inside the web container, through SSM
Run Command), because CloudShell has no Delta/Parquet reader. Kafka end offsets are read the same
way. Messages the IoT rule could not deliver are read here from s3://<bucket>/iot-errors/.
"""

from __future__ import annotations

import base64
import json
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

from .deploy import Aws, BenchError, Deployment
from .events import Message

VERIFY = "/usr/local/bin/agristream-compose exec -T web python -m app.bench_verify"


def build_manifest(label: str, plan: List[Message], acked: Dict[int, float], started_at: str,
                   probes: Optional[List[Message]] = None) -> Dict[str, Any]:
    events: Dict[str, Dict[str, Any]] = {}
    for index, message in enumerate(plan):
        item = events.setdefault(message.event_id, {"id": message.event_id, "topic": message.topic,
                                                    "expect": message.expect, "copies": 0, "acked": False,
                                                    "farm": message.payload.get("farm_id"), "via": message.via})
        item["copies"] += 1
        item["acked"] = item["acked"] or index in acked
    for probe in probes or []:
        events[probe.event_id] = {"id": probe.event_id, "topic": probe.topic, "expect": "denied", "copies": 1,
                                  "acked": False, "farm": probe.payload.get("farm_id"), "via": probe.via}
    times = [m.payload.get("measured_at") or m.payload.get("observed_at") or m.payload.get("performed_at") for m in plan]
    return {"label": label, "started_at": started_at, "event_time_first": min(t for t in times if t),
            "event_time_last": max(t for t in times if t), "events": list(events.values())}


def _last_json_line(text: str) -> Dict[str, Any]:
    for line in reversed(text.strip().splitlines()):
        line = line.strip()
        if line.startswith("{"):
            return json.loads(line)
    raise BenchError(f"no JSON in output: {text[-300:]}")


def offsets(dep: Deployment, aws: Aws) -> Dict[str, Any]:
    result = aws.run_shell(dep.spark_instance_id, [f"{VERIFY} offsets"], 120)
    if result["status"] != "Success":
        raise BenchError(f"reading Kafka offsets failed: {result['stderr'][-500:] or result['stdout'][-500:]}")
    return _last_json_line(result["stdout"])


def remote_check(dep: Deployment, aws: Aws, label: str, quick: bool) -> Dict[str, Any]:
    manifest = f"s3://{dep.bucket}/{dep.s3_key(label, 'manifest.json.gz')}"
    out_key = dep.s3_key(label, "check-quick.json" if quick else "check.json")
    command = f"{VERIFY} check --manifest {manifest} --out s3://{dep.bucket}/{out_key}" + (" --quick" if quick else "")
    result = aws.run_shell(dep.spark_instance_id, [command], 600)
    if result["status"] != "Success":
        raise BenchError(f"lakehouse check failed: {result['stderr'][-800:] or result['stdout'][-800:]}")
    return aws.get_json(dep.bucket, out_key)


def wait_for_pipeline(dep: Deployment, aws: Aws, label: str, target: int, ended_monotonic: float, timeout: int,
                      log: Callable[[str], None] = print, poll: int = 20) -> Dict[str, Any]:
    """Poll until every acknowledged event is processed (Silver or Quarantine) or progress stops.

    Records when Bronze and the processed count first reached their final value, in seconds after
    the last publish (the drain time of the pipeline at this load).
    """
    history = []
    stable = 0
    last = None
    while True:
        quick = remote_check(dep, aws, label, quick=True)
        elapsed = round(time.monotonic() - ended_monotonic, 1)
        history.append({"after_last_publish_s": elapsed, "bronze_found": quick["bronze_found"], "processed": quick["processed"]})
        log(f"  +{elapsed:>6.0f}s  bronze {quick['bronze_found']}/{target}  processed {quick['processed']}/{target}")
        if quick["processed"] >= target and quick["bronze_found"] >= target:
            break
        stable = stable + 1 if last == (quick["bronze_found"], quick["processed"]) else 0
        last = (quick["bronze_found"], quick["processed"])
        if (stable >= 3 and elapsed > 180) or elapsed > timeout:
            log("  progress stopped or timeout: verifying what arrived")
            break
        time.sleep(poll)

    def first_reach(key: str) -> Optional[float]:
        final = history[-1][key]
        for point in history:
            if point[key] >= final:
                return point["after_last_publish_s"]
        return None

    return {"history": history, "drain_bronze_s": first_reach("bronze_found"),
            "drain_processed_s": first_reach("processed"), "complete": history[-1]["processed"] >= target}


def iot_errors(dep: Deployment, aws: Aws, since: datetime, ids: set) -> Dict[str, Any]:
    """Messages the rule action could not deliver (error action objects written after `since`)."""
    s3 = aws.client("s3")
    found: Dict[str, str] = {}
    objects = 0
    samples: List[str] = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=dep.bucket, Prefix="iot-errors/"):
        for item in page.get("Contents", []):
            if item["LastModified"] < since:
                continue
            objects += 1
            body = s3.get_object(Bucket=dep.bucket, Key=item["Key"])["Body"].read()
            try:
                record = json.loads(body)
                original = record.get("base64OriginalPayload")
                payload = json.loads(base64.b64decode(original)) if original else record
                event_id = payload.get("event_id")
                failures = record.get("failures") or []
                if len(samples) < 5 and failures:
                    samples.append(str(failures[0].get("errorMessage", failures[0]))[:300])
            except (ValueError, TypeError, AttributeError):
                continue
            if event_id in ids:
                found[event_id] = item["Key"]
    return {"objects_since_start": objects, "run_events": len(found), "ids": sorted(found), "error_samples": samples}


def evaluate(manifest: Dict[str, Any], check: Dict[str, Any], errors: Dict[str, Any]) -> Dict[str, Any]:
    """Pass/fail of one run. Loss is 'silent' only if an acknowledged event reached no table and no error object."""
    events = {item["id"]: item for item in manifest["events"]}
    missing = set(check.get("missing_ids", []))
    in_errors = set(errors.get("ids", []))
    unacked_missing = {event_id for event_id in missing if not events.get(event_id, {}).get("acked")}
    silent = missing - in_errors - unacked_missing
    reached = [item for item in manifest["events"] if item["expect"] != "denied"]
    acked = sum(1 for item in reached if item["acked"])
    result = {
        "events": len(reached),
        "acked": acked,
        "missing": len(missing),
        "missing_in_iot_errors": len(missing & in_errors),
        "missing_unacked": len(unacked_missing - in_errors),
        "silent_loss": len(silent),
        "wrong_outcome": int(check.get("wrong", 0)) - len(missing),
        "denied_leaked": int(check.get("denied_leaked", 0)),
        "silver_duplicates": int(check.get("silver_duplicates", 0)),
    }
    result["delivered_pct"] = round(100.0 * (len(reached) - len(missing)) / len(reached), 3) if reached else None
    result["passed"] = (result["silent_loss"] == 0 and result["wrong_outcome"] <= 0 and result["denied_leaked"] == 0
                        and result["silver_duplicates"] == 0)
    return result


def now_utc() -> datetime:
    return datetime.now(timezone.utc)
