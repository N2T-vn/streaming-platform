"""Table of every finished run under results/ (markdown + CSV), both architectures side by side."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from .cloudwatch import pick

COLUMNS = [
    ("arch", "architecture"), ("label", "run"), ("scenario", "scenario"), ("passed", "passed"),
    ("rate_target", "target rate (msg/s)"), ("rate_achieved", "achieved rate (msg/s)"), ("published", "published"),
    ("acked", "PUBACK"), ("kafka_messages", "in Kafka"), ("delivered_pct", "reached lakehouse %"),
    ("silent_loss", "silent loss"), ("rule_errors", "rule errors (iot-errors)"), ("wrong_outcome", "wrong S2 outcome"),
    ("duplicates_removed", "duplicates removed"), ("ack_p95_ms", "PUBACK p95 (ms)"),
    ("sent_to_iot_p50", "sent→IoT p50 (s)"), ("iot_to_kafka_p50", "IoT→Kafka p50 (s)"), ("iot_to_kafka_p95", "IoT→Kafka p95 (s)"),
    ("kafka_to_bronze_p50", "Kafka→Bronze p50 (s)"), ("sent_to_bronze_p50", "sent→Bronze p50 (s)"),
    ("sent_to_bronze_p95", "sent→Bronze p95 (s)"), ("drain_processed_s", "processed after (s)"),
    ("spark_cpu_max", "CPU Spark EC2 max %"), ("broker_cpu_max", "CPU broker max %"),
    ("cw_rule_failure", "CW rule Failure"), ("cw_throttle", "CW PublishIn.Throttle"),
]
NOTES = """\
How to read:
- "reached lakehouse %" = events found in Silver or Quarantine / events sent (denied probes excluded).
- "silent loss" = acknowledged (PUBACK) but found in no table and not in s3://<bucket>/iot-errors/.
- Latency uses the first copy of each event in Bronze: sent_at (CloudShell clock), iot_received_at_ms
  (IoT Core), Kafka timestamp (IoT rule producer), ingested_at (S1 on EC2). Clocks are NTP-synced;
  skew is a few ms. Kafka→Bronze includes the 10 s S1 trigger interval.
- "processed after" comes from checks 20 s apart, so it is accurate to about ±20 s.
- IoT CloudWatch metrics (PublishIn.*) cover the whole account during the run window.
- Broker CPU: MSK = max CpuUser + CpuSystem of the 2 brokers; Kafka EC2 = max CPUUtilization.
"""


def _load(path: Path) -> Optional[Dict[str, Any]]:
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def _latency(verify: Dict[str, Any], hop: str, stat: str) -> Optional[float]:
    item = ((verify.get("check") or {}).get("latency_s") or {}).get(hop)
    return item.get(stat) if item else None


def row_for(run_dir: Path) -> Optional[Dict[str, Any]]:
    summary = _load(run_dir / "summary.json")
    if not summary or not summary.get("finished"):
        return None
    verify = _load(run_dir / "verify.json") or {}
    cw = (_load(run_dir / "cloudwatch.json") or {}).get("summary", {})
    evaluation = verify.get("evaluation") or {}
    drain = verify.get("drain") or {}
    check = verify.get("check") or {}
    broker_cpu = None
    if summary["arch"] == "msk":
        per_broker = [(cw.get(f"CpuUser Maximum Cluster Name={summary.get('msk_cluster_name')} Broker ID={b}") or 0)
                      + (cw.get(f"CpuSystem Maximum Cluster Name={summary.get('msk_cluster_name')} Broker ID={b}") or 0)
                      for b in ("1", "2")]
        broker_cpu = round(max(per_broker), 1) if any(per_broker) else None
    elif summary.get("kafka_instance_id"):
        broker_cpu = cw.get(f"CPUUtilization Maximum InstanceId={summary['kafka_instance_id']}")
    return {
        "arch": summary["arch"], "label": summary["label"], "scenario": summary["scenario"],
        "passed": evaluation.get("passed"), "rate_target": summary["rate_target"], "rate_achieved": summary.get("rate_achieved"),
        "published": summary.get("published"), "acked": summary.get("acked"), "kafka_messages": summary.get("kafka_messages"),
        "delivered_pct": evaluation.get("delivered_pct"), "silent_loss": evaluation.get("silent_loss"),
        "rule_errors": evaluation.get("missing_in_iot_errors"), "wrong_outcome": evaluation.get("wrong_outcome"),
        "duplicates_removed": check.get("duplicates_removed"), "ack_p95_ms": summary.get("ack_p95_ms"),
        "sent_to_iot_p50": _latency(verify, "sent_to_iot", "p50"), "iot_to_kafka_p50": _latency(verify, "iot_to_kafka", "p50"),
        "iot_to_kafka_p95": _latency(verify, "iot_to_kafka", "p95"), "kafka_to_bronze_p50": _latency(verify, "kafka_to_bronze", "p50"),
        "sent_to_bronze_p50": _latency(verify, "sent_to_bronze", "p50"), "sent_to_bronze_p95": _latency(verify, "sent_to_bronze", "p95"),
        "drain_processed_s": drain.get("drain_processed_s"),
        "spark_cpu_max": cw.get(f"CPUUtilization Maximum InstanceId={summary.get('spark_instance_id')}"),
        "broker_cpu_max": broker_cpu,
        "cw_rule_failure": pick(cw, "Failure Sum"), "cw_throttle": pick(cw, "PublishIn.Throttle Sum"),
    }


def collect(results: Path) -> List[Dict[str, Any]]:
    rows = []
    for summary in sorted(results.glob("*/*/summary.json")):
        row = row_for(summary.parent)
        if row:
            rows.append(row)
    rows.sort(key=lambda r: (r["scenario"], r["arch"], r["label"]))
    return rows


def _cell(value: Any) -> str:
    if value is None:
        return "–"
    if value is True:
        return "✔"
    if value is False:
        return "✘"
    if isinstance(value, float):
        return f"{value:.3f}".rstrip("0").rstrip(".") if abs(value) < 100 else f"{value:.0f}"
    return str(value)


SHORT = ["arch", "scenario", "passed", "published", "acked", "kafka_messages", "delivered_pct", "silent_loss",
         "wrong_outcome"]


def short_table(results: Path) -> str:
    """Aligned plain-text table of the columns the feasibility check needs (fits a screenshot)."""
    titles = dict(COLUMNS)
    rows = [[titles[key] for key in SHORT]] + [[_cell(row[key]) for key in SHORT] for row in collect(results)]
    widths = [max(len(row[i]) for row in rows) for i in range(len(SHORT))]
    lines = ["  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip() for row in rows]
    lines.insert(1, "  ".join("-" * width for width in widths))
    for path in sorted(results.glob("*/cost.json")):
        cost = _load(path)
        if cost:
            lines.append(f"cost {path.parent.name}: {cost['usd_per_hour']} USD/hour "
                         f"({cost['usd_per_month_24x7']} USD/month if 24/7)")
    return "\n".join(lines)


def write(results: Path) -> Dict[str, Any]:
    rows = collect(results)
    results.mkdir(parents=True, exist_ok=True)
    with (results / "report.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=[key for key, _ in COLUMNS])
        writer.writeheader()
        writer.writerows(rows)
    lines = ["# AgriStream measurements on AWS", "", f"{len(rows)} finished run(s).", "",
             "| " + " | ".join(title for _, title in COLUMNS) + " |", "|" + "---|" * len(COLUMNS)]
    lines += ["| " + " | ".join(_cell(row[key]) for key, _ in COLUMNS) + " |" for row in rows]
    costs = [(path.parent.name, _load(path)) for path in sorted(results.glob("*/cost.json"))]
    if costs:
        lines += ["", "## Hourly cost while the stack runs", "", "| architecture | USD/hour | USD/month if 24/7 | price missing |", "|---|---|---|---|"]
        lines += [f"| {arch} | {cost['usd_per_hour']} | {cost['usd_per_month_24x7']} | {'yes' if cost['incomplete'] else 'no'} |"
                  for arch, cost in costs if cost]
    lines += ["", NOTES]
    (results / "report.md").write_text("\n".join(lines), encoding="utf-8")
    return {"rows": len(rows), "markdown": str(results / "report.md"), "csv": str(results / "report.csv")}
