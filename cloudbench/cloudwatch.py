"""CloudWatch metrics of one run window (fetched ~3 minutes after the run: metrics arrive late).

Statistics follow the AWS documentation of each metric:
  AWS/IoT     PublishIn.Success, PublishIn.Throttle, PublishIn.AuthError, Connect.Success (Protocol=MQTT),
              TopicMatch, ParseError (RuleName) and the rule action metrics Success, Failure,
              ErrorActionSuccess, ErrorActionFailure (RuleName, ActionType) are counts -> Sum.
              ActionType is discovered with ListMetrics instead of being guessed.
              Message broker metrics are account-wide: other MQTT traffic in the account adds to them.
  AWS/EC2     CPUUtilization -> Average and Maximum (1-minute data needs detailed monitoring, on by
              default in Terraform); CPUCreditBalance -> Minimum; NetworkIn -> Sum (bytes).
  AWS/Kafka   CpuUser, CpuSystem, MemoryUsed, MessagesInPerSec, BytesInPerSec are gauges -> Average and
              Maximum, per broker (Cluster Name, Broker ID). KafkaDataLogsDiskUsed -> Maximum (%).
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Dict, List

from .deploy import Aws, Deployment

PERIOD = 60


def _query(qid: str, namespace: str, metric: str, dims: Dict[str, str], stat: str) -> Dict[str, Any]:
    return {"Id": qid, "Label": f"{metric} {stat} " + " ".join(f"{k}={v}" for k, v in dims.items()),
            "MetricStat": {"Metric": {"Namespace": namespace, "MetricName": metric,
                                      "Dimensions": [{"Name": k, "Value": v} for k, v in dims.items()]},
                           "Period": PERIOD, "Stat": stat}, "ReturnData": True}


def queries(dep: Deployment, aws: Aws) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []

    def add(namespace, metric, dims, stat):
        out.append(_query(f"q{len(out)}", namespace, metric, dims, stat))

    for metric in ("PublishIn.Success", "PublishIn.Throttle", "PublishIn.AuthError", "PublishIn.ClientError", "Connect.Success"):
        add("AWS/IoT", metric, {"Protocol": "MQTT"}, "Sum")
    cloudwatch = aws.client("cloudwatch")
    for rule in dep.rule_names:
        for metric in ("TopicMatch", "ParseError"):
            add("AWS/IoT", metric, {"RuleName": rule}, "Sum")
        listed = cloudwatch.list_metrics(Namespace="AWS/IoT", Dimensions=[{"Name": "RuleName", "Value": rule}])["Metrics"]
        for item in listed:
            dims = {d["Name"]: d["Value"] for d in item["Dimensions"]}
            if "ActionType" in dims and item["MetricName"] in ("Success", "Failure", "ErrorActionSuccess", "ErrorActionFailure"):
                add("AWS/IoT", item["MetricName"], dims, "Sum")

    instances = {"spark": dep.spark_instance_id}
    if dep.kafka_instance_id:
        instances["kafka"] = dep.kafka_instance_id
    for instance_id in instances.values():
        dims = {"InstanceId": instance_id}
        add("AWS/EC2", "CPUUtilization", dims, "Average")
        add("AWS/EC2", "CPUUtilization", dims, "Maximum")
        add("AWS/EC2", "CPUCreditBalance", dims, "Minimum")
        add("AWS/EC2", "NetworkIn", dims, "Sum")

    if dep.msk_cluster_name:
        for broker in ("1", "2"):
            dims = {"Cluster Name": dep.msk_cluster_name, "Broker ID": broker}
            for metric in ("CpuUser", "CpuSystem", "MemoryUsed", "MessagesInPerSec"):
                add("AWS/Kafka", metric, dims, "Average")
                add("AWS/Kafka", metric, dims, "Maximum")
            add("AWS/Kafka", "KafkaDataLogsDiskUsed", dims, "Maximum")
            add("AWS/Kafka", "CPUCreditBalance", dims, "Minimum")
    return out


def fetch(dep: Deployment, aws: Aws, start: datetime, end: datetime) -> Dict[str, Any]:
    start = start.replace(second=0, microsecond=0) - timedelta(minutes=1)
    end = end.replace(second=0, microsecond=0) + timedelta(minutes=2)
    items = queries(dep, aws)
    labels = {item["Id"]: item["Label"] for item in items}
    cloudwatch = aws.client("cloudwatch")
    series: Dict[str, Dict[str, Any]] = {}
    for offset in range(0, len(items), 400):
        token = None
        while True:
            kwargs = {"MetricDataQueries": items[offset:offset + 400], "StartTime": start, "EndTime": end, "ScanBy": "TimestampAscending"}
            if token:
                kwargs["NextToken"] = token
            response = cloudwatch.get_metric_data(**kwargs)
            for result in response["MetricDataResults"]:
                entry = series.setdefault(labels[result["Id"]], {"timestamps": [], "values": []})
                entry["timestamps"] += [ts.isoformat() for ts in result["Timestamps"]]
                entry["values"] += list(result["Values"])
            token = response.get("NextToken")
            if not token:
                break
    summary = {}
    for label, entry in series.items():
        values = entry["values"]
        stat = label.split(" ")[1]
        if not values:
            summary[label] = None
        elif stat == "Sum":
            summary[label] = round(sum(values), 3)
        elif stat == "Maximum":
            summary[label] = round(max(values), 3)
        elif stat == "Minimum":
            summary[label] = round(min(values), 3)
        else:
            summary[label] = round(sum(values) / len(values), 3)
    return {"window": {"start": start.isoformat(), "end": end.isoformat(), "period_s": PERIOD},
            "summary": summary, "series": series}


def pick(summary: Dict[str, Any], prefix: str) -> Any:
    """Total of every summary entry whose label starts with prefix (e.g. all rules' Failure)."""
    values = [value for label, value in summary.items() if label.startswith(prefix) and value is not None]
    if not values:
        return None
    if " Maximum" in prefix or prefix.endswith("Maximum"):
        return max(values)
    return round(sum(values), 3)


def console_sources(dep: Deployment, runs: List[Dict[str, Any]]) -> Dict[str, Any]:
    """CloudWatch console graphs (Metrics -> Graphed metrics -> Source) with one band per run (UTC).

    runs: [{"label", "start", "end"}] taken from results/<arch>/*/summary.json.
    """
    bands = [[{"label": run["label"], "value": run["start"]}, {"value": run["end"]}] for run in runs]
    start = min((run["start"] for run in runs), default=None)
    end = max((run["end"] for run in runs), default=None)
    common = {"view": "timeSeries", "stacked": False, "region": dep.region, "period": PERIOD,
              "annotations": {"vertical": bands}}
    if start and end:
        common.update({"start": start, "end": end})
    throughput = {
        **common, "title": f"AgriStream {dep.architecture}: IoT messages per minute", "stat": "Sum",
        "metrics": [
            ["AWS/IoT", "PublishIn.Success", "Protocol", "MQTT", {"label": "PublishIn.Success (account)"}],
            [{"expression": "SEARCH('{AWS/IoT,RuleName} MetricName=\"TopicMatch\" agristream', 'Sum', 60)",
              "id": "match", "label": "TopicMatch"}],
            [{"expression": "SEARCH('{AWS/IoT,ActionType,RuleName} MetricName=\"Success\" agristream', 'Sum', 60)",
              "id": "ok", "label": "Kafka action Success"}],
            [{"expression": "SEARCH('{AWS/IoT,ActionType,RuleName} MetricName=\"Failure\" agristream', 'Sum', 60)",
              "id": "fail", "label": "Kafka action Failure"}],
            ["AWS/IoT", "PublishIn.Throttle", "Protocol", "MQTT", {"label": "PublishIn.Throttle"}],
        ],
        "annotations": {"vertical": bands, "horizontal": [{"label": "100 msg/s × 2 connections = 12 000/min", "value": 12000}]},
        "yAxis": {"left": {"min": 0, "label": "messages / minute"}},
    }
    cpu_metrics = [["AWS/EC2", "CPUUtilization", "InstanceId", dep.spark_instance_id, {"label": "Spark EC2", "stat": "Maximum"}]]
    if dep.kafka_instance_id:
        cpu_metrics.append(["AWS/EC2", "CPUUtilization", "InstanceId", dep.kafka_instance_id, {"label": "Kafka EC2", "stat": "Maximum"}])
    if dep.msk_cluster_name:
        for broker in ("1", "2"):
            cpu_metrics.append(["AWS/Kafka", "CpuUser", "Cluster Name", dep.msk_cluster_name, "Broker ID", broker,
                                {"label": f"MSK broker {broker} CpuUser", "stat": "Maximum"}])
    resources = {**common, "title": f"AgriStream {dep.architecture}: CPU % (maximum per minute)", "stat": "Maximum",
                 "metrics": cpu_metrics, "yAxis": {"left": {"min": 0, "max": 100, "label": "%"}}}
    return {"throughput": throughput, "cpu": resources}
