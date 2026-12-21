"""Read-back for cloudbench, run on the Spark EC2 inside the web container (it has deltalake,
pyarrow and the Kafka client, and the instance role).

    python -m app.bench_verify offsets
        Kafka end offsets of the input topics, as JSON on stdout.
    python -m app.bench_verify check --manifest s3://b/k.json.gz --out s3://b/k.json [--quick]
        Compare the events of one run (manifest written by cloudbench) with Bronze, Silver,
        Quarantine and Gold; write the result to --out and print a one-line summary.

cloudbench calls both through SSM Run Command: agristream-compose exec -T web python -m app.bench_verify ...
"""

from __future__ import annotations

import argparse
import gzip
import json
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd

from .config import load_settings
from .lakehouse import Lakehouse, resolve_root

TOPICS = ("soil-readings", "weather-readings", "farm-activities")
SILVER = {"soil-readings": "soil", "weather-readings": "weather", "farm-activities": "activities"}
HOPS = ("sent_to_iot", "iot_to_kafka", "kafka_to_bronze", "sent_to_bronze")


# -- S3 I/O through pyarrow (no boto3 in this image) --------------------------------------------------
def _s3(region: str):
    from pyarrow import fs

    return fs.S3FileSystem(region=region)


def _split(uri: str) -> str:
    if not uri.startswith("s3://"):
        raise ValueError(f"expected s3:// URI, got {uri}")
    return uri[len("s3://"):]


def read_json(uri: str, region: str) -> Any:
    if not uri.startswith("s3://"):
        with open(uri, "rb") as handle:
            data = handle.read()
    else:
        # compression=None: pyarrow would otherwise auto-decompress ".gz" keys ("detect").
        with _s3(region).open_input_stream(_split(uri), compression=None) as stream:
            data = stream.read()
    if data[:2] == b"\x1f\x8b":  # gzip magic, whatever the key suffix
        data = gzip.decompress(data)
    return json.loads(data)


def write_json(uri: str, value: Any, region: str) -> None:
    body = json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8")
    if not uri.startswith("s3://"):
        with open(uri, "wb") as handle:
            handle.write(body)
        return
    with _s3(region).open_output_stream(_split(uri), compression=None) as stream:
        stream.write(body)


# -- Kafka offsets ---------------------------------------------------------------------------------------
def end_offsets(bootstrap: str, auth: str, region: str) -> dict:
    from kafka import KafkaConsumer, TopicPartition

    from .live import kafka_security_config

    consumer = KafkaConsumer(bootstrap_servers=bootstrap.split(","), client_id="cloudbench-offsets",
                             request_timeout_ms=30000, **kafka_security_config(auth, region))
    try:
        result = {}
        for topic in TOPICS:
            partitions = consumer.partitions_for_topic(topic) or set()
            offsets = consumer.end_offsets([TopicPartition(topic, p) for p in sorted(partitions)])
            result[topic] = {str(tp.partition): int(value) for tp, value in offsets.items()}
        return {"at": datetime.now(timezone.utc).isoformat(), "offsets": result,
                "totals": {topic: sum(parts.values()) for topic, parts in result.items()}}
    finally:
        consumer.close()


# -- run check ----------------------------------------------------------------------------------------
def _quantiles(values: pd.Series) -> dict | None:
    values = pd.to_numeric(values, errors="coerce").dropna()
    if values.empty:
        return None
    q = values.quantile([0.5, 0.95, 0.99])
    return {"n": int(len(values)), "p50": round(float(q[0.5]), 3), "p95": round(float(q[0.95]), 3),
            "p99": round(float(q[0.99]), 3), "max": round(float(values.max()), 3),
            "mean": round(float(values.mean()), 3)}


def _payload(raw: Any) -> dict:
    try:
        value = json.loads(raw) if isinstance(raw, str) else {}
        return value if isinstance(value, dict) else {}
    except ValueError:
        return {}


def check(lake: Lakehouse, manifest: dict, quick: bool = False) -> dict:
    """Outcome of every event of the manifest. Tables are read only from the run start - 10 min on."""
    events = pd.DataFrame(manifest["events"])  # id, topic, expect, copies, acked
    ids = set(events["id"])
    since = datetime.fromisoformat(manifest["started_at"]).astimezone(timezone.utc) - timedelta(minutes=10)
    lake.refresh()
    if lake.table("bronze") is None:
        reason = lake.errors.get("bronze", "not a Delta table (yet)")
        if quick:  # while waiting for the pipeline: nothing arrived yet, keep polling
            return {"checked_at": datetime.now(timezone.utc).isoformat(), "events": int(len(events)),
                    "bronze_found": 0, "processed": 0, "missing": int((events["expect"] != "denied").sum()),
                    "bronze_error": reason}
        # Never report a table we cannot read as lost events.
        raise RuntimeError(f"Bronze table not readable at {lake.paths['bronze']}: "
                           f"{lake.errors.get('bronze', 'not a Delta table (yet)')}")

    bronze = lake.read("bronze", ["topic", "event_id", "kafka_timestamp", "ingested_at", "raw_value"],
                       since=since, time_column="ingested_at")
    bronze = bronze[bronze["event_id"].isin(ids)]
    bronze_counts = bronze.groupby("event_id").size()

    silver_parts = []
    for topic, table in SILVER.items():
        frame = lake.read(table, ["event_id", "measurement_valid", "ingested_at"], since=since, time_column="ingested_at")
        frame = frame[frame["event_id"].isin(ids)]
        frame["topic"] = topic
        silver_parts.append(frame)
    silver = pd.concat(silver_parts, ignore_index=True) if silver_parts else pd.DataFrame(
        columns=["event_id", "measurement_valid", "ingested_at", "topic"])
    silver_counts = silver.groupby("event_id").size()
    flagged = set(silver.loc[~silver["measurement_valid"].fillna(True).astype(bool), "event_id"])

    quarantine = lake.read("quarantine", ["event_id", "quarantine_reason", "ingested_at"], since=since,
                           time_column="ingested_at")
    quarantine = quarantine[quarantine["event_id"].isin(ids)]
    reasons = quarantine.groupby("event_id")["quarantine_reason"].first()

    def observed(row) -> str:
        event_id = row["id"]
        if event_id in reasons.index:
            return f"quarantine:{reasons[event_id]}"
        if event_id in silver_counts.index:
            return "silver_flagged" if event_id in flagged else "silver"
        if event_id in bronze_counts.index:
            return "bronze_only"
        return "missing"

    events["bronze_rows"] = events["id"].map(bronze_counts).fillna(0).astype(int)
    events["silver_rows"] = events["id"].map(silver_counts).fillna(0).astype(int)
    events["observed"] = events.apply(observed, axis=1)
    reached = events[events["expect"] != "denied"]
    result: dict[str, Any] = {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "events": int(len(events)),
        "bronze_found": int((reached["bronze_rows"] > 0).sum()),
        "processed": int(reached["observed"].isin(["silver", "silver_flagged"]).sum()
                         + reached["observed"].str.startswith("quarantine:").sum()),
        "missing": int((reached["observed"] == "missing").sum()),
    }
    if quick:
        return result

    matrix = events.groupby(["expect", "observed"]).size()
    result["outcomes"] = {f"{expect} -> {observed}": int(count) for (expect, observed), count in matrix.items()}
    wrong = events[(events["expect"] != events["observed"])
                   & ~((events["expect"] == "denied") & (events["observed"] == "missing"))]
    result["wrong"] = int(len(wrong))
    result["missing_ids"] = reached.loc[reached["observed"] == "missing", "id"].head(20000).tolist()
    result["wrong_samples"] = wrong.head(20)[["id", "topic", "expect", "observed"]].to_dict("records")
    denied_leaked = events[(events["expect"] == "denied") & (events["bronze_rows"] > 0)]
    result["denied_leaked"] = int(len(denied_leaked))
    copies = events.set_index("id")["copies"]
    result["bronze_rows"] = int(events["bronze_rows"].sum())
    result["bronze_extra_copies"] = int((events["bronze_rows"] - events["copies"]).clip(lower=0).sum())
    result["silver_duplicates"] = int((events["silver_rows"] > 1).sum())
    result["duplicates_sent"] = int((copies > 1).sum())
    result["duplicates_removed"] = int(((events["copies"] > 1) & (events["bronze_rows"] > 1) & (events["silver_rows"] == 1)).sum())

    # Per-hop latency of the first copy of each event in Bronze.
    first = bronze.sort_values("ingested_at").drop_duplicates("event_id")
    payloads = first["raw_value"].map(_payload)
    sent = pd.to_datetime(payloads.map(lambda p: p.get("sent_at")), utc=True, errors="coerce", format="ISO8601")
    iot = pd.to_datetime(payloads.map(lambda p: p.get("iot_received_at_ms")), unit="ms", utc=True, errors="coerce")
    kafka = pd.to_datetime(first["kafka_timestamp"], utc=True)
    ingested = pd.to_datetime(first["ingested_at"], utc=True)
    deltas = {"sent_to_iot": iot - sent, "iot_to_kafka": kafka - iot, "kafka_to_bronze": ingested - kafka,
              "sent_to_bronze": ingested - sent}
    result["latency_s"] = {hop: _quantiles(delta.dt.total_seconds()) for hop, delta in deltas.items()}
    result["iot_provenance_pct"] = round(float(payloads.map(lambda p: "ingest_client_id" in p).mean() * 100), 1) \
        if len(payloads) else None
    if not first.empty:
        result["bronze_window"] = {"first_ingested": str(ingested.min()), "last_ingested": str(ingested.max())}
    if not silver.empty:
        result["silver_last_ingested"] = str(pd.to_datetime(silver["ingested_at"], utc=True).max())

    # Gold and region_daily built from this run's event time.
    event_start = pd.Timestamp(manifest["event_time_first"]).tz_convert("UTC").floor("h")
    gold = lake.read("gold", ["farm_id", "block_id", "window_start", "valid_count", "soil_moisture_avg"],
                     since=event_start.to_pydatetime(), time_column="window_start")
    alerts = lake.read("alerts", ["alert_type", "window_start"], since=event_start.to_pydatetime(), time_column="window_start")
    region = lake.read("region", ["day", "computed_at", "risk_published"])
    result["gold"] = {
        "rows": int(len(gold)),
        "blocks": int(gold["block_id"].nunique()) if not gold.empty else 0,
        "hours": int(gold["window_start"].nunique()) if not gold.empty else 0,
        "valid_readings": int(pd.to_numeric(gold["valid_count"], errors="coerce").sum()) if not gold.empty else 0,
        "alerts": int(len(alerts)),
        "version": lake.status("gold"),
    }
    result["region_daily"] = {
        "days": int(len(region)),
        "last_day": str(region["day"].max()) if not region.empty else None,
        "computed_at": str(region["computed_at"].max()) if not region.empty else None,
        "version": lake.status("region"),
    }
    result["tables"] = {name: lake.status(name) for name in ("bronze", "soil", "weather", "activities", "quarantine")}
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.bench_verify")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("offsets")
    run = sub.add_parser("check")
    run.add_argument("--manifest", required=True)
    run.add_argument("--out", required=True)
    run.add_argument("--quick", action="store_true")
    args = parser.parse_args(argv)
    settings = load_settings()
    region = settings.region

    if args.command == "offsets":
        print(json.dumps(end_offsets(settings.kafka_bootstrap, settings.kafka_auth, region)))
        return 0

    manifest = read_json(args.manifest, region)
    lake = Lakehouse(resolve_root(settings.storage_root))
    result = check(lake, manifest, quick=args.quick)
    result["label"] = manifest.get("label")
    write_json(args.out, result, region)
    print(json.dumps({key: result[key] for key in ("events", "bronze_found", "processed", "missing")}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
