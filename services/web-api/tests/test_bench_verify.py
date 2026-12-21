"""app.bench_verify: the read-back cloudbench runs on the Spark EC2, against a small Delta lakehouse."""

import gzip
import json
from datetime import datetime, timedelta, timezone

import pandas as pd
from deltalake import write_deltalake

from app.bench_verify import check, read_json, write_json
from app.lakehouse import Lakehouse

NOW = datetime(2026, 12, 13, 2, 0, tzinfo=timezone.utc)


def bronze_row(event_id, topic="soil-readings", seconds=0):
    sent = NOW + timedelta(seconds=seconds)
    raw = {"event_id": event_id, "farm_id": "DT-TMU-01", "sent_at": sent.isoformat(),
           "iot_received_at_ms": int((sent + timedelta(milliseconds=80)).timestamp() * 1000),
           "ingest_client_id": "DT-TMU-01"}
    return {"topic": topic, "event_id": event_id, "kafka_timestamp": sent + timedelta(milliseconds=150),
            "ingested_at": sent + timedelta(seconds=6), "raw_value": json.dumps(raw)}


def build(root):
    bronze = [bronze_row(i, seconds=n) for n, i in enumerate(["a", "b", "b", "c", "d", "f"])]
    soil = [{"event_id": "a", "measurement_valid": True, "ingested_at": NOW},
            {"event_id": "b", "measurement_valid": True, "ingested_at": NOW},
            {"event_id": "c", "measurement_valid": False, "ingested_at": NOW}]
    weather = [{"event_id": "zz-other-run", "measurement_valid": True, "ingested_at": NOW}]
    quarantine = [{"event_id": "d", "quarantine_reason": "unsupported_schema_version", "ingested_at": NOW}]
    gold = [{"farm_id": "DT-TMU-01", "block_id": "DT-TMU-01-B01", "window_start": NOW.replace(minute=0),
             "valid_count": 12, "soil_moisture_avg": 33.0}]
    for name, rows in {"bronze/events": bronze, "silver/soil_readings": soil, "silver/weather_readings": weather,
                       "quarantine": quarantine, "gold/block_hourly_metrics": gold}.items():
        write_deltalake(str(root / name), pd.DataFrame(rows), mode="overwrite")


MANIFEST = {
    "label": "t", "started_at": NOW.isoformat(), "event_time_first": "2026-12-13T09:00:00+07:00",
    "events": [
        {"id": "a", "topic": "soil-readings", "expect": "silver", "copies": 1, "acked": True},
        {"id": "b", "topic": "soil-readings", "expect": "silver", "copies": 2, "acked": True},
        {"id": "c", "topic": "soil-readings", "expect": "silver_flagged", "copies": 1, "acked": True},
        {"id": "d", "topic": "soil-readings", "expect": "quarantine:unsupported_schema_version", "copies": 1, "acked": True},
        {"id": "e", "topic": "soil-readings", "expect": "silver", "copies": 1, "acked": True},
        {"id": "f", "topic": "soil-readings", "expect": "silver", "copies": 1, "acked": True},
        {"id": "g", "topic": "soil-readings", "expect": "denied", "copies": 1, "acked": False},
    ],
}


def test_check_classifies_every_event(tmp_path):
    build(tmp_path)
    result = check(Lakehouse(str(tmp_path)), MANIFEST)
    assert result["events"] == 7 and result["bronze_found"] == 5 and result["missing"] == 1
    assert result["missing_ids"] == ["e"]
    assert result["outcomes"]["silver -> silver"] == 2
    assert result["outcomes"]["silver -> bronze_only"] == 1
    assert result["outcomes"]["silver_flagged -> silver_flagged"] == 1
    assert result["outcomes"]["quarantine:unsupported_schema_version -> quarantine:unsupported_schema_version"] == 1
    assert result["wrong"] == 2 and result["denied_leaked"] == 0
    assert result["duplicates_sent"] == 1 and result["duplicates_removed"] == 1 and result["silver_duplicates"] == 0
    latency = result["latency_s"]
    assert latency["sent_to_iot"]["p50"] == 0.08 and latency["iot_to_kafka"]["p50"] == 0.07
    assert latency["kafka_to_bronze"]["p50"] == 5.85 and latency["sent_to_bronze"]["max"] == 6.0
    assert result["iot_provenance_pct"] == 100.0
    assert result["gold"]["rows"] == 1 and result["region_daily"]["days"] == 0


def test_quick_check_counts_only(tmp_path):
    build(tmp_path)
    result = check(Lakehouse(str(tmp_path)), MANIFEST, quick=True)
    assert result == {**{k: result[k] for k in ("checked_at",)}, "events": 7, "bronze_found": 5, "processed": 4, "missing": 1}


def test_json_files_round_trip(tmp_path):
    path = tmp_path / "m.json.gz"
    path.write_bytes(gzip.compress(json.dumps(MANIFEST).encode()))
    assert read_json(str(path), "ap-southeast-1")["label"] == "t"
    write_json(str(tmp_path / "out.json"), {"x": 1}, "ap-southeast-1")
    assert json.loads((tmp_path / "out.json").read_text()) == {"x": 1}
