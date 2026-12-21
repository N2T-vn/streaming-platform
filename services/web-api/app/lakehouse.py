"""Read-only access to the Delta tables that S1/S2/B1 write (local directory or S3).

Each refresh brings every table to its latest version by reading only the new
commits (update_incremental); reads are cached per table version, so a refresh
with no new commit costs a few small log requests and no Parquet reads.
"""

from __future__ import annotations

import json
import os
import threading
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable

from .config import REPO_ROOT
from .reference import CROP_STAGES, Farm, Reference, farm_of

TOPICS = ("soil-readings", "weather-readings", "farm-activities")
HOPS = ("sent_to_iot", "iot_to_kafka", "kafka_to_bronze", "sent_to_bronze")


def resolve_root(value: str) -> str:
    value = value.strip()
    if value == "s3":
        bucket = os.getenv("LAKEHOUSE_BUCKET", "").strip()
        prefix = os.getenv("LAKEHOUSE_PREFIX", "").strip().strip("/")
        if not bucket or "CHANGE-ME" in bucket or not prefix:
            raise ValueError("Cần LAKEHOUSE_BUCKET (tên bucket thật) và LAKEHOUSE_PREFIX trong .env")
        return f"s3://{bucket}/{prefix}"
    if value.startswith("s3a://"):
        return "s3://" + value[len("s3a://"):]
    if value.startswith("s3://"):
        return value.rstrip("/")
    path = Path(value)
    if not path.is_absolute():
        path = (Path.cwd() / path) if (Path.cwd() / path).exists() else (REPO_ROOT / path)
    return str(path.resolve())


def drop_empty_aws_keys() -> None:
    """docker compose passes unset keys as "" (AWS_ACCESS_KEY_ID: ${AWS_ACCESS_KEY_ID:-}). delta-rs then uses
    the empty static key instead of the EC2 instance role and every table looks absent, so remove them."""
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        if name in os.environ and not os.environ[name].strip():
            del os.environ[name]


def storage_options(root: str) -> dict[str, str]:
    # Credentials: AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY locally, the instance role on EC2.
    if not root.startswith("s3://"):
        return {}
    drop_empty_aws_keys()
    return {"AWS_REGION": os.getenv("AWS_REGION", "ap-southeast-1")}


def table_paths(root: str) -> dict[str, str]:
    return {
        "bronze": f"{root}/bronze/events",
        "soil": f"{root}/silver/soil_readings",
        "weather": f"{root}/silver/weather_readings",
        "activities": f"{root}/silver/farm_activities",
        "quarantine": f"{root}/quarantine",
        "gold": f"{root}/gold/block_hourly_metrics",
        "alerts": f"{root}/gold/block_alerts",
        "region": f"{root}/gold/region_daily",
    }


def epoch(value: Any) -> float | None:
    """Epoch seconds of a pandas/py timestamp (naive values are UTC), None for missing."""
    if value is None or (isinstance(value, float) and pd.isna(value)) or value is pd.NaT:
        return None
    try:
        stamp = pd.Timestamp(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(stamp):
        return None
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize("UTC")
    return stamp.timestamp()


def clean(value: Any) -> Any:
    """JSON-safe scalar: NaN/NA → None, numpy → Python, timestamps → epoch seconds."""
    if value is None:
        return None
    if isinstance(value, (pd.Timestamp, datetime)):
        return epoch(value)
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(value, "item"):
        return value.item()
    return value


def _quantiles(series: pd.Series) -> dict | None:
    series = series.dropna()
    if series.empty:
        return None
    return {"p50": round(float(series.median()), 3), "p95": round(float(series.quantile(0.95)), 3), "count": int(len(series))}


def _safe_json(value: Any) -> dict:
    try:
        parsed = json.loads(value) if isinstance(value, str) and value else {}
        return parsed if isinstance(parsed, dict) else {}
    except (TypeError, ValueError):
        return {}


class Lakehouse:
    def __init__(self, root: str, cache_entries: int = 256):
        self.root = root
        self.options = storage_options(root)
        self.paths = table_paths(root)
        self._tables: dict[str, DeltaTable] = {}
        self.errors: dict[str, str] = {}  # last open/refresh error per table
        self._cache: OrderedDict[tuple, pd.DataFrame] = OrderedDict()
        self._cache_entries = cache_entries
        self._lock = threading.RLock()

    # -- table access ---------------------------------------------------------------------

    def refresh(self) -> None:
        with self._lock:
            for name, path in self.paths.items():
                table = self._tables.get(name)
                try:
                    if table is not None:
                        table.update_incremental()
                    elif DeltaTable.is_deltatable(path, storage_options=self.options):
                        self._tables[name] = DeltaTable(path, storage_options=self.options)
                except Exception as error:  # table replaced or log unreadable: reopen next time
                    self._tables.pop(name, None)
                    self.errors[name] = f"{type(error).__name__}: {error}"[:500]
                else:
                    self.errors.pop(name, None)

    def table(self, name: str) -> DeltaTable | None:
        return self._tables.get(name)

    def status(self, name: str) -> dict:
        with self._lock:
            table = self.table(name)
            if table is None:
                return {"exists": False, "version": None, "last_commit": None}
            history = next(iter(table.history(1)), {})
            commit_ms = history.get("timestamp")
            return {"exists": True, "version": table.version(),
                    "last_commit": commit_ms / 1000 if commit_ms is not None else None}

    def read(self, name: str, columns: list[str], farm_id: str | None = None,
             since: datetime | None = None, time_column: str | None = None) -> pd.DataFrame:
        """Selected columns (all when empty) of one table, optionally one farm and rows with time_column >= since."""
        with self._lock:
            table = self.table(name)
            if table is None:
                return pd.DataFrame(columns=columns)
            key = (name, table.version(), tuple(columns), farm_id,
                   since.astimezone(timezone.utc).isoformat() if since else None, time_column)
            if key in self._cache:
                self._cache.move_to_end(key)
                return self._cache[key].copy()
            dataset = table.to_pyarrow_dataset()
            names = dataset.schema.names
            columns = list(columns) or list(names)
            expression = None
            if farm_id is not None and "farm_id" in names:
                expression = pc.field("farm_id") == farm_id
            if since is not None and time_column in names:
                field_type = dataset.schema.field(time_column).type
                bound = pa.scalar(since.astimezone(timezone.utc), type=pa.timestamp("us", tz="UTC")).cast(field_type)
                condition = pc.field(time_column) >= bound
                expression = condition if expression is None else expression & condition
            available = [column for column in columns if column in names]
            frame = dataset.to_table(columns=available, filter=expression).to_pandas()
            for column in columns:
                if column not in frame.columns:
                    frame[column] = None  # table written before the column existed
            self._cache[key] = frame
            if len(self._cache) > self._cache_entries:
                self._cache.popitem(last=False)
            return frame.copy()

    def max_time(self, name: str, column: str, farm_id: str | None = None) -> datetime | None:
        frame = self.read(name, [column], farm_id=farm_id)
        if frame.empty or frame[column].isna().all():
            return None
        value = epoch(frame[column].max())
        return datetime.fromtimestamp(value, timezone.utc) if value is not None else None


# -- views served by the API ----------------------------------------------------------------


def _soil_event(row: pd.Series) -> dict:
    return {
        "topic": "soil-readings", "source": "silver", "farm_id": row.get("farm_id"), "block_id": row.get("block_id"),
        "event_time": epoch(row.get("event_time")), "received_at": epoch(row.get("ingested_at")),
        "values": {name: clean(row.get(name)) for name in ("soil_moisture_pct", "soil_temp_c", "soil_ec_ds_m", "battery_v", "rssi_dbm")},
        "valid": bool(row.get("measurement_valid")) if row.get("measurement_valid") is not None else True,
        "gateway": clean(row.get("ingest_client_id")),
    }


def _weather_event(row: pd.Series) -> dict:
    return {
        "topic": "weather-readings", "source": "silver", "farm_id": row.get("farm_id"), "block_id": None,
        "event_time": epoch(row.get("event_time")), "received_at": epoch(row.get("ingested_at")),
        "values": {name: clean(row.get(name)) for name in ("air_temp_c", "air_rh_pct", "rain_mm", "wind_speed_ms", "solar_rad_wm2")},
        "valid": bool(row.get("measurement_valid")) if row.get("measurement_valid") is not None else True,
        "gateway": clean(row.get("ingest_client_id")),
    }


def recent_silver(lake: Lakehouse, farm_id: str, window_seconds: int) -> dict:
    """Latest and previous Silver reading per block/station, only rows S1 ingested recently.

    Used when the page opens (or the backend restarted) before the live stream has
    delivered a reading; when the pipeline is idle nothing is returned.
    """
    since = datetime.now(timezone.utc) - timedelta(seconds=window_seconds)
    soil_columns = ["farm_id", "block_id", "event_time", "ingested_at", "soil_moisture_pct", "soil_temp_c",
                    "soil_ec_ds_m", "battery_v", "rssi_dbm", "measurement_valid", "ingest_client_id"]
    weather_columns = ["farm_id", "event_time", "ingested_at", "air_temp_c", "air_rh_pct", "rain_mm",
                       "wind_speed_ms", "solar_rad_wm2", "measurement_valid", "ingest_client_id"]
    soil = lake.read("soil", soil_columns, farm_id, since, "ingested_at")
    weather = lake.read("weather", weather_columns, farm_id, since, "ingested_at")
    result: dict[str, Any] = {"soil": {}, "weather": None}
    if not soil.empty:
        for block_id, group in soil.sort_values("event_time").groupby("block_id"):
            latest = _soil_event(group.iloc[-1])
            previous = _soil_event(group.iloc[-2]) if len(group) > 1 else None
            result["soil"][block_id] = {"latest": latest, "previous": previous}
    if not weather.empty:
        ordered = weather.sort_values("event_time")
        result["weather"] = {"latest": _weather_event(ordered.iloc[-1]),
                             "previous": _weather_event(ordered.iloc[-2]) if len(ordered) > 1 else None}
    return result


def analytics(lake: Lakehouse, reference: Reference, farm: Farm, event_hours: int) -> dict:
    """Gold hourly metrics, agronomic alerts and recent farm activities of one farm."""
    gold_columns = ["block_id", "window_start", "window_end", "soil_moisture_avg", "soil_moisture_min",
                    "soil_moisture_max", "soil_temp_avg", "soil_completeness_pct", "weather_completeness_pct",
                    "air_temp_avg", "rain_sum_mm", "days_after_sowing", "crop_stage"]
    max_window = lake.max_time("gold", "window_start", farm.farm_id)
    gold = (lake.read("gold", gold_columns, farm.farm_id, max_window - timedelta(hours=event_hours), "window_start")
            if max_window else pd.DataFrame(columns=gold_columns))
    blocks: list[dict] = []
    hours: list[float] = []
    totals = {"hours": 0, "rain_sum_mm": None, "air_temp_avg": None, "incomplete_rows": 0}
    if not gold.empty:
        gold = gold.sort_values("window_start")
        hours = sorted({epoch(value) for value in gold["window_start"] if epoch(value) is not None})
        farm_hours = gold.drop_duplicates("window_start")
        totals = {
            "hours": len(hours),
            "rain_sum_mm": clean(pd.to_numeric(farm_hours["rain_sum_mm"], errors="coerce").sum(min_count=1)),
            "air_temp_avg": clean(pd.to_numeric(farm_hours["air_temp_avg"], errors="coerce").mean()),
            "incomplete_rows": int((pd.to_numeric(gold["soil_completeness_pct"], errors="coerce") < 100).sum()),
        }
        for block_id, group in gold.groupby("block_id"):
            latest = group.iloc[-1]
            series = {epoch(row.window_start): clean(row.soil_moisture_avg) for row in group.itertuples()}
            stage = latest.get("crop_stage")
            blocks.append({
                "block_id": block_id,
                "latest": {
                    "window_start": epoch(latest.get("window_start")), "window_end": epoch(latest.get("window_end")),
                    "soil_moisture_avg": clean(latest.get("soil_moisture_avg")),
                    "soil_moisture_min": clean(latest.get("soil_moisture_min")),
                    "soil_moisture_max": clean(latest.get("soil_moisture_max")),
                    "soil_temp_avg": clean(latest.get("soil_temp_avg")),
                    "rain_sum_mm": clean(latest.get("rain_sum_mm")),
                    "soil_completeness_pct": clean(latest.get("soil_completeness_pct")),
                    "weather_completeness_pct": clean(latest.get("weather_completeness_pct")),
                    "days_after_sowing": clean(latest.get("days_after_sowing")),
                    "crop_stage": CROP_STAGES.get(str(stage), clean(stage)),
                },
                "moisture_avg_period": clean(pd.to_numeric(group["soil_moisture_avg"], errors="coerce").mean()),
                "series": [series.get(hour) for hour in hours],
            })
    alerts = lake.read("alerts", ["detected_at", "block_id", "alert_type", "severity", "message"], farm.farm_id)
    alert_rows = []
    if not alerts.empty:
        for row in alerts.sort_values("detected_at", ascending=False).head(20).itertuples():
            alert_rows.append({"detected_at": epoch(row.detected_at), "block_id": row.block_id,
                               "alert_type": row.alert_type, "severity": row.severity, "message": clean(row.message)})
    activities = lake.read("activities", ["event_time", "block_id", "activity_type", "details_json"], farm.farm_id)
    activity_rows = []
    if not activities.empty:
        for row in activities.sort_values("event_time", ascending=False).head(8).itertuples():
            details = {k: v for k, v in _safe_json(row.details_json).items() if not isinstance(v, (list, dict))}
            activity_rows.append({"event_time": epoch(row.event_time), "block_id": row.block_id,
                                  "activity_type": row.activity_type, "details": details})
    return {
        "farm_id": farm.farm_id,
        "event_hours": event_hours,
        "gold": lake.status("gold"),
        "alerts_table": lake.status("alerts"),
        "hours": hours,
        "totals": totals,
        "blocks": blocks,
        "alerts": alert_rows,
        "alerts_summary": {"total": len(alerts), "critical": int((alerts["severity"] == "critical").sum()) if not alerts.empty else 0},
        "activities": activity_rows,
    }


def pipeline(lake: Lakehouse, farm: Farm, arrival_minutes: int) -> dict:
    """Arrivals and per-hop latency from Bronze, Delta versions, and data quality of one farm."""
    since = (datetime.now(timezone.utc) - timedelta(minutes=arrival_minutes)).replace(second=0, microsecond=0)
    bronze = lake.read("bronze", ["topic", "kafka_key", "kafka_timestamp", "ingested_at", "raw_value"],
                       since=since, time_column="ingested_at")
    payloads = bronze["raw_value"].map(_safe_json) if not bronze.empty else pd.Series(dtype=object)
    if not bronze.empty:
        mine = [farm_of(p.get("farm_id"), p.get("block_id"), key) == farm.farm_id
                for p, key in zip(payloads, bronze["kafka_key"])]
        bronze, payloads = bronze[mine], payloads[mine]
    now = datetime.now(timezone.utc)
    latency: dict[str, dict | None] = {hop: None for hop in HOPS}
    per_topic = {topic: 0 for topic in TOPICS}
    last_60 = 0
    if not bronze.empty:
        ingested = pd.to_datetime(bronze["ingested_at"], utc=True)
        kafka = pd.to_datetime(bronze["kafka_timestamp"], utc=True)
        sent = pd.to_datetime(payloads.map(lambda p: p.get("sent_at")), utc=True, errors="coerce", format="ISO8601")
        iot = pd.to_datetime(payloads.map(lambda p: p.get("iot_received_at_ms")), unit="ms", utc=True, errors="coerce")
        last_60 = int((ingested >= now - timedelta(seconds=60)).sum())
        for topic in TOPICS:
            per_topic[topic] = int((bronze["topic"] == topic).sum())
        deltas = {
            "sent_to_iot": iot - sent,
            "iot_to_kafka": kafka - iot.fillna(sent),
            "kafka_to_bronze": ingested - kafka,
            "sent_to_bronze": ingested - sent,
        }
        latency = {hop: _quantiles(delta.dt.total_seconds()) for hop, delta in deltas.items()}

    quality_columns = ["measurement_valid", "ingest_client_id"]
    soil = lake.read("soil", quality_columns, farm.farm_id)
    weather = lake.read("weather", quality_columns, farm.farm_id)
    activities = lake.read("activities", ["farm_id"], farm.farm_id)
    sources = pd.concat([frame for frame in (soil, weather) if not frame.empty], ignore_index=True) \
        if not (soil.empty and weather.empty) else pd.DataFrame(columns=quality_columns)
    quarantine = lake.read("quarantine", ["topic", "quarantine_reason", "farm_id", "raw_value", "kafka_key"])
    reasons: dict[str, int] = {}
    if not quarantine.empty:
        farms = [farm_id if isinstance(farm_id, str) and farm_id else farm_of(_safe_json(raw).get("farm_id"), _safe_json(raw).get("block_id"), key)
                 for farm_id, raw, key in zip(quarantine["farm_id"], quarantine["raw_value"], quarantine["kafka_key"])]
        quarantine = quarantine[[value == farm.farm_id for value in farms]]
        reasons = {str(k): int(v) for k, v in quarantine.groupby("quarantine_reason").size().sort_values(ascending=False).items()}
    via_iot = int(sources["ingest_client_id"].notna().sum()) if not sources.empty else 0
    flagged = int((~sources["measurement_valid"].fillna(True).astype(bool)).sum()) if not sources.empty else 0
    return {
        "farm_id": farm.farm_id,
        "arrival_minutes": arrival_minutes,
        "bronze_last_60s": last_60,
        "bronze_window": int(len(bronze)),
        "bronze_per_topic": per_topic,
        "latency": latency,
        "tables": {name: lake.status(name) for name in ("bronze", "soil", "weather", "gold", "alerts")},
        "quality": {
            "silver_rows": {"soil-readings": int(len(soil)), "weather-readings": int(len(weather)),
                            "farm-activities": int(len(activities))},
            "quarantine": int(sum(reasons.values())),
            "quarantine_reasons": reasons,
            "flagged": flagged,
            "via_iot_pct": round(via_iot / len(sources) * 100, 1) if len(sources) else None,
            "gateways": sorted(str(item) for item in sources["ingest_client_id"].dropna().unique()) if not sources.empty else [],
        },
    }
