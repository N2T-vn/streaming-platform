"""Read-only tools of the AgriStream assistant, bound to one tenant.

The tenant is fixed when ``TenantTools`` is created and is never a tool argument, so the language model cannot
ask for another tenant's data. Every tool:

- reads only the reference data in ``data/reference`` and the Gold tables of the lakehouse;
- answers ``{"error": "forbidden"}`` for a block that does not belong to the tenant (unknown blocks too, so the
  existence of other farms' blocks is not revealed) and ``{"error": "no_data"}`` when there is nothing to show;
- returns plain JSON-serialisable values; numeric results carry ``as_of`` (the end of the newest Gold hour used).

There is no tool that runs free SQL, and nothing here writes.
"""

from __future__ import annotations

import json
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_REFERENCE_DIR = REPO_ROOT / "data" / "reference"
DEFAULT_STORAGE_ROOT = "data/lakehouse-local-delta"  # same default as the Spark jobs (services/spark-jobs/common.py)
VN = timezone(timedelta(hours=7))

# Same mapping as TENANT_BY_FARM in services/spark-jobs/common.py (a test keeps them equal).
TENANT_BY_FARM = {
    "DT-TMU-01": "TEN-001",
    "DT-CLA-02": "TEN-002",
    "DT-LVO-03": "TEN-003",
}

GOLD_HOURLY = "gold/block_hourly_metrics"
GOLD_ALERTS = "gold/block_alerts"

METRICS = {
    "soil_moisture_avg": "average soil moisture (%)",
    "soil_moisture_min": "minimum soil moisture (%)",
    "soil_moisture_max": "maximum soil moisture (%)",
    "soil_temp_avg": "average soil temperature (°C)",
    "soil_ec_avg": "average soil electrical conductivity (dS/m)",
    "air_temp_avg": "average air temperature at the farm station (°C)",
    "rain_sum_mm": "rain in the hour at the farm station (mm)",
    "soil_completeness_pct": "share of expected soil readings received (%)",
}
ALERT_TYPES = ("drought_at_flowering", "waterlogging")
MAX_POINTS = 168  # one week of hourly values
MAX_ALERTS = 50
DROUGHT_DEPLETION_FRACTION = 0.5  # same thresholds as services/spark-jobs/agronomy.py
WATERLOGGING_MARGIN_PCT = 10.0


class ToolError(Exception):
    """An error returned to the model as {"error": code, ...}."""

    def __init__(self, code: str, detail: str = ""):
        super().__init__(code)
        self.code = code
        self.detail = detail


# -- lakehouse access ------------------------------------------------------------------------------------------
def resolve_root(value: Optional[str] = None) -> str:
    """Local directory (relative paths are taken from the repository root) or s3://bucket/prefix."""
    value = (value or os.getenv("AGENT_STORAGE_ROOT") or DEFAULT_STORAGE_ROOT).strip()
    if value.startswith("s3a://"):
        value = "s3://" + value[len("s3a://"):]
    if value.startswith("s3://"):
        return value.rstrip("/")
    path = Path(value)
    if not path.is_absolute():
        path = REPO_ROOT / path
    return str(path.resolve())


def storage_options(root: str) -> dict[str, str]:
    if not root.startswith("s3://"):
        return {}
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        if name in os.environ and not os.environ[name].strip():
            del os.environ[name]  # an empty key would hide the instance role / profile from delta-rs
    return {"AWS_REGION": os.getenv("AWS_REGION", "ap-southeast-1")}


class GoldReader:
    """Reads a Gold table with delta-rs, filtered by tenant at the source (row filter pushed into the scan)."""

    def __init__(self, root: str):
        self.root = root
        self.options = storage_options(root)

    def read(self, table: str, tenant_id: str, block_ids: Optional[list[str]] = None) -> pd.DataFrame:
        from deltalake import DeltaTable

        path = f"{self.root}/{table}"
        try:
            delta = DeltaTable(path, storage_options=self.options)
        except Exception:  # table not written yet
            return pd.DataFrame()
        import pyarrow.compute as pc

        dataset = delta.to_pyarrow_dataset()
        if "tenant_id" not in dataset.schema.names:
            raise ToolError("no_data", f"{table} has no tenant_id column")
        condition = pc.field("tenant_id") == tenant_id
        if block_ids:
            condition = condition & pc.field("block_id").isin(block_ids)
        return dataset.to_table(filter=condition).to_pandas()


# -- helpers ---------------------------------------------------------------------------------------------------
def _local(value: Any) -> Optional[str]:
    """ISO time in Vietnam time (UTC+07:00), None for missing values."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    stamp = pd.Timestamp(value)
    if pd.isna(stamp):
        return None
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize("UTC")
    return stamp.tz_convert(VN).isoformat(timespec="minutes")


def _number(value: Any, digits: int = 2) -> Optional[float]:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return round(float(value), digits)


def _parse_time(value: Optional[str], end_of_day: bool = False) -> Optional[pd.Timestamp]:
    """Accept YYYY-MM-DD (whole day, Vietnam time) or an ISO date-time; naive times are Vietnam time."""
    if not value:
        return None
    try:
        if len(value) == 10:
            day = date.fromisoformat(value)
            stamp = datetime.combine(day, datetime.min.time(), VN)
            if end_of_day:
                stamp += timedelta(days=1)
            return pd.Timestamp(stamp)
        stamp = pd.Timestamp(value)
    except ValueError as error:
        raise ToolError("bad_arguments", f"cannot read time {value!r}: {error}") from error
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize(VN)
    return stamp


def _utc(series: pd.Series) -> pd.Series:
    series = pd.to_datetime(series)
    return series.dt.tz_localize("UTC") if series.dt.tz is None else series.dt.tz_convert("UTC")


# -- the tools -------------------------------------------------------------------------------------------------
class TenantTools:
    def __init__(self, tenant_id: str, storage_root: Optional[str] = None,
                 reference_dir: Optional[Path] = None, reader: Optional[GoldReader] = None):
        if tenant_id not in TENANT_BY_FARM.values():
            raise ValueError(f"unknown tenant {tenant_id!r}")
        self.tenant_id = tenant_id
        reference = Path(reference_dir or DEFAULT_REFERENCE_DIR)
        self.reference_dir = reference
        self.reader = reader or GoldReader(resolve_root(storage_root))
        farms = json.loads((reference / "farms.json").read_text(encoding="utf-8"))["farms"]
        blocks = json.loads((reference / "blocks.json").read_text(encoding="utf-8"))["blocks"]
        varieties = json.loads((reference / "varieties.json").read_text(encoding="utf-8"))["varieties"]
        self.protocol = json.loads((reference / "protocol.json").read_text(encoding="utf-8"))
        self.season = json.loads((reference / "season.json").read_text(encoding="utf-8"))
        self.varieties = {variety["code"]: variety for variety in varieties}
        self.farms = {farm["farm_id"]: farm for farm in farms if TENANT_BY_FARM.get(farm["farm_id"]) == tenant_id}
        self.blocks = {block["block_id"]: block for block in blocks if block["farm_id"] in self.farms}

    # The dispatcher used by the agent loop: name -> callable taking keyword arguments.
    def registry(self) -> dict[str, Callable[..., dict]]:
        return {
            "list_blocks": self.list_blocks,
            "get_block_status": self.get_block_status,
            "get_hourly_history": self.get_hourly_history,
            "get_alerts": self.get_alerts,
            "lookup_protocol": self.lookup_protocol,
        }

    def call(self, name: str, arguments: dict) -> dict:
        """Run one tool and always return a JSON-serialisable dict (errors included)."""
        tool = self.registry().get(name)
        if tool is None:
            return {"error": "unknown_tool", "tool": name}
        arguments = {key: value for key, value in (arguments or {}).items() if not str(key).startswith("_")}
        try:
            return tool(**arguments)
        except ToolError as error:
            return {"error": error.code, **({"detail": error.detail} if error.detail else {})}
        except TypeError as error:  # unexpected or missing arguments
            return {"error": "bad_arguments", "detail": str(error)}

    # -- access check -----------------------------------------------------------------------------------------
    def _block(self, block_id: str) -> dict:
        block = self.blocks.get(str(block_id).strip())
        if block is None:
            raise ToolError("forbidden")  # outside the tenant, or unknown: same answer
        return block

    def _thresholds(self, block: dict) -> dict:
        fc, wp = float(block["field_capacity_pct"]), float(block["wilting_point_pct"])
        return {"wilting_point_pct": wp, "drought_threshold_pct": round(wp + DROUGHT_DEPLETION_FRACTION * (fc - wp), 1),
                "field_capacity_pct": fc, "waterlogging_threshold_pct": round(fc + WATERLOGGING_MARGIN_PCT, 1)}

    def _stage_on(self, block: dict, day: date) -> tuple[int, str]:
        das = (day - date.fromisoformat(block["sowing_date"])).days
        stages = self.varieties.get(block["variety_code"], {}).get("stages", [])
        if das < 0:
            return das, "pre_sowing"
        for stage in stages:
            if stage["from_das"] <= das <= stage["to_das"]:
                return das, stage["stage"]
        return das, "post_harvest"

    # -- tools ------------------------------------------------------------------------------------------------
    def list_blocks(self) -> dict:
        """The farms and blocks (plots) of the tenant with variety, sowing date, soil and moisture thresholds."""
        farms = []
        for farm in self.farms.values():
            blocks = []
            for block in (b for b in self.blocks.values() if b["farm_id"] == farm["farm_id"]):
                variety = self.varieties.get(block["variety_code"], {})
                blocks.append({
                    "block_id": block["block_id"], "name": block["name"], "area_ha": block["area_ha"],
                    "variety_code": block["variety_code"], "variety_name": variety.get("name"),
                    "sowing_date": block["sowing_date"], "soil_type": block["soil_type"], "drainage": block["drainage"],
                    "has_sensor": bool(block.get("node_id")), **self._thresholds(block),
                })
            farms.append({"farm_id": farm["farm_id"], "name": farm["name"], "district": farm["district"],
                          "province": farm["province"], "blocks": blocks})
        return {"season": self.season.get("name"), "farms": farms}

    def get_block_status(self, block_id: str) -> dict:
        """Newest Gold hour of one block, its crop stage, moisture relative to the thresholds and recent alerts."""
        block = self._block(block_id)
        gold = self.reader.read(GOLD_HOURLY, self.tenant_id, [block["block_id"]])
        if gold.empty:
            raise ToolError("no_data", "no hourly metrics for this block yet")
        gold = gold.assign(_start=_utc(gold["window_start"])).sort_values("_start")
        row = gold.iloc[-1]
        thresholds = self._thresholds(block)
        moisture = _number(row.get("soil_moisture_avg"), 1)
        if moisture is None:
            moisture_state = "unknown"
        elif moisture < thresholds["wilting_point_pct"]:
            moisture_state = "below_wilting_point"
        elif moisture < thresholds["drought_threshold_pct"]:
            moisture_state = "dry"
        elif moisture >= thresholds["waterlogging_threshold_pct"]:
            moisture_state = "waterlogged"
        else:
            moisture_state = "adequate"
        end = row.get("window_end", row["_start"] + pd.Timedelta(hours=1))
        stage = row.get("crop_stage") if "crop_stage" in gold.columns else None
        das = row.get("days_after_sowing") if "days_after_sowing" in gold.columns else None
        if stage is None or (isinstance(stage, float) and pd.isna(stage)):
            das, stage = self._stage_on(block, row["_start"].tz_convert(VN).date())
        alerts = self.get_alerts(block_id=block["block_id"], since_hours=24, _as_of=pd.Timestamp(end))
        return {
            "block_id": block["block_id"], "name": block["name"], "variety_code": block["variety_code"],
            "hour_start": _local(row["_start"]), "as_of": _local(end),
            "crop_stage": stage, "days_after_sowing": int(das) if das is not None and not pd.isna(das) else None,
            "soil_moisture_avg": moisture, "soil_moisture_min": _number(row.get("soil_moisture_min"), 1),
            "soil_moisture_max": _number(row.get("soil_moisture_max"), 1),
            "soil_temp_avg": _number(row.get("soil_temp_avg"), 1), "soil_ec_avg": _number(row.get("soil_ec_avg")),
            "soil_completeness_pct": _number(row.get("soil_completeness_pct"), 0),
            "air_temp_avg": _number(row.get("air_temp_avg"), 1), "rain_sum_mm": _number(row.get("rain_sum_mm"), 1),
            "moisture_state": moisture_state, **thresholds,
            "alerts_last_24h": alerts.get("alerts", []),
        }

    def get_hourly_history(self, block_id: str, metric: str = "soil_moisture_avg", start: Optional[str] = None,
                           end: Optional[str] = None, hours: int = 24) -> dict:
        """Hourly values of one metric for one block; without start/end the newest ``hours`` hours (max 168)."""
        block = self._block(block_id)
        if metric not in METRICS:
            raise ToolError("bad_arguments", f"metric must be one of {sorted(METRICS)}")
        gold = self.reader.read(GOLD_HOURLY, self.tenant_id, [block["block_id"]])
        if gold.empty or metric not in gold.columns:
            raise ToolError("no_data")
        gold = gold.assign(_start=_utc(gold["window_start"])).sort_values("_start")
        lower, upper = _parse_time(start), _parse_time(end, end_of_day=True)
        if lower is not None:
            gold = gold[gold["_start"] >= lower]
        if upper is not None:
            gold = gold[gold["_start"] < upper]
        if lower is None:
            gold = gold.tail(max(1, min(int(hours), MAX_POINTS)))
        gold = gold.head(MAX_POINTS)
        values = gold[["_start", metric]].dropna()
        if values.empty:
            raise ToolError("no_data", "no values in this period")
        series = values[metric].astype(float)
        last_end = values["_start"].iloc[-1] + pd.Timedelta(hours=1)
        return {
            "block_id": block["block_id"], "metric": metric, "description": METRICS[metric],
            "from": _local(values["_start"].iloc[0]), "to": _local(last_end), "as_of": _local(last_end),
            "points": [{"hour": _local(t), "value": _number(v)} for t, v in zip(values["_start"], series)],
            "summary": {"count": int(series.size), "min": _number(series.min()), "max": _number(series.max()),
                        "mean": _number(series.mean())},
        }

    def get_alerts(self, block_id: Optional[str] = None, alert_type: Optional[str] = None,
                   start: Optional[str] = None, end: Optional[str] = None, since_hours: Optional[int] = None,
                   _as_of: Optional[pd.Timestamp] = None) -> dict:
        """Drought-at-flowering and waterlogging alerts of the tenant, newest first (optionally one block)."""
        block_ids = [self._block(block_id)["block_id"]] if block_id else list(self.blocks)
        if alert_type and alert_type not in ALERT_TYPES:
            raise ToolError("bad_arguments", f"alert_type must be one of {list(ALERT_TYPES)}")
        alerts = self.reader.read(GOLD_ALERTS, self.tenant_id, block_ids)
        if alerts.empty:
            return {"alerts": [], "count": 0}
        alerts = alerts.assign(_at=_utc(alerts["detected_at"])).sort_values("_at", ascending=False)
        if alert_type:
            alerts = alerts[alerts["alert_type"] == alert_type]
        lower, upper = _parse_time(start), _parse_time(end, end_of_day=True)
        if since_hours:
            anchor = _as_of if _as_of is not None else alerts["_at"].max()
            lower = pd.Timestamp(anchor) - pd.Timedelta(hours=int(since_hours))
        if lower is not None:
            alerts = alerts[alerts["_at"] >= lower]
        if upper is not None:
            alerts = alerts[alerts["_at"] < upper]
        rows = []
        for _, alert in alerts.head(MAX_ALERTS).iterrows():
            evidence = alert.get("evidence_json")
            try:
                evidence = json.loads(evidence) if isinstance(evidence, str) else None
            except ValueError:
                evidence = None
            rows.append({"block_id": alert["block_id"], "alert_type": alert["alert_type"],
                         "severity": alert.get("severity"), "detected_at": _local(alert["_at"]),
                         "message": alert.get("message"), "evidence": evidence})
        return {"alerts": rows, "count": len(rows)}

    def lookup_protocol(self, activity_type: Optional[str] = None, block_id: Optional[str] = None) -> dict:
        """Cultivation protocol steps (all, or one activity type); with block_id also the due dates for that block."""
        steps = self.protocol.get("activities", [])
        if activity_type:
            steps = [step for step in steps if step["activity_type"] == activity_type]
            if not steps:
                known = sorted({step["activity_type"] for step in self.protocol.get("activities", [])})
                raise ToolError("bad_arguments", f"activity_type must be one of {known}")
        block = self._block(block_id) if block_id else None
        out = []
        for step in steps:
            item = {key: value for key, value in step.items()}
            if block and isinstance(step.get("day_offset"), int):
                due = date.fromisoformat(block["sowing_date"]) + timedelta(days=step["day_offset"])
                item["due_date"] = due.isoformat()
            out.append(item)
        result: dict[str, Any] = {"protocol_version": self.protocol.get("protocol_version"),
                                  "source": self.protocol.get("_note"), "steps": out}
        if block:
            variety = self.varieties.get(block["variety_code"], {})
            result["block"] = {"block_id": block["block_id"], "sowing_date": block["sowing_date"],
                               "variety_code": block["variety_code"], "variety_name": variety.get("name"),
                               "growth_days": variety.get("growth_days"), "stages": variety.get("stages")}
        return result


# OpenAI tool schemas (function calling). No tenant parameter anywhere.
TOOL_SCHEMAS: list[dict] = [
    {"type": "function", "function": {
        "name": "list_blocks",
        "description": "List the user's farms and blocks (plots): name, area, variety, sowing date, soil, drainage, "
                       "whether a sensor is installed, and the drought / waterlogging moisture thresholds.",
        "parameters": {"type": "object", "properties": {}, "additionalProperties": False}}},
    {"type": "function", "function": {
        "name": "get_block_status",
        "description": "Current state of one block from the newest hourly Gold row: soil moisture and temperature, "
                       "EC, rain and air temperature, crop stage, days after sowing, moisture state compared with the "
                       "thresholds, and alerts of the last 24 hours. Includes as_of.",
        "parameters": {"type": "object", "properties": {
            "block_id": {"type": "string", "description": "Block ID, e.g. DT-TMU-01-B03 (get it from list_blocks)"}},
            "required": ["block_id"], "additionalProperties": False}}},
    {"type": "function", "function": {
        "name": "get_hourly_history",
        "description": "Hourly values of one metric for one block, with min/max/mean. Without start/end it returns "
                       "the newest `hours` hours (default 24, at most 168).",
        "parameters": {"type": "object", "properties": {
            "block_id": {"type": "string"},
            "metric": {"type": "string", "enum": sorted(METRICS)},
            "start": {"type": "string", "description": "YYYY-MM-DD or ISO date-time, Vietnam time"},
            "end": {"type": "string", "description": "YYYY-MM-DD (inclusive day) or ISO date-time, Vietnam time"},
            "hours": {"type": "integer", "minimum": 1, "maximum": MAX_POINTS}},
            "required": ["block_id", "metric"], "additionalProperties": False}}},
    {"type": "function", "function": {
        "name": "get_alerts",
        "description": "Agronomic alerts (drought_at_flowering, waterlogging) of the user's blocks, newest first; "
                       "optionally for one block, one type or a period.",
        "parameters": {"type": "object", "properties": {
            "block_id": {"type": "string"},
            "alert_type": {"type": "string", "enum": list(ALERT_TYPES)},
            "start": {"type": "string", "description": "YYYY-MM-DD or ISO date-time, Vietnam time"},
            "end": {"type": "string", "description": "YYYY-MM-DD (inclusive day) or ISO date-time, Vietnam time"}},
            "additionalProperties": False}}},
    {"type": "function", "function": {
        "name": "lookup_protocol",
        "description": "Sesame cultivation protocol: recommended steps (land preparation, fertilising, sowing, "
                       "thinning, top dressing, weeding, pest scouting, irrigation, harvest) with timing in days after "
                       "sowing and amounts. With block_id, adds the due dates and the variety's growth stages.",
        "parameters": {"type": "object", "properties": {
            "activity_type": {"type": "string", "enum": ["land_prep", "basal_fertilizing", "sowing", "thinning",
                                                          "top_dressing", "weeding", "pest_scouting", "irrigation",
                                                          "harvest"]},
            "block_id": {"type": "string"}},
            "additionalProperties": False}}},
]
