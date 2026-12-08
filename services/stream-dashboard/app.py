"""AgriStream streaming dashboard.

A read-only view for the research demo. It reads the Bronze and Silver Delta
tables that S1/S2 update on every micro-batch (plus Gold when B1 has run) and
refreshes itself every few seconds, so new readings appear while the pipeline
is running. Everything is shown as numbers, one sample farm at a time: pick
Farm 1 or Farm 2 at the top of the page.

This is an internal view of the streaming platform, not the tenant-scoped
application for farm owners (docs/scope.md, section 4).

Storage root (DASHBOARD_STORAGE_ROOT):
  s3                      -> s3://$LAKEHOUSE_BUCKET/$LAKEHOUSE_PREFIX
  s3://... or s3a://...   -> that S3 location
  any other value         -> a local directory, e.g. data/lakehouse-local-delta
"""

from __future__ import annotations

import html
import json
import os
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import streamlit as st
from deltalake import DeltaTable

LOCAL_TZ = "Asia/Ho_Chi_Minh"
REPO_ROOT = Path(__file__).resolve().parents[2]
# The two sample farms the generator sends data for (services/replayer/generator.py).
DEFAULT_FARMS = "DT-TMU-01,DT-CLA-02"
TOPICS = {"soil-readings": "Đất", "weather-readings": "Thời tiết", "farm-activities": "Hoạt động"}
# Hops in the order data travels; the last one is the end-to-end total.
STAGES = ("Generator → IoT Core", "IoT Core → Kafka (MSK)", "Kafka → Bronze (S1)", "Tổng: gửi → Bronze")

# Same thresholds as services/spark-jobs/agronomy.py, so the block status here
# agrees with the alerts B1 writes to Gold.
DROUGHT_DEPLETION_FRACTION = 0.5
WATERLOGGING_MARGIN_PCT = 10.0

CROP_STAGES = {
    "germination": "Nảy mầm",
    "vegetative": "Thân lá",
    "flowering": "Ra hoa",
    "capsule": "Tạo quả",
    "ripening": "Chín",
}
ALERT_TYPES = {"drought_at_flowering": "Khô hạn khi ra hoa / tạo quả", "waterlogging": "Ngập úng"}
SEVERITY = {"critical": "Nghiêm trọng", "warning": "Cảnh báo"}
ACTIVITY_TYPES = {
    "irrigation": "Tưới nước",
    "fertilization": "Bón phân",
    "fertilizing": "Bón phân",
    "soil_test": "Kiểm tra đất",
    "pest_scouting": "Thăm đồng, sâu bệnh",
    "weeding": "Làm cỏ",
    "sowing": "Gieo hạt",
    "harvest": "Thu hoạch",
}

STATUS_STYLE = {
    "ok": ("Ổn định", "#1f7a3a", "#e6f4ea"),
    "watch": ("Cần theo dõi", "#9a6700", "#fff4d6"),
    "risk": ("Có rủi ro", "#b42318", "#fde8e7"),
    "nodata": ("Chưa có dữ liệu", "#5f6368", "#eef0f2"),
}

CSS = """
<style>
.as-farm {border:1px solid rgba(49,51,63,.15); border-radius:14px; padding:16px 20px; margin:4px 0 12px 0;}
.as-farm h3 {margin:0 0 2px 0; padding:0; font-size:1.45rem;}
.as-farm .meta {color:#5f6368; font-size:.92rem;}
.as-pill {display:inline-block; border-radius:999px; padding:2px 12px; font-size:.85rem; font-weight:600; margin-left:8px; vertical-align:middle;}
.as-block-title {font-weight:700; font-size:1.05rem; margin-bottom:2px;}
.as-sub {color:#5f6368; font-size:.85rem;}
.as-row {border-bottom:1px solid rgba(49,51,63,.08); padding:6px 0; font-size:.93rem;}
.as-row:last-child {border-bottom:none;}
.as-tag {display:inline-block; border-radius:6px; padding:0 8px; font-size:.8rem; font-weight:600; margin-right:6px;}
/* Numbers first: smaller value font and wrapping, so no value is cut off with "..." */
[data-testid="stMetricValue"] > div {font-size:1.65rem; white-space:normal; overflow:visible; text-overflow:clip; line-height:1.25;}
[data-testid="stMetricLabel"] p {white-space:normal; overflow:visible; text-overflow:clip;}
[data-testid="stMetricDelta"] > div {white-space:normal; overflow:visible; text-overflow:clip;}
/* Streamlit fades every element while a rerun is in progress. The page
   refreshes every few seconds, so keep it fully visible instead; the header
   shows when the screen was last updated. */
.stElementContainer[data-stale="true"], [data-stale="true"] {opacity:1 !important; transition:none !important;}
.as-live {display:inline-block; width:9px; height:9px; border-radius:50%; margin-right:6px; vertical-align:middle;}
</style>
"""


# --------------------------------------------------------------------------- config


def load_env_file() -> None:
    """Load KEY=value pairs from the repository .env without overriding the environment."""
    for candidate in (Path.cwd() / ".env", REPO_ROOT / ".env"):
        if candidate.is_file():
            for line in candidate.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())
            return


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


def storage_options(root: str) -> dict[str, str]:
    if not root.startswith("s3://"):
        return {}
    # Credentials come from AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY or, on EC2,
    # from the instance role; only the region needs to be explicit.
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
    }


# --------------------------------------------------------------------------- reference data


@dataclass
class Block:
    block_id: str
    name: str
    area_ha: float
    variety_code: str
    sowing_date: date
    field_capacity_pct: float
    wilting_point_pct: float

    @property
    def short(self) -> str:
        return self.block_id.rsplit("-", 1)[-1]

    @property
    def drought_threshold(self) -> float:
        return self.wilting_point_pct + DROUGHT_DEPLETION_FRACTION * (self.field_capacity_pct - self.wilting_point_pct)

    @property
    def waterlogging_threshold(self) -> float:
        return self.field_capacity_pct + WATERLOGGING_MARGIN_PCT


@dataclass
class Farm:
    farm_id: str
    name: str
    owner: str
    district: str
    province: str
    station_id: str
    blocks: dict[str, Block] = field(default_factory=dict)


@dataclass
class Reference:
    farms: dict[str, Farm]
    varieties: dict[str, dict]
    season: dict

    def crop_stage(self, block: Block, on: date) -> tuple[int, str]:
        """Days after sowing and stage label of a block on a given (event) date."""
        das = (on - block.sowing_date).days
        if das < 0:
            return das, "Chưa gieo"
        for stage in self.varieties.get(block.variety_code, {}).get("stages", []):
            if int(stage["from_das"]) <= das <= int(stage["to_das"]):
                return das, CROP_STAGES.get(stage["stage"], stage["stage"])
        return das, "Quá lịch thu hoạch"


def load_reference() -> Reference:
    ref_dir = Path(os.getenv("REFERENCE_DIR", REPO_ROOT / "data" / "reference"))
    read = lambda name: json.loads((ref_dir / name).read_text(encoding="utf-8"))  # noqa: E731
    farms = {
        item["farm_id"]: Farm(
            farm_id=item["farm_id"], name=item["name"], owner=item.get("owner", ""), district=item.get("district", ""),
            province=item.get("province", ""), station_id=item.get("station_id", f"WS-{item['farm_id']}"),
        )
        for item in read("farms.json")["farms"]
    }
    for item in read("blocks.json")["blocks"]:
        if item["farm_id"] in farms:
            farms[item["farm_id"]].blocks[item["block_id"]] = Block(
                block_id=item["block_id"], name=item.get("name", item["block_id"]), area_ha=float(item.get("area_ha", 0)),
                variety_code=item.get("variety_code", ""), sowing_date=date.fromisoformat(item["sowing_date"]),
                field_capacity_pct=float(item["field_capacity_pct"]), wilting_point_pct=float(item["wilting_point_pct"]),
            )
    varieties = {item["code"]: item for item in read("varieties.json")["varieties"]}
    season = read("season.json") if (ref_dir / "season.json").is_file() else {}
    return Reference(farms=farms, varieties=varieties, season=season)


# --------------------------------------------------------------------------- data access


@st.cache_resource(show_spinner=False)
def _open_tables() -> dict[str, DeltaTable]:
    """DeltaTable objects shared across refreshes; each refresh only reads new commits."""
    return {}


@st.cache_data(max_entries=256, show_spinner=False)
def _read_cached(_table: DeltaTable, path: str, version: int, columns: tuple[str, ...], farm_id: str | None,
                 since_iso: str | None, time_column: str | None) -> pd.DataFrame:
    """Read one table snapshot. The cache key includes the Delta version, so an
    unchanged table is served from memory and a new commit is read once."""
    dataset = _table.to_pyarrow_dataset()
    names = dataset.schema.names
    expression = None
    if farm_id is not None and "farm_id" in names:
        expression = pc.field("farm_id") == farm_id
    if since_iso is not None and time_column in names:
        field_type = dataset.schema.field(time_column).type
        since = datetime.fromisoformat(since_iso)
        condition = pc.field(time_column) >= pa.scalar(since, type=pa.timestamp("us", tz="UTC")).cast(field_type)
        expression = condition if expression is None else expression & condition
    available = [column for column in columns if column in names]
    return dataset.to_table(columns=available, filter=expression).to_pandas()


@st.cache_data(max_entries=64, show_spinner=False)
def _last_commit_cached(_table: DeltaTable, path: str, version: int) -> int | None:
    return next(iter(_table.history(1)), {}).get("timestamp")


class Lakehouse:
    """Read-only access to the Delta tables of one storage root.

    Call refresh() once per screen update: it brings every table to its latest
    version (reading only the new commits). Reads are then cached per version,
    so a refresh with no new data costs a handful of small log requests.
    """

    def __init__(self, root: str):
        self.root = root
        self.options = storage_options(root)
        self.paths = table_paths(root)
        self.tables: dict[str, DeltaTable | None] = {}

    def refresh(self) -> None:
        shared = _open_tables()
        self.tables = {}
        for name, path in self.paths.items():
            table = shared.get(path)
            try:
                if table is not None:
                    table.update_incremental()
                elif DeltaTable.is_deltatable(path, storage_options=self.options):
                    table = DeltaTable(path, storage_options=self.options)
                    shared[path] = table
            except Exception:  # table replaced or log unreadable: open it again next time
                shared.pop(path, None)
                table = None
            self.tables[name] = table

    def table(self, name: str) -> DeltaTable | None:
        return self.tables.get(name)

    def read(self, name: str, columns: list[str], farm_id: str | None = None, since: datetime | None = None, time_column: str | None = None) -> pd.DataFrame:
        """Read selected columns of one farm, keeping only rows with time_column >= since when given."""
        table = self.table(name)
        if table is None:
            return pd.DataFrame(columns=columns)
        frame = _read_cached(
            table, self.paths[name], table.version(), tuple(columns), farm_id,
            since.astimezone(timezone.utc).isoformat() if since is not None else None, time_column,
        )
        for column in columns:
            if column not in frame.columns:
                frame[column] = None  # table written before the column existed
        for column in frame.columns:
            if pd.api.types.is_datetime64_any_dtype(frame[column]):
                series = frame[column]
                if series.dt.tz is None:
                    series = series.dt.tz_localize("UTC")
                frame[column] = series.dt.tz_convert(LOCAL_TZ)
        return frame

    def count(self, name: str, farm_id: str | None = None) -> int:
        return len(self.read(name, ["farm_id"], farm_id))

    def max_time(self, name: str, column: str, farm_id: str | None = None) -> datetime | None:
        frame = self.read(name, [column], farm_id=farm_id)
        if frame.empty or frame[column].isna().all():
            return None
        return frame[column].max().to_pydatetime().astimezone(timezone.utc)

    def status(self, name: str) -> dict:
        """Delta version and time of the last commit of one table."""
        table = self.table(name)
        if table is None:
            return {"exists": False, "version": None, "last_commit": None}
        commit_ms = _last_commit_cached(table, self.paths[name], table.version())
        last_commit = pd.Timestamp(commit_ms, unit="ms", tz="UTC").tz_convert(LOCAL_TZ) if commit_ms is not None else None
        return {"exists": True, "version": table.version(), "last_commit": last_commit}


# --------------------------------------------------------------------------- formatting


def num(value, digits: int = 1, unit: str = "") -> str:
    """Vietnamese number format: 1.234,5 (dot for thousands, comma for decimals)."""
    if value is None or (isinstance(value, float) and pd.isna(value)) or value is pd.NA:
        return "—"
    text = f"{float(value):,.{digits}f}".replace(",", "_").replace(".", ",").replace("_", ".")
    return f"{text} {unit}".strip()


def delta_text(current, previous, digits: int = 1, unit: str = "") -> str | None:
    """Change since the previous reading, shown under the value by st.metric (None hides it)."""
    if current is None or previous is None or pd.isna(current) or pd.isna(previous):
        return None
    change = round(float(current) - float(previous), digits)
    if change == 0:
        return num(0, digits, unit)  # no change: shown without an arrow, see metric()
    sign = "+" if change > 0 else "-"  # ASCII minus: st.metric picks the arrow from it
    return f"{sign}{num(abs(change), digits, unit)}"


def metric(column, label: str, value_text: str, delta: str | None = None, help: str | None = None) -> None:
    """A bordered number card; the delta is the change since the previous reading."""
    arrow = "off" if delta is not None and not delta.startswith(("+", "-")) else "auto"
    column.metric(label, value_text, delta, delta_color="off", delta_arrow=arrow, help=help, border=True)


def age_text(moment: pd.Timestamp | None) -> str:
    if moment is None or pd.isna(moment):
        return "—"
    seconds = (pd.Timestamp.now(tz=LOCAL_TZ) - moment).total_seconds()
    if seconds < 90:
        return f"{max(seconds, 0):.0f} giây trước"
    if seconds < 5400:
        return f"{seconds / 60:.0f} phút trước"
    if seconds < 172800:
        return f"{seconds / 3600:.0f} giờ trước"
    return moment.strftime("%d/%m %H:%M")


def clock(moment) -> str:
    return "—" if moment is None or pd.isna(moment) else pd.Timestamp(moment).strftime("%d/%m/%Y %H:%M")


def pill(status: str) -> str:
    label, color, background = STATUS_STYLE[status]
    return f'<span class="as-pill" style="color:{color};background:{background}">{label}</span>'


def tag(text: str, color: str, background: str) -> str:
    return f'<span class="as-tag" style="color:{color};background:{background}">{html.escape(text)}</span>'


# --------------------------------------------------------------------------- transforms


def _safe_json(value: str | None) -> dict:
    try:
        parsed = json.loads(value) if value else {}
        return parsed if isinstance(parsed, dict) else {}
    except (TypeError, ValueError):
        return {}


def payload_farm(payload: dict, kafka_key: str | None) -> str | None:
    """Farm of a raw event: farm_id in the payload, else the block/key prefix."""
    for candidate in (payload.get("farm_id"), payload.get("block_id"), kafka_key):
        if isinstance(candidate, str) and candidate:
            return candidate[:9]  # DT-TMU-01-B01 -> DT-TMU-01
    return None


def latency_frame(bronze: pd.DataFrame, payloads: pd.Series) -> pd.DataFrame:
    """Per-event latency of each hop, from the timestamps the pipeline records.

    sent_at (generator clock) -> iot_received_at_ms (IoT Core, cloud path only)
    -> kafka_timestamp (broker) -> ingested_at (S1 micro-batch). Values come
    from different clocks, so small negative numbers mean clock skew.
    """
    if bronze.empty:
        return pd.DataFrame(columns=["stage", "seconds"])
    sent = pd.to_datetime(payloads.map(lambda item: item.get("sent_at")), utc=True, errors="coerce")
    iot = pd.to_datetime(payloads.map(lambda item: item.get("iot_received_at_ms")), unit="ms", utc=True, errors="coerce")
    kafka = bronze["kafka_timestamp"].dt.tz_convert("UTC")
    ingested = bronze["ingested_at"].dt.tz_convert("UTC")
    hops = dict(zip(STAGES, (iot - sent, kafka - iot.fillna(sent), ingested - kafka, ingested - sent)))
    parts = [pd.DataFrame({"stage": stage, "seconds": delta.dt.total_seconds()}).dropna() for stage, delta in hops.items()]
    return pd.concat(parts, ignore_index=True)


def last_two(frame: pd.DataFrame, key: str | None = None) -> dict:
    """Latest and previous row (by event_time), per key when given."""
    if frame.empty:
        return {}
    ordered = frame.sort_values("event_time")
    if key is None:
        return {None: (ordered.iloc[-1], ordered.iloc[-2] if len(ordered) > 1 else None)}
    result = {}
    for value, group in ordered.groupby(key):
        result[value] = (group.iloc[-1], group.iloc[-2] if len(group) > 1 else None)
    return result


def moisture_state(block: Block, moisture) -> tuple[str, str]:
    """Status key and label of one soil moisture value against the block thresholds."""
    if moisture is None or pd.isna(moisture):
        return "nodata", "Chưa có số đo"
    if moisture < block.wilting_point_pct:
        return "risk", "Dưới điểm héo"
    if moisture < block.drought_threshold:
        return "watch", "Khô, dưới ngưỡng hạn"
    if moisture >= block.waterlogging_threshold:
        return "watch", "Ẩm quá mức, nguy cơ úng"
    return "ok", "Đủ ẩm"


# --------------------------------------------------------------------------- page sections


def value(row, column):
    if row is None:
        return None
    item = row.get(column) if hasattr(row, "get") else None
    return None if item is None or (isinstance(item, float) and pd.isna(item)) else item


def live_badge(last_ingest, idle_seconds: int) -> str:
    """Whether new data is arriving: green while S1/S2 keep writing, grey when idle."""
    now = pd.Timestamp.now(tz=LOCAL_TZ)
    if last_ingest is not None and not pd.isna(last_ingest) and (now - last_ingest).total_seconds() <= idle_seconds:
        return f'<span class="as-live" style="background:#1f9d55"></span><b>Đang nhận dữ liệu</b> · S1 nhận {age_text(last_ingest)}'
    return (
        f'<span class="as-live" style="background:#9aa0a6"></span><b>Không có dữ liệu mới</b> · lần cuối S1 nhận {age_text(last_ingest)}. '
        "Số liệu chỉ đổi khi Generator đang gửi và S1, S2 đang chạy liên tục (không dùng <code>--available-now</code>)."
    )


def render_header(farm: Farm, reference: Reference, active_blocks: list[str], status: str, last_ingest, last_event, idle_seconds: int) -> None:
    blocks = farm.blocks.values()
    area = sum(block.area_ha for block in blocks)
    season = reference.season.get("name", "")
    st.markdown(
        f"""<div class="as-farm">
<h3>{html.escape(farm.name)} {pill(status)}</h3>
<div class="meta">{html.escape(farm.farm_id)} · {html.escape(farm.district)}, {html.escape(farm.province)} · {html.escape(farm.owner)}
{(' · vụ ' + html.escape(season)) if season else ''}</div>
<div class="meta">{len(farm.blocks)} ô, {num(area, 1, 'ha')} · {len(active_blocks)} ô có cảm biến đang gửi dữ liệu · trạm thời tiết {html.escape(farm.station_id)}</div>
<div class="meta">Số đo mới nhất: {clock(last_event)} (event time) · màn hình cập nhật lúc {pd.Timestamp.now(tz=LOCAL_TZ):%H:%M:%S}</div>
<div class="meta" style="margin-top:6px">{live_badge(last_ingest, idle_seconds)}</div>
</div>""",
        unsafe_allow_html=True,
    )


def render_weather(weather: pd.DataFrame, event_hours: int) -> None:
    st.subheader("Thời tiết tại trạm")
    latest, previous = last_two(weather).get(None, (None, None))
    if latest is None:
        st.info("Chưa có số đo thời tiết của trang trại này trong Silver.")
        return
    columns = st.columns(6)
    items = [
        ("Nhiệt độ không khí", "air_temp_c", 1, "°C"),
        ("Độ ẩm không khí", "air_rh_pct", 0, "%"),
        ("Mưa (lần đo gần nhất)", "rain_mm", 1, "mm"),
        ("Gió", "wind_speed_ms", 1, "m/s"),
        ("Bức xạ mặt trời", "solar_rad_wm2", 0, "W/m²"),
    ]
    for column, (label, name, digits, unit) in zip(columns, items):
        metric(column, label, num(value(latest, name), digits, unit), delta_text(value(latest, name), value(previous, name), digits, unit))
    rain_total = pd.to_numeric(weather["rain_mm"], errors="coerce").sum(min_count=1)
    columns[5].metric(f"Tổng mưa {event_hours} giờ", num(rain_total, 1, "mm"), help="Cộng mọi lần đo trong khoảng event time đã chọn", border=True)
    st.caption(f"Đo lúc {clock(value(latest, 'event_time'))} · {len(weather):,} lần đo trong {event_hours} giờ gần nhất (event time)".replace(",", "."))


def render_blocks(farm: Farm, reference: Reference, soil: pd.DataFrame, gold: pd.DataFrame, event_hours: int) -> None:
    st.subheader("Cảm biến đất theo ô")
    readings = last_two(soil, "block_id")
    if not readings:
        st.info("Chưa có số đo đất của trang trại này trong Silver.")
        return
    gold_latest = gold.sort_values("window_start").groupby("block_id").tail(1).set_index("block_id") if not gold.empty else pd.DataFrame()
    for block_id in sorted(readings):
        block = farm.blocks.get(block_id)
        latest, previous = readings[block_id]
        history = soil[soil["block_id"] == block_id]
        moisture = value(latest, "soil_moisture_pct")
        event_time = value(latest, "event_time")
        with st.container(border=True):
            if block is None:
                st.markdown(f'<div class="as-block-title">{html.escape(block_id)}</div>', unsafe_allow_html=True)
                state, state_label = "nodata", "Không có trong dữ liệu tham chiếu"
                stage_text = ""
            else:
                das, stage = reference.crop_stage(block, pd.Timestamp(event_time).date()) if event_time is not None else (None, "—")
                variety = reference.varieties.get(block.variety_code, {}).get("name", block.variety_code)
                state, state_label = moisture_state(block, moisture)
                stage_text = f"{stage} · ngày thứ {das} sau gieo" if das is not None else stage
                st.markdown(
                    f'<div class="as-block-title">{html.escape(block.name)} ({html.escape(block.short)}) {pill(state)}</div>'
                    f'<div class="as-sub">{html.escape(variety)} · {num(block.area_ha, 1, "ha")} · gieo {block.sowing_date:%d/%m/%Y} · '
                    f'{html.escape(stage_text)} · {html.escape(state_label)}</div>',
                    unsafe_allow_html=True,
                )
            columns = st.columns(6)
            items = [
                ("Độ ẩm đất", "soil_moisture_pct", 1, "%"),
                ("Nhiệt độ đất", "soil_temp_c", 1, "°C"),
                ("Độ dẫn điện (EC)", "soil_ec_ds_m", 2, "dS/m"),
                ("Pin cảm biến", "battery_v", 2, "V"),
                ("Tín hiệu (RSSI)", "rssi_dbm", 0, "dBm"),
            ]
            for column, (label, name, digits, unit) in zip(columns, items):
                metric(column, label, num(value(latest, name), digits, unit), delta_text(value(latest, name), value(previous, name), digits, unit))
            gold_row = gold_latest.loc[block_id] if block_id in gold_latest.index else None
            columns[5].metric(
                "Độ ẩm TB giờ gần nhất (Gold)",
                num(value(gold_row, "soil_moisture_avg"), 1, "%"),
                help="Trung bình theo giờ do B1 tính; trống nếu B1 chưa chạy.",
                border=True,
            )
            flagged = int((~history["measurement_valid"].fillna(True).astype(bool)).sum()) if "measurement_valid" in history else 0
            thresholds = (
                f"Ngưỡng: héo {num(block.wilting_point_pct, 0, '%')} · hạn {num(block.drought_threshold, 0, '%')} · "
                f"đồng ruộng {num(block.field_capacity_pct, 0, '%')} · úng {num(block.waterlogging_threshold, 0, '%')} · "
                if block is not None else ""
            )
            st.caption(
                f"{thresholds}Đo lúc {clock(event_time)} · {len(history)} lần đo trong {event_hours} giờ · "
                f"{flagged} số đo bị gắn cờ · S1 nhận {age_text(value(latest, 'ingested_at'))}"
            )


def render_gold(farm: Farm, gold: pd.DataFrame, gold_status: dict, event_hours: int) -> None:
    st.subheader("Tổng hợp theo giờ (Gold)")
    st.caption(
        f"Bảng `block_hourly_metrics`, phiên bản Delta {gold_status['version'] if gold_status['exists'] else '—'}, "
        f"commit {age_text(gold_status['last_commit'])}. B1 tính Gold theo batch, nên phần này chỉ đổi khi chạy lại B1."
    )
    if gold.empty:
        st.info("Chưa có Gold cho trang trại này. Chạy B1 (`b1_silver_to_gold.py`) sau khi S2 đã ghi Silver.")
        return
    gold = gold.sort_values("window_start")
    farm_hours = gold.drop_duplicates("window_start")
    totals = st.columns(4)
    totals[0].metric("Số giờ đã tổng hợp", f"{farm_hours['window_start'].nunique()}", help=f"Trong {event_hours} giờ event time gần nhất", border=True)
    totals[1].metric(f"Tổng mưa {event_hours} giờ", num(pd.to_numeric(farm_hours["rain_sum_mm"], errors="coerce").sum(min_count=1), 1, "mm"), border=True)
    totals[2].metric("Nhiệt độ KK trung bình", num(pd.to_numeric(farm_hours["air_temp_avg"], errors="coerce").mean(), 1, "°C"), border=True)
    incomplete = int((pd.to_numeric(gold["soil_completeness_pct"], errors="coerce") < 100).sum())
    totals[3].metric("Giờ-ô thiếu mẫu đất", f"{incomplete}", help="Số dòng Gold có độ đủ mẫu đất dưới 100%", border=True)

    for block_id, group in gold.groupby("block_id"):
        latest = group.iloc[-1]
        block = farm.blocks.get(block_id)
        title = f"{block.name} ({block.short})" if block else block_id
        stage = CROP_STAGES.get(str(value(latest, "crop_stage")), value(latest, "crop_stage") or "—")
        with st.container(border=True):
            st.markdown(
                f'<div class="as-block-title">{html.escape(title)}</div>'
                f'<div class="as-sub">Giờ gần nhất {clock(value(latest, "window_start"))} – {pd.Timestamp(value(latest, "window_end")).strftime("%H:%M") if value(latest, "window_end") is not None else "—"}'
                f' · {html.escape(str(stage))} · ngày thứ {value(latest, "days_after_sowing") if value(latest, "days_after_sowing") is not None else "—"} sau gieo</div>',
                unsafe_allow_html=True,
            )
            columns = st.columns(6)
            columns[0].metric("Độ ẩm TB", num(value(latest, "soil_moisture_avg"), 1, "%"), border=True)
            columns[1].metric("Độ ẩm thấp nhất – cao nhất", f"{num(value(latest, 'soil_moisture_min'), 1)} – {num(value(latest, 'soil_moisture_max'), 1, '%')}", border=True)
            columns[2].metric("Nhiệt độ đất TB", num(value(latest, "soil_temp_avg"), 1, "°C"), border=True)
            columns[3].metric("Mưa trong giờ", num(value(latest, "rain_sum_mm"), 1, "mm"), border=True)
            columns[4].metric("Đủ mẫu đất / thời tiết", f"{num(value(latest, 'soil_completeness_pct'), 0)} / {num(value(latest, 'weather_completeness_pct'), 0, '%')}", border=True)
            columns[5].metric(f"Độ ẩm TB {event_hours} giờ", num(pd.to_numeric(group["soil_moisture_avg"], errors="coerce").mean(), 1, "%"), border=True)


def render_alerts(farm: Farm, alerts: pd.DataFrame) -> None:
    st.subheader("Cảnh báo nông học (Gold)")
    columns = st.columns(3)
    critical = int((alerts["severity"] == "critical").sum()) if not alerts.empty else 0
    columns[0].metric("Tổng cảnh báo", f"{len(alerts)}", border=True)
    columns[1].metric("Nghiêm trọng", f"{critical}", border=True)
    columns[2].metric("Cảnh báo thường", f"{len(alerts) - critical}", border=True)
    if alerts.empty:
        st.caption("Chưa có cảnh báo, hoặc B1 chưa chạy.")
        return
    rows = []
    for _, alert in alerts.sort_values("detected_at", ascending=False).head(6).iterrows():
        severity = str(alert.get("severity"))
        colors = ("#b42318", "#fde8e7") if severity == "critical" else ("#9a6700", "#fff4d6")
        block = farm.blocks.get(alert.get("block_id"))
        rows.append(
            f'<div class="as-row">{tag(SEVERITY.get(severity, severity), *colors)}'
            f'<b>{html.escape(ALERT_TYPES.get(alert.get("alert_type"), str(alert.get("alert_type"))))}</b> · '
            f'{html.escape(block.name if block else str(alert.get("block_id")))} · {clock(alert.get("detected_at"))}'
            f'<div class="as-sub">{html.escape(str(alert.get("message") or ""))}</div></div>'
        )
    st.markdown("".join(rows), unsafe_allow_html=True)


def render_pipeline(bronze: pd.DataFrame, payloads: pd.Series, status: dict, arrival_minutes: int) -> None:
    st.subheader("Luồng dữ liệu của trang trại")
    now = pd.Timestamp.now(tz=LOCAL_TZ)
    last_minute = int((bronze["ingested_at"] >= now - pd.Timedelta(seconds=60)).sum()) if not bronze.empty else 0
    columns = st.columns(5)
    columns[0].metric("Sự kiện 60 giây qua", f"{last_minute}", border=True)
    columns[1].metric(f"Sự kiện {arrival_minutes} phút qua", f"{len(bronze):,}".replace(",", "."), border=True)
    for column, (topic, label) in zip(columns[2:], TOPICS.items()):
        count = int((bronze["topic"] == topic).sum()) if not bronze.empty else 0
        column.metric(f"…trong đó {label.lower()}", f"{count:,}".replace(",", "."), border=True)

    latency = latency_frame(bronze, payloads)
    columns = st.columns(4)
    for column, stage in zip(columns, STAGES):
        seconds = latency.loc[latency["stage"] == stage, "seconds"] if not latency.empty else pd.Series(dtype=float)
        if seconds.empty:
            column.metric(f"{stage} · p50 / p95", "—", help="Không có mốc thời gian cho chặng này trong khoảng đã chọn (chặng IoT Core chỉ có khi gửi qua MQTT).", border=True)
        else:
            column.metric(
                f"{stage} · p50 / p95",
                f"{num(seconds.median(), 2)} / {num(seconds.quantile(0.95), 2, 's')}",
                help=f"Trung vị và phân vị 95 của {len(seconds)} sự kiện trong {arrival_minutes} phút qua",
                border=True,
            )
    st.caption(
        f"Bronze phiên bản Delta {status['bronze']['version']} (commit {age_text(status['bronze']['last_commit'])}) · "
        f"Silver đất phiên bản {status['soil']['version'] if status['soil']['exists'] else '—'} (commit {age_text(status['soil']['last_commit'])}). "
        "Mỗi micro-batch của S1/S2 là một commit mới, nên số phiên bản tăng khi luồng đang chạy. "
        "Các mốc thời gian đến từ nhiều đồng hồ khác nhau; giá trị âm nhỏ là do lệch đồng hồ."
    )


def render_quality(lake: Lakehouse, farm: Farm, silver_counts: dict[str, int], silver_sources: pd.DataFrame) -> None:
    st.subheader("Chất lượng dữ liệu và nguồn gửi")
    quarantine = lake.read("quarantine", ["topic", "quarantine_reason", "farm_id", "raw_value", "kafka_key"])
    if not quarantine.empty:
        missing = quarantine["farm_id"].isna()
        quarantine.loc[missing, "farm_id"] = [
            payload_farm(_safe_json(raw), key) for raw, key in zip(quarantine.loc[missing, "raw_value"], quarantine.loc[missing, "kafka_key"])
        ]
        quarantine = quarantine[quarantine["farm_id"] == farm.farm_id]

    total_silver = sum(silver_counts.values())
    via_iot = silver_sources["ingest_client_id"].notna().sum() if not silver_sources.empty else 0
    flagged = int((~silver_sources["measurement_valid"].fillna(True).astype(bool)).sum()) if not silver_sources.empty else 0
    columns = st.columns(5)
    columns[0].metric("Bản ghi trong Silver", f"{total_silver:,}".replace(",", "."), help=" · ".join(f"{TOPICS[t]}: {c:,}" for t, c in silver_counts.items()), border=True)
    columns[1].metric("Bị đưa vào Quarantine", f"{len(quarantine)}", help="Sai cấu trúc hoặc sai nguồn gửi; không vào Silver", border=True)
    columns[2].metric("Số đo bị gắn cờ", f"{flagged}", help="Ngoài khoảng hợp lệ; giữ trong Silver để audit, không dùng khi tính Gold", border=True)
    share = (via_iot / len(silver_sources) * 100) if len(silver_sources) else None
    columns[3].metric("Đi qua IoT Core (MQTT)", num(share, 0, "%"), help="Tỷ lệ bản ghi Silver có ingest_client_id do IoT Core gắn", border=True)
    gateways = sorted(silver_sources["ingest_client_id"].dropna().unique()) if not silver_sources.empty else []
    columns[4].metric("Gateway đã xác thực", ", ".join(gateways) if gateways else "—", help="Client ID của chứng chỉ X.509 đã kết nối IoT Core", border=True)

    if not quarantine.empty:
        reasons = quarantine.groupby("quarantine_reason").size().sort_values(ascending=False)
        st.markdown(
            "".join(f'<div class="as-row"><b>{count}</b> bản ghi · <code>{html.escape(str(reason))}</code></div>' for reason, count in reasons.items()),
            unsafe_allow_html=True,
        )
    st.caption("S2 đưa vào Quarantine bản ghi có gateway khác farm_id (`ingest_client_mismatch`), nên một gateway không thể gửi dữ liệu thay cho trang trại khác.")


def render_activities(farm: Farm, activities: pd.DataFrame) -> None:
    st.subheader("Hoạt động canh tác gần nhất")
    if activities.empty:
        st.caption("Chưa có hoạt động nào được ghi nhận.")
        return
    rows = []
    for _, activity in activities.sort_values("event_time", ascending=False).head(6).iterrows():
        block = farm.blocks.get(activity.get("block_id"))
        details = _safe_json(activity.get("details_json"))
        extra = " · ".join(f"{key}: {item}" for key, item in details.items() if not isinstance(item, (list, dict)) and item is not None)
        rows.append(
            f'<div class="as-row"><b>{html.escape(ACTIVITY_TYPES.get(activity.get("activity_type"), str(activity.get("activity_type"))))}</b>'
            f' · {html.escape(block.name if block else str(activity.get("block_id") or "cả trang trại"))} · {clock(activity.get("event_time"))}'
            f'{"<div class=as-sub>" + html.escape(extra) + "</div>" if extra else ""}</div>'
        )
    st.markdown("".join(rows), unsafe_allow_html=True)


# --------------------------------------------------------------------------- page


def render(lake: Lakehouse, reference: Reference, farm: Farm, event_hours: int, arrival_minutes: int, idle_seconds: int = 120) -> None:
    lake.refresh()
    status = {name: lake.status(name) for name in ("bronze", "soil", "gold")}
    if not status["bronze"]["exists"]:
        st.warning(f"Chưa có bảng Bronze tại `{lake.paths['bronze']}`. Hãy chạy S1 và phát dữ liệu từ Generator.")
        return

    # Bronze has no farm column: take the recent window and match each payload to its farm.
    # Rounded to the minute so the cached Bronze read is reused between refreshes.
    arrival_since = (datetime.now(timezone.utc) - timedelta(minutes=arrival_minutes)).replace(second=0, microsecond=0)
    bronze = lake.read("bronze", ["topic", "kafka_key", "kafka_timestamp", "ingested_at", "raw_value"], since=arrival_since, time_column="ingested_at")
    payloads = bronze["raw_value"].map(_safe_json) if not bronze.empty else pd.Series(dtype=object)
    if not bronze.empty:
        mine = [payload_farm(payload, key) == farm.farm_id for payload, key in zip(payloads, bronze["kafka_key"])]
        bronze, payloads = bronze[mine], payloads[mine]

    # Silver and Gold windows are in event time, anchored at the farm's newest reading.
    max_event = lake.max_time("soil", "event_time", farm.farm_id)
    since = (max_event - timedelta(hours=event_hours)) if max_event is not None else None
    soil_columns = ["event_time", "ingested_at", "block_id", "soil_moisture_pct", "soil_temp_c", "soil_ec_ds_m", "battery_v", "rssi_dbm", "measurement_valid", "ingest_client_id"]
    soil = lake.read("soil", soil_columns, farm.farm_id, since, "event_time") if since else pd.DataFrame(columns=soil_columns)
    weather_columns = ["event_time", "ingested_at", "air_temp_c", "air_rh_pct", "rain_mm", "wind_speed_ms", "solar_rad_wm2", "measurement_valid", "ingest_client_id"]
    weather_since = since or ((lake.max_time("weather", "event_time", farm.farm_id) or datetime.now(timezone.utc)) - timedelta(hours=event_hours))
    weather = lake.read("weather", weather_columns, farm.farm_id, weather_since, "event_time")
    gold_columns = [
        "block_id", "window_start", "window_end", "soil_moisture_avg", "soil_moisture_min", "soil_moisture_max", "soil_temp_avg",
        "soil_completeness_pct", "weather_completeness_pct", "air_temp_avg", "rain_sum_mm", "days_after_sowing", "crop_stage",
    ]
    max_window = lake.max_time("gold", "window_start", farm.farm_id)
    gold = lake.read("gold", gold_columns, farm.farm_id, max_window - timedelta(hours=event_hours), "window_start") if max_window else pd.DataFrame(columns=gold_columns)
    alerts = lake.read("alerts", ["detected_at", "block_id", "alert_type", "severity", "message"], farm.farm_id)

    # Farm status: newest alerts first, then the current moisture of each block.
    if soil.empty and weather.empty:
        farm_status = "nodata"
    else:
        recent_alerts = alerts
        if not alerts.empty and max_window is not None:
            recent_alerts = alerts[alerts["detected_at"] >= pd.Timestamp(max_window - timedelta(hours=event_hours)).tz_convert(LOCAL_TZ)]
        states = [moisture_state(farm.blocks[b], value(row, "soil_moisture_pct"))[0] for b, (row, _) in last_two(soil, "block_id").items() if b in farm.blocks]
        if (not recent_alerts.empty and (recent_alerts["severity"] == "critical").any()) or "risk" in states:
            farm_status = "risk"
        elif not recent_alerts.empty or "watch" in states:
            farm_status = "watch"
        else:
            farm_status = "ok"

    frames = [frame for frame in (soil, weather) if not frame.empty]
    def newest(column: str):
        values = [frame[column].dropna().max() for frame in frames if not frame[column].dropna().empty]
        return max(values) if values else None

    last_ingest, last_event = newest("ingested_at"), newest("event_time")
    render_header(farm, reference, sorted(soil["block_id"].dropna().unique()), farm_status, last_ingest, last_event, idle_seconds)

    render_weather(weather, event_hours)
    render_blocks(farm, reference, soil, gold, event_hours)
    render_pipeline(bronze, payloads, status, arrival_minutes)
    silver_counts = {topic: lake.count(name, farm.farm_id) for topic, name in (("soil-readings", "soil"), ("weather-readings", "weather"), ("farm-activities", "activities"))}
    sources = pd.concat([frame[["measurement_valid", "ingest_client_id"]] for frame in frames], ignore_index=True) if frames else pd.DataFrame()
    render_quality(lake, farm, silver_counts, sources)
    render_gold(farm, gold, status["gold"], event_hours)
    render_alerts(farm, alerts)
    render_activities(farm, lake.read("activities", ["event_time", "block_id", "activity_type", "details_json"], farm.farm_id))
    st.caption(f"Làm mới lúc {pd.Timestamp.now(tz=LOCAL_TZ).strftime('%H:%M:%S')} · nguồn `{lake.root}`")


def main() -> None:
    load_env_file()
    st.set_page_config(page_title="AgriStream · Dashboard", layout="wide", initial_sidebar_state="collapsed")
    st.markdown(CSS, unsafe_allow_html=True)

    with st.sidebar:
        st.header("Cấu hình")
        root_input = st.text_input("Storage root", os.getenv("DASHBOARD_STORAGE_ROOT", "s3"), help="s3, s3://bucket/prefix hoặc thư mục local như data/lakehouse-local-delta")
        refresh = st.slider("Làm mới mỗi (giây)", 2, 60, int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5")))
        event_hours = st.slider("Khoảng event time để tổng hợp (giờ)", 1, 72, 24)
        arrival_minutes = st.slider("Khoảng thời gian thực cho luồng và độ trễ (phút)", 1, 120, 15)
        live = st.toggle("Tự động làm mới", value=True)

    try:
        lake = Lakehouse(resolve_root(root_input))
        reference = load_reference()
    except (ValueError, FileNotFoundError) as error:
        st.error(str(error))
        return

    farm_ids = [farm_id.strip() for farm_id in os.getenv("DASHBOARD_FARMS", DEFAULT_FARMS).split(",") if farm_id.strip() in reference.farms]
    if not farm_ids:
        st.error("DASHBOARD_FARMS không chứa farm_id nào có trong data/reference/farms.json.")
        return

    st.title("AgriStream — theo dõi trang trại mẫu")
    labels = {farm_id: f"Farm {index} · {reference.farms[farm_id].name}" for index, farm_id in enumerate(farm_ids, start=1)}
    choice = st.segmented_control("Trang trại", farm_ids, format_func=labels.get, default=farm_ids[0], key="farm", label_visibility="collapsed")
    farm = reference.farms[choice or farm_ids[0]]
    st.caption("Số nhỏ dưới mỗi giá trị là thay đổi so với lần đo trước. Cấu hình nguồn dữ liệu và chu kỳ làm mới ở thanh bên (mũi tên góc trái).")

    @st.fragment(run_every=refresh if live else None)
    def live_view() -> None:
        try:
            # "Idle" once nothing new arrived for 3 refresh periods (at least 2 minutes,
            # since S1/S2 triggers and generator send intervals are several seconds).
            render(lake, reference, farm, event_hours, arrival_minutes, max(120, 3 * refresh))
        except Exception as error:  # show storage/credential problems instead of a blank page
            st.error(f"Không đọc được lakehouse: {type(error).__name__}: {error}")

    live_view()


if __name__ == "__main__":
    main()
