"""Regional overview rows for gold/region_daily (job B2), without Spark.

B2 aggregates Gold with Spark (one value per block-day, farm-day, alert type-day) and
hands those small results to ``build_rows``, which applies the disclosure rules and
returns one row per day. Kept free of pyspark so the rules can be tested on their own.

Disclosure rules, applied before anything is written:
  - minimum group size: a figure is published only if at least ``min_farms`` farms contribute;
  - dominance: not published if one farm holds more than ``max_share`` of the group's area;
  - coarsening: daily values, areas rounded to 0.5 ha, shares to 5 %, temperature to 0.5 °C,
    rain to 1 mm;
  - no farm, block, owner, coordinates, device or activity detail is ever written.
A withheld figure is written as NULL together with the reason, so the table can be published
as is.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

VN_TZ = timezone(timedelta(hours=7))
DROUGHT_DEPLETION_FRACTION = 0.5  # same as agronomy.py
WATERLOGGING_MARGIN_PCT = 10.0
CROP_STAGES = {"germination": "Nảy mầm", "vegetative": "Thân lá", "flowering": "Ra hoa",
               "capsule": "Tạo quả", "ripening": "Chín"}
STAGE_ORDER = ("Chưa gieo", "Nảy mầm", "Thân lá", "Ra hoa", "Tạo quả", "Chín", "Quá lịch thu hoạch")
ROUNDING = "diện tích 0,5 ha · tỷ lệ 5 % · nhiệt độ 0,5 °C · mưa 1 mm · theo ngày"
NO_GOLD = "Chưa có số liệu Gold"

# Column order and Spark types of gold/region_daily (b2_region_daily.py builds the schema from this).
COLUMNS: tuple[tuple[str, str], ...] = (
    ("day", "date"), ("as_of_basis", "string"), ("season", "string"),
    ("min_farms", "int"), ("max_share_pct", "int"), ("rounding", "string"),
    ("farms_total", "int"), ("farms_reporting", "int"), ("completeness_pct", "int"),
    ("scale_published", "boolean"), ("scale_reason", "string"),
    ("farms", "int"), ("area_ha", "double"), ("provinces_json", "string"), ("varieties_json", "string"),
    ("progress_published", "boolean"), ("progress_reason", "string"), ("sown_pct", "int"), ("stages_json", "string"),
    ("harvest_published", "boolean"), ("harvest_reason", "string"),
    ("harvest_window_start", "date"), ("harvest_window_end", "date"),
    ("yield_t_low", "double"), ("yield_t_high", "double"),
    ("risk_published", "boolean"), ("risk_reason", "string"), ("measured_area_ha", "double"),
    ("drought_pct", "int"), ("waterlogging_pct", "int"), ("ok_pct", "int"),
    ("weather_published", "boolean"), ("weather_reason", "string"),
    ("rain_day_mm", "int"), ("rain_7d_mm", "int"), ("air_temp_avg", "double"),
    ("alerts_published", "boolean"), ("alerts_reason", "string"),
    ("alerts_7d_total", "int"), ("alerts_by_type_json", "string"),
    ("districts_json", "string"), ("computed_at", "timestamp"),
)


def r_area(value: float) -> float:
    return round(value * 2) / 2


def r_share(part: float, whole: float) -> int:
    return int(round(part / whole * 100 / 5) * 5) if whole else 0


def _json(value) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


@dataclass(frozen=True)
class Block:
    block_id: str
    farm_id: str
    area_ha: float
    variety_code: str
    sowing_date: date
    soil_type: str
    field_capacity_pct: float
    wilting_point_pct: float

    @property
    def drought_threshold(self) -> float:
        return self.wilting_point_pct + DROUGHT_DEPLETION_FRACTION * (self.field_capacity_pct - self.wilting_point_pct)

    @property
    def waterlogging_threshold(self) -> float:
        return self.field_capacity_pct + WATERLOGGING_MARGIN_PCT


@dataclass
class Region:
    """Reference data needed for the regional view."""
    farms: dict[str, dict]
    blocks: dict[str, Block]
    varieties: dict[str, dict]
    season: dict = field(default_factory=dict)

    @classmethod
    def load(cls, reference_dir: Path) -> "Region":
        def read(name: str) -> dict:
            path = reference_dir / name
            return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}

        farms = {item["farm_id"]: item for item in read("farms.json").get("farms", [])}
        blocks = {}
        for item in read("blocks.json").get("blocks", []):
            if item["farm_id"] not in farms:
                continue
            blocks[item["block_id"]] = Block(
                block_id=item["block_id"], farm_id=item["farm_id"], area_ha=float(item.get("area_ha", 0)),
                variety_code=item.get("variety_code", ""), sowing_date=date.fromisoformat(item["sowing_date"]),
                soil_type=item.get("soil_type", ""), field_capacity_pct=float(item["field_capacity_pct"]),
                wilting_point_pct=float(item["wilting_point_pct"]),
            )
        varieties = {item["code"]: item for item in read("varieties.json").get("varieties", [])}
        return cls(farms=farms, blocks=blocks, varieties=varieties, season=read("season.json"))

    def stage(self, block: Block, on: date) -> str:
        das = (on - block.sowing_date).days
        if das < 0:
            return "Chưa gieo"
        for stage in self.varieties.get(block.variety_code, {}).get("stages", []):
            if int(stage["from_das"]) <= das <= int(stage["to_das"]):
                return CROP_STAGES.get(stage["stage"], stage["stage"])
        return "Quá lịch thu hoạch"

    def yield_range(self, block: Block) -> tuple[float, float]:
        table = self.varieties.get(block.variety_code, {}).get("yield_t_ha", {})
        if block.soil_type in table:
            low, high = table[block.soil_type]
        elif table:  # soil type not studied for this variety: widest known range
            low = min(values[0] for values in table.values())
            high = max(values[1] for values in table.values())
        else:
            return 0.0, 0.0
        return float(low), float(high)

    def area_by_farm(self) -> dict[str, float]:
        areas: dict[str, float] = defaultdict(float)
        for block in self.blocks.values():
            areas[block.farm_id] += block.area_ha
        return dict(areas)


class Rules:
    def __init__(self, min_farms: int, max_share: float = 0.7):
        self.min_farms = max(1, int(min_farms))
        self.max_share = max_share

    def check(self, area_by_farm: dict[str, float]) -> tuple[bool, str | None]:
        """Whether a figure built from these farms may be published, else the reason."""
        farms = [farm for farm, area in area_by_farm.items() if area > 0]
        if len(farms) < self.min_farms:
            return False, f"Ẩn: chỉ có {len(farms)} trang trại, cần ít nhất {self.min_farms}"
        total = sum(area_by_farm.values())
        if total and max(area_by_farm.values()) / total > self.max_share:
            return False, f"Ẩn: một trang trại chiếm hơn {int(self.max_share * 100)} % diện tích nhóm"
        return True, None


@dataclass
class GoldDaily:
    """Gold reduced to daily values by Spark (all keys use the Vietnam calendar day).

    block_moisture: (day, block_id) -> mean of the hourly soil_moisture_avg
    completeness:   day -> mean soil_completeness_pct over the day's Gold rows
    farm_rain:      (farm_id, day) -> rain over the day (one value per farm-hour)
    farm_temp:      (farm_id, day) -> (sum, count) of hourly air_temp_avg (one per farm-hour)
    alerts:         (day, alert_type) -> number of alerts detected that day
    """
    block_moisture: dict[tuple[date, str], float] = field(default_factory=dict)
    completeness: dict[date, float] = field(default_factory=dict)
    farm_rain: dict[tuple[str, date], float] = field(default_factory=dict)
    farm_temp: dict[tuple[str, date], tuple[float, int]] = field(default_factory=dict)
    alerts: dict[tuple[date, str], int] = field(default_factory=dict)

    def days(self) -> list[date]:
        return sorted({day for day, _ in self.block_moisture})


def fallback_day(region: Region, today: date | None = None) -> tuple[date, str]:
    """Day described when Gold has no data yet: today, clamped to the season end."""
    today = today or datetime.now(VN_TZ).date()
    end = region.season.get("end")
    if end and today > date.fromisoformat(end):
        return date.fromisoformat(end), "ngày cuối vụ (chưa có số liệu Gold)"
    return today, "hôm nay (chưa có số liệu Gold)"


def _reference_sections(region: Region, rules: Rules, day: date) -> dict:
    areas = region.area_by_farm()
    total = sum(areas.values())
    ok, reason = rules.check(areas)
    row = {
        "scale_published": ok, "scale_reason": reason,
        "progress_published": ok, "progress_reason": reason,
        "harvest_published": ok, "harvest_reason": reason,
    }
    if not ok:
        return row
    by_variety: dict[str, float] = defaultdict(float)
    by_stage: dict[str, float] = defaultdict(float)
    sown = low_t = high_t = 0.0
    windows = []
    for block in region.blocks.values():
        variety = region.varieties.get(block.variety_code, {})
        by_variety[variety.get("name", block.variety_code)] += block.area_ha
        by_stage[region.stage(block, day)] += block.area_ha
        if block.sowing_date <= day:
            sown += block.area_ha
        days = variety.get("growth_days") or [75, 80]
        windows.append((block.sowing_date + timedelta(days=int(days[0])),
                        block.sowing_date + timedelta(days=int(days[-1]))))
        low, high = region.yield_range(block)
        low_t += low * block.area_ha
        high_t += high * block.area_ha
    provinces = sorted({farm.get("province", "") for farm in region.farms.values() if farm.get("province")})
    row.update({
        "farms": len(areas), "area_ha": r_area(total), "provinces_json": _json(provinces),
        "varieties_json": _json([{"name": name, "share_pct": r_share(area, total)}
                                 for name, area in sorted(by_variety.items(), key=lambda item: -item[1])]),
        "sown_pct": r_share(sown, total),
        "stages_json": _json([{"stage": stage, "share_pct": r_share(by_stage[stage], total)}
                              for stage in STAGE_ORDER if by_stage.get(stage)]),
        "harvest_window_start": min(start for start, _ in windows),
        "harvest_window_end": max(end for _, end in windows),
        "yield_t_low": r_area(low_t), "yield_t_high": r_area(high_t),
    })
    return row


def _sensor_sections(region: Region, rules: Rules, gold: GoldDaily, day: date) -> dict:
    withheld = {"risk_published": False, "weather_published": False, "alerts_published": False}
    reporting = sorted({region.blocks[block_id].farm_id for (d, block_id) in gold.block_moisture
                        if d == day and block_id in region.blocks})
    row = {"farms_reporting": len(reporting)}
    if day in gold.completeness:
        row["completeness_pct"] = r_share(gold.completeness[day], 100)
    if not reporting:
        return {**row, **withheld, "risk_reason": NO_GOLD, "weather_reason": NO_GOLD, "alerts_reason": NO_GOLD}
    areas = region.area_by_farm()
    ok, reason = rules.check({farm: areas.get(farm, 0.0) for farm in reporting})
    if not ok:
        return {**row, **withheld, "risk_reason": reason, "weather_reason": reason, "alerts_reason": reason}

    drought = wet = good = 0.0
    for (d, block_id), moisture in gold.block_moisture.items():
        block = region.blocks.get(block_id)
        if d != day or block is None or moisture is None:
            continue
        if moisture < block.drought_threshold:
            drought += block.area_ha
        elif moisture >= block.waterlogging_threshold:
            wet += block.area_ha
        else:
            good += block.area_ha
    measured = drought + wet + good

    week = {day - timedelta(days=offset) for offset in range(7)}
    rain_today = [rain for (farm, d), rain in gold.farm_rain.items() if d == day and rain is not None]
    rain_week: dict[str, float] = defaultdict(float)
    for (farm, d), rain in gold.farm_rain.items():
        if d in week and rain is not None:
            rain_week[farm] += rain
    temp_sum = sum(total for (farm, d), (total, n) in gold.farm_temp.items() if d == day)
    temp_n = sum(n for (farm, d), (total, n) in gold.farm_temp.items() if d == day)
    alert_counts: dict[str, int] = defaultdict(int)
    for (d, kind), count in gold.alerts.items():
        if d in week:
            alert_counts[kind] += int(count)

    row.update({
        "risk_published": True, "risk_reason": None, "measured_area_ha": r_area(measured),
        "drought_pct": r_share(drought, measured), "waterlogging_pct": r_share(wet, measured),
        "ok_pct": r_share(good, measured),
        "weather_published": True, "weather_reason": None,
        "rain_day_mm": round(sum(rain_today) / len(rain_today)) if rain_today else None,
        "rain_7d_mm": round(sum(rain_week.values()) / len(rain_week)) if rain_week else None,
        "air_temp_avg": round(temp_sum / temp_n * 2) / 2 if temp_n else None,
        "alerts_published": True, "alerts_reason": None,
        "alerts_7d_total": int(sum(alert_counts.values())),
        "alerts_by_type_json": _json(dict(sorted(alert_counts.items()))),
    })
    return row


def _districts(region: Region, rules: Rules) -> str:
    by_district: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for block in region.blocks.values():
        farm = region.farms[block.farm_id]
        by_district[f"{farm.get('district', '')}, {farm.get('province', '')}"][block.farm_id] += block.area_ha
    out = []
    for name, areas in sorted(by_district.items()):
        ok, reason = rules.check(dict(areas))
        out.append({"district": name, "published": ok, "reason": reason,
                    "area_ha": r_area(sum(areas.values())) if ok else None,
                    "farms": len(areas) if ok else None})
    return _json(out)


def build_row(region: Region, rules: Rules, gold: GoldDaily, day: date, basis: str,
              computed_at: datetime) -> dict:
    row = {name: None for name, _ in COLUMNS}
    row.update({
        "day": day, "as_of_basis": basis, "season": region.season.get("name"),
        "min_farms": rules.min_farms, "max_share_pct": int(rules.max_share * 100), "rounding": ROUNDING,
        "farms_total": len(region.area_by_farm()), "farms_reporting": 0,
        "districts_json": _districts(region, rules), "computed_at": computed_at,
    })
    row.update(_reference_sections(region, rules, day))
    row.update(_sensor_sections(region, rules, gold, day))
    return row


def build_rows(region: Region, gold: GoldDaily, min_farms: int, now: datetime | None = None,
               today: date | None = None) -> list[dict]:
    """One row per day that has Gold data; one row for today (clamped) when there is none."""
    rules = Rules(min_farms)
    now = now or datetime.now(timezone.utc)
    days = gold.days()
    if not days:
        day, basis = fallback_day(region, today)
        return [build_row(region, rules, gold, day, basis, now)]
    return [build_row(region, rules, gold, day, "ngày có số liệu Gold (event time)", now) for day in days]
