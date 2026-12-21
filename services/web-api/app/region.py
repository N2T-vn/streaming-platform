"""Regional overview ("Thông tin chung"), read from gold/region_daily.

The table is written by the Spark job B2 (services/spark-jobs/b2_region_daily.py), which
applies the disclosure rules (minimum number of farms, dominance, rounding) before
writing: a withheld figure is stored as NULL with its reason. This module only picks a
day and reshapes the row for the page; it computes nothing about individual farms.
"""

from __future__ import annotations

import json
from datetime import date
from typing import Any

import pandas as pd

from .lakehouse import Lakehouse, clean, epoch

SECTIONS = ("scale", "progress", "harvest", "risk", "weather", "alerts")
MISSING = "Chưa có bảng gold/region_daily: job B2 chưa chạy"


def _value(row: dict, name: str) -> Any:
    value = clean(row.get(name))
    return None if value is None or (isinstance(value, float) and pd.isna(value)) else value


def _list(row: dict, name: str) -> list | dict:
    text = row.get(name)
    return json.loads(text) if isinstance(text, str) and text else []


def _day(value: Any) -> str | None:
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    if isinstance(value, str):
        return value[:10]
    return pd.Timestamp(value).date().isoformat()


def _missing(reason: str, storage_error: str | None) -> dict:
    withheld = {"published": False, "reason": reason}
    return {
        "source": "gold/region_daily", "as_of": None, "as_of_basis": reason, "days": [], "computed_at": None,
        "season": None, "rules": None, **{name: dict(withheld) for name in SECTIONS},
        "coverage": {"farms_total": None, "farms_reporting": 0, "storage_error": storage_error},
        "districts": [],
    }


def overview(lake: Lakehouse | None, day: str | None = None, storage_error: str | None = None) -> dict:
    if lake is None or lake.table("region") is None:
        return _missing(MISSING, storage_error)
    frame = lake.read("region", [])  # all columns; one small row per day
    if frame.empty:
        return _missing("Bảng gold/region_daily chưa có dòng nào", storage_error)
    frame = frame.assign(_day=[_day(value) for value in frame["day"]]).sort_values("_day")
    days = [value for value in frame["_day"] if value]
    wanted = day if day in days else days[-1]
    row = frame[frame["_day"] == wanted].iloc[-1].to_dict()

    def section(name: str, **fields) -> dict:
        published = bool(row.get(f"{name}_published"))
        body = {"published": published, "reason": _value(row, f"{name}_reason")}
        if published:
            body.update(fields)
        return body

    computed = epoch(row.get("computed_at"))
    return {
        "source": "gold/region_daily",
        "as_of": wanted,
        "as_of_basis": _value(row, "as_of_basis"),
        "days": days[-60:],
        "computed_at": computed,
        "season": _value(row, "season"),
        "rules": {"min_farms": _value(row, "min_farms"), "max_share_pct": _value(row, "max_share_pct"),
                  "rounding": _value(row, "rounding")},
        "scale": section("scale", farms=_value(row, "farms"), area_ha=_value(row, "area_ha"),
                         provinces=_list(row, "provinces_json"), varieties=_list(row, "varieties_json")),
        "progress": section("progress", sown_pct=_value(row, "sown_pct"), stages=_list(row, "stages_json")),
        "harvest": section("harvest", window_start=_day(row.get("harvest_window_start")),
                           window_end=_day(row.get("harvest_window_end")),
                           yield_t=[_value(row, "yield_t_low"), _value(row, "yield_t_high")],
                           basis="diện tích × năng suất tham khảo của giống theo loại đất (varieties.json)"),
        "risk": section("risk", measured_area_ha=_value(row, "measured_area_ha"), drought_pct=_value(row, "drought_pct"),
                        waterlogging_pct=_value(row, "waterlogging_pct"), ok_pct=_value(row, "ok_pct")),
        "weather": section("weather", rain_day_mm=_value(row, "rain_day_mm"), rain_7d_mm=_value(row, "rain_7d_mm"),
                           air_temp_avg=_value(row, "air_temp_avg")),
        "alerts": section("alerts", days=7, total=_value(row, "alerts_7d_total"),
                          by_type=_list(row, "alerts_by_type_json") or {}),
        "coverage": {"farms_total": _value(row, "farms_total"), "farms_reporting": _value(row, "farms_reporting") or 0,
                     "completeness_pct": _value(row, "completeness_pct"), "storage_error": storage_error},
        "districts": _list(row, "districts_json"),
    }


def parse_day(value: str | None) -> str | None:
    if not value:
        return None
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError:
        return None
