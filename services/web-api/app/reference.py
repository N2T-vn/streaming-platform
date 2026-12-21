"""Reference data (farms, blocks, varieties, season) and the agronomic thresholds.

Thresholds are the same as services/spark-jobs/agronomy.py, so a block's status
on the dashboard agrees with the alerts B1 writes to Gold.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

DROUGHT_DEPLETION_FRACTION = 0.5
WATERLOGGING_MARGIN_PCT = 10.0

CROP_STAGES = {
    "germination": "Nảy mầm",
    "vegetative": "Thân lá",
    "flowering": "Ra hoa",
    "capsule": "Tạo quả",
    "ripening": "Chín",
}


@dataclass(frozen=True)
class Block:
    block_id: str
    farm_id: str
    name: str
    area_ha: float
    variety_code: str
    sowing_date: date
    field_capacity_pct: float
    wilting_point_pct: float
    soil_type: str = ""
    node_id: str = ""

    @property
    def short(self) -> str:
        return self.block_id.rsplit("-", 1)[-1]

    @property
    def drought_threshold(self) -> float:
        return self.wilting_point_pct + DROUGHT_DEPLETION_FRACTION * (self.field_capacity_pct - self.wilting_point_pct)

    @property
    def waterlogging_threshold(self) -> float:
        return self.field_capacity_pct + WATERLOGGING_MARGIN_PCT

    def moisture_state(self, moisture: float | None) -> tuple[str, str]:
        """Status key (ok/watch/risk/nodata) and label of one soil moisture value."""
        if moisture is None:
            return "nodata", "Chưa có số đo"
        if moisture < self.wilting_point_pct:
            return "risk", "Dưới điểm héo"
        if moisture < self.drought_threshold:
            return "watch", "Khô, dưới ngưỡng hạn"
        if moisture >= self.waterlogging_threshold:
            return "watch", "Ẩm quá mức, nguy cơ úng"
        return "ok", "Đủ ẩm"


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

    def block(self, block_id: str | None) -> Block | None:
        if not block_id:
            return None
        for farm in self.farms.values():
            if block_id in farm.blocks:
                return farm.blocks[block_id]
        return None

    def crop_stage(self, block: Block, on: date) -> tuple[int, str]:
        """Days after sowing and stage label of a block on a given (event) date."""
        das = (on - block.sowing_date).days
        if das < 0:
            return das, "Chưa gieo"
        for stage in self.varieties.get(block.variety_code, {}).get("stages", []):
            if int(stage["from_das"]) <= das <= int(stage["to_das"]):
                return das, CROP_STAGES.get(stage["stage"], stage["stage"])
        return das, "Quá lịch thu hoạch"

    def block_payload(self, block: Block) -> dict:
        variety = self.varieties.get(block.variety_code, {})
        return {
            "block_id": block.block_id,
            "short": block.short,
            "name": block.name,
            "area_ha": block.area_ha,
            "variety_code": block.variety_code,
            "variety_name": variety.get("name", block.variety_code),
            "sowing_date": block.sowing_date.isoformat(),
            "field_capacity_pct": block.field_capacity_pct,
            "wilting_point_pct": block.wilting_point_pct,
            "drought_threshold": round(block.drought_threshold, 1),
            "waterlogging_threshold": round(block.waterlogging_threshold, 1),
        }


def farm_of(*candidates: object) -> str | None:
    """Farm id from farm_id, block_id or a Kafka key: DT-TMU-01-B01 -> DT-TMU-01."""
    for candidate in candidates:
        if isinstance(candidate, str) and candidate:
            parts = candidate.split("-")
            return "-".join(parts[:3]) if len(parts) >= 3 else candidate
    return None


def load_reference(ref_dir: Path) -> Reference:
    def read(name: str) -> dict:
        return json.loads((ref_dir / name).read_text(encoding="utf-8"))

    farms = {
        item["farm_id"]: Farm(
            farm_id=item["farm_id"], name=item["name"], owner=item.get("owner", ""),
            district=item.get("district", ""), province=item.get("province", ""),
            station_id=item.get("station_id", f"WS-{item['farm_id']}"),
        )
        for item in read("farms.json")["farms"]
    }
    for item in read("blocks.json")["blocks"]:
        if item["farm_id"] in farms:
            farms[item["farm_id"]].blocks[item["block_id"]] = Block(
                block_id=item["block_id"], farm_id=item["farm_id"], name=item.get("name", item["block_id"]),
                area_ha=float(item.get("area_ha", 0)), variety_code=item.get("variety_code", ""),
                sowing_date=date.fromisoformat(item["sowing_date"]),
                field_capacity_pct=float(item["field_capacity_pct"]),
                wilting_point_pct=float(item["wilting_point_pct"]),
                soil_type=item.get("soil_type", ""),
                node_id=item.get("node_id", ""),
            )
    varieties = {item["code"]: item for item in read("varieties.json")["varieties"]}
    season = read("season.json") if (ref_dir / "season.json").is_file() else {}
    return Reference(farms=farms, varieties=varieties, season=season)
