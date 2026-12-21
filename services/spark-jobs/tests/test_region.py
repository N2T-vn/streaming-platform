"""Checks for B2 (gold/region_daily): disclosure rules and the Spark daily reduction.

Runs in memory, writes nothing:

    python services/spark-jobs/tests/test_region.py          # rules only needs no Spark
    spark-submit services/spark-jobs/tests/test_region.py    # in the Spark container
"""

from __future__ import annotations

import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

SPARK_JOBS = Path(__file__).resolve().parents[1]
REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(SPARK_JOBS))

from region_rules import COLUMNS, GoldDaily, Region, build_rows  # noqa: E402

REGION = Region.load(REPO / "data" / "reference")
FARM_IDS = ("DT-TMU-01", "DT-CLA-02")
DAY = date(2026, 1, 10)
IDENTIFYING = ("DT-", "-B0", "HTX", "THT", "WS-", "SN-", "105.", "10.5")


def sample_gold() -> GoldDaily:
    gold = GoldDaily()
    for block_id, block in REGION.blocks.items():
        if block.farm_id not in FARM_IDS:
            continue
        # B01 of each farm is dry, the others are fine.
        gold.block_moisture[(DAY, block_id)] = 20.0 if block_id.endswith("B01") else 33.0
        gold.block_moisture[(DAY - timedelta(days=1), block_id)] = 33.0
    gold.completeness[DAY] = 98.0
    for farm in FARM_IDS:
        gold.farm_rain[(farm, DAY)] = 4.0
        gold.farm_rain[(farm, DAY - timedelta(days=3))] = 10.0
        gold.farm_rain[(farm, DAY - timedelta(days=9))] = 50.0  # outside the 7-day window
        gold.farm_temp[(farm, DAY)] = (30.2 * 24, 24)
    gold.alerts[(DAY, "drought_at_flowering")] = 2
    gold.alerts[(DAY - timedelta(days=8), "waterlogging")] = 5  # outside the window
    return gold


def assert_no_identifiers(rows: list[dict]) -> None:
    text = json.dumps(rows, default=str, ensure_ascii=False)
    for marker in IDENTIFYING:
        assert marker not in text, marker


def test_rules() -> None:
    gold = sample_gold()
    rows = build_rows(REGION, gold, min_farms=2, now=datetime(2026, 1, 11, tzinfo=timezone.utc))
    assert [row["day"] for row in rows] == [DAY - timedelta(days=1), DAY]
    assert all(set(row) == {name for name, _ in COLUMNS} for row in rows)
    row = rows[-1]
    assert row["farms_total"] == 3 and row["farms_reporting"] == 2 and row["completeness_pct"] == 100
    assert row["scale_published"] and row["area_ha"] > 0 and row["sown_pct"] == 100
    assert row["risk_published"] and row["drought_pct"] > 0 and row["drought_pct"] + row["ok_pct"] + row["waterlogging_pct"] in (95, 100, 105)
    assert row["rain_day_mm"] == 4 and row["rain_7d_mm"] == 14 and row["air_temp_avg"] == 30.0
    assert row["alerts_7d_total"] == 2 and json.loads(row["alerts_by_type_json"]) == {"drought_at_flowering": 2}
    districts = json.loads(row["districts_json"])
    assert districts and not any(item["published"] for item in districts)  # one farm per district
    assert_no_identifiers(rows)

    strict = build_rows(REGION, gold, min_farms=3)[-1]
    assert strict["scale_published"]  # three registered farms
    assert not strict["risk_published"] and strict["drought_pct"] is None
    assert "cần ít nhất 3" in strict["risk_reason"] and strict["rain_day_mm"] is None

    empty = build_rows(REGION, GoldDaily(), min_farms=2, today=date(2026, 12, 12))
    assert len(empty) == 1 and empty[0]["day"] == date(2026, 3, 20)
    assert not empty[0]["risk_published"] and empty[0]["farms_reporting"] == 0
    print("region rules: ok")


def test_spark() -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

    from b2_region_daily import build_region_daily, daily_values

    spark = SparkSession.builder.master("local[1]").appName("agristream-b2-test").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    vn = timezone(timedelta(hours=7))
    gold_schema = StructType([StructField(name, kind) for name, kind in (
        ("farm_id", StringType()), ("block_id", StringType()), ("window_start", TimestampType()),
        ("soil_moisture_avg", DoubleType()), ("soil_completeness_pct", DoubleType()),
        ("air_temp_avg", DoubleType()), ("rain_sum_mm", DoubleType()))])
    rows = []
    for farm in FARM_IDS:
        blocks = [b for b in REGION.blocks.values() if b.farm_id == farm]
        for hour in (0, 23):  # 00:xx and 23:xx Vietnam time: same calendar day
            start = datetime(2026, 1, 10, hour, tzinfo=vn)
            for block in blocks:
                moisture = 20.0 if block.block_id.endswith("B01") else 33.0
                rows.append((farm, block.block_id, start, moisture, 100.0, 30.0, 2.0))
    gold = spark.createDataFrame(rows, gold_schema)
    alerts = spark.createDataFrame(
        [("DT-TMU-01", datetime(2026, 1, 10, 9, tzinfo=vn), "drought_at_flowering")],
        "farm_id string, detected_at timestamp, alert_type string")

    daily = daily_values(gold, alerts)
    assert {day for day, _ in daily.block_moisture} == {DAY}
    assert daily.farm_rain[("DT-TMU-01", DAY)] == 4.0  # 2 hours x 2 mm, not x blocks
    assert daily.farm_temp[("DT-TMU-01", DAY)] == (60.0, 2)
    assert daily.alerts == {(DAY, "drought_at_flowering"): 1}

    table = build_region_daily(spark, gold, alerts, REGION, 2).collect()
    assert len(table) == 1 and table[0].day == DAY and table[0].risk_published and table[0].rain_day_mm == 4
    assert build_region_daily(spark, None, None, REGION, 2).count() == 1
    spark.stop()
    print("B2 Spark reduction: ok")


if __name__ == "__main__":
    test_rules()
    try:
        import pyspark  # noqa: F401
    except ImportError:
        print("pyspark not installed: Spark part skipped")
    else:
        test_spark()
