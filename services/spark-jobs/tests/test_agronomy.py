"""Regression checks for sesame crop context and agronomic alerts (P0-13).

Runs entirely in memory (no Kafka, no lakehouse writes):

    python services/spark-jobs/tests/test_agronomy.py

or, in the Spark container, with spark-submit.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import Row, SparkSession
from pyspark.sql.functions import col, date_format
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

SPARK_JOBS = Path(__file__).resolve().parents[1]
REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(SPARK_JOBS))
sys.path.insert(0, str(REPO / "services" / "replayer"))

from agronomy import add_crop_context, build_alerts  # noqa: E402
from b1_silver_to_gold import build_gold  # noqa: E402
from generator import generate_events  # noqa: E402
from s2_bronze_to_silver import prepare_silver  # noqa: E402

ISO = "yyyy-MM-dd'T'HH:mm:ssXXX"
GOLD_SCHEMA = StructType(
    [
        StructField("tenant_id", StringType()),
        StructField("farm_id", StringType()),
        StructField("block_id", StringType()),
        StructField("window_start", TimestampType()),
        StructField("window_end", TimestampType()),
        StructField("soil_moisture_avg", DoubleType()),
        StructField("rain_sum_mm", DoubleType()),
    ]
)


def hourly_rows(block_id: str, start: str, moistures: list[float | None]) -> list[tuple]:
    farm_id = block_id.rsplit("-B", 1)[0]
    tenant = {"DT-TMU-01": "TEN-001", "DT-CLA-02": "TEN-002"}[farm_id]
    first = datetime.fromisoformat(start)
    rows = []
    for index, moisture in enumerate(moistures):
        if moisture is None:  # missing hour: no Gold row
            continue
        window_start = first + timedelta(hours=index)
        rows.append((tenant, farm_id, block_id, window_start, window_start + timedelta(hours=1), float(moisture), 0.0))
    return rows


def run_pipeline(spark, events):
    """Generator events -> Bronze-like rows -> Silver -> Gold -> crop context -> alerts."""
    timestamp = datetime.fromisoformat("2026-01-10T08:00:00+07:00")
    bronze = spark.createDataFrame(
        [
            Row(
                topic=event.topic,
                partition=0,
                offset=offset,
                kafka_timestamp=timestamp,
                ingested_at=timestamp,
                kafka_key=event.key,
                raw_value=json.dumps(event.payload),
            )
            for offset, event in enumerate(events)
        ]
    )
    silver = prepare_silver(bronze).where(col("structural_error").isNull())
    silver = silver.dropDuplicates(["dedup_key"]).withColumn("measurement_valid", col("measurement_invalid_reason").isNull())
    gold = build_gold(silver.where(col("topic") == "soil-readings"), silver.where(col("topic") == "weather-readings"))
    enriched = add_crop_context(gold).cache()
    return enriched, build_alerts(enriched)


def check_crop_stage(spark) -> None:
    rows = []
    # DT-TMU-01-B01: DH-1 sown 2025-12-04; flowering DAS 31-50, ripening to 73.
    for day, _ in (("2025-12-01", None), ("2025-12-04", None), ("2026-01-04", None), ("2026-01-23", None), ("2026-01-24", None), ("2026-02-20", None)):
        rows += hourly_rows("DT-TMU-01-B01", f"{day}T08:00:00+07:00", [35.0])
    gold = spark.createDataFrame(rows, GOLD_SCHEMA)
    result = {
        row.day: (row.days_after_sowing, row.crop_stage)
        for row in add_crop_context(gold).select(
            date_format("window_start", "yyyy-MM-dd").alias("day"), "days_after_sowing", "crop_stage"
        ).collect()
    }
    assert result == {
        "2025-12-01": (-3, "pre_sowing"),
        "2025-12-04": (0, "germination"),
        "2026-01-04": (31, "flowering"),
        "2026-01-23": (50, "flowering"),
        "2026-01-24": (51, "capsule"),
        "2026-02-20": (78, "post_harvest"),
    }, result


def check_episode_rules(spark) -> None:
    # Flowering block (DT-TMU-01-B01 on 2026-01-10). Drought threshold = 18 + 0.5 * (38 - 18) = 28.
    dry = hourly_rows("DT-TMU-01-B01", "2026-01-10T00:00:00+07:00", [25, 25, 25, 30, 25, None, 25, 25, 26])
    # Waterlogging threshold = 38 + 10 = 48; poor drainage block -> critical.
    wet = hourly_rows("DT-TMU-01-B03", "2026-01-10T00:00:00+07:00", [50, 50, 47, 50, 50, 50, 50])
    # Vegetative block: dry, but drought_at_flowering must not fire.
    vegetative = hourly_rows("DT-TMU-01-B02", "2026-01-10T00:00:00+07:00", [20, 20, 20])
    alerts = build_alerts(add_crop_context(spark.createDataFrame(dry + wet + vegetative, GOLD_SCHEMA)))
    result = sorted(
        (row.block_id, row.alert_type, row.severity, row.start)
        for row in alerts.select("block_id", "alert_type", "severity", date_format("window_start", "HH:mm").alias("start")).collect()
    )
    assert result == [
        # 00-02 is one episode (onset 01:00); 03:00 breaks it; 05:00 missing breaks 04:00; 06-08 is a new episode.
        ("DT-TMU-01-B01", "drought_at_flowering", "warning", "01:00"),
        ("DT-TMU-01-B01", "drought_at_flowering", "warning", "07:00"),
        # 00-01 too short (needs 3 hours); 03-06 is one episode with onset 05:00.
        ("DT-TMU-01-B03", "waterlogging", "critical", "05:00"),
    ], result


def check_scenario(spark) -> None:
    expected = json.loads((REPO / "tests" / "expected" / "scenario-agronomic-alerts-seed-42.json").read_text(encoding="utf-8"))
    start = datetime.fromisoformat(expected["event_start"])
    events = generate_events(start, start, expected["ticks"], 900, 15, expected["seed"], 4, expected["scenario"])
    enriched, alerts = run_pipeline(spark, events)

    assert enriched.count() == expected["expected_gold"]["hourly_blocks"]
    stages = {
        row.block_id: {"variety_code": row.variety_code, "days_after_sowing": row.days_after_sowing, "crop_stage": row.crop_stage}
        for row in enriched.select("block_id", "variety_code", "days_after_sowing", "crop_stage").distinct().collect()
    }
    assert stages == expected["expected_gold"]["crop_stage_by_block"], stages

    actual = sorted(
        (row.tenant_id, row.block_id, row.alert_type, row.severity, row.start)
        for row in alerts.select("tenant_id", "block_id", "alert_type", "severity", date_format("window_start", ISO).alias("start")).collect()
    )
    wanted = sorted((a["tenant_id"], a["block_id"], a["alert_type"], a["severity"], a["window_start"]) for a in expected["expected_alerts"])
    assert actual == wanted, actual

    # Rerun gives identical alert ids (B1 overwrite stays deterministic).
    _, rerun = run_pipeline(spark, events)
    assert sorted(r.alert_id for r in alerts.collect()) == sorted(r.alert_id for r in rerun.collect())

    # Same seed without injected anomalies: no alerts at all (no false positives).
    normal = generate_events(start, start, expected["ticks"], 900, 15, expected["seed"], 4, "normal")
    _, normal_alerts = run_pipeline(spark, normal)
    assert normal_alerts.count() == 0, normal_alerts.collect()


def main() -> None:
    spark = SparkSession.builder.master("local[2]").appName("agristream-agronomy-regression").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    try:
        check_crop_stage(spark)
        check_episode_rules(spark)
        check_scenario(spark)
        print("Agronomy regression checks passed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
