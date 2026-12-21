"""B2: batch Gold -> gold/region_daily, the data behind the "Thông tin chung" page.

Spark reduces Gold to daily values (one per block-day, farm-day and alert type-day);
region_rules.build_rows then applies the disclosure rules (minimum number of farms,
dominance, rounding) and returns one row per day. The table is rewritten in one Delta
commit on every run, like B1, so it always matches the current Gold.

The output holds no farm, block, owner, coordinate or device field: it can be served
by a public API whose role may read only gold/region_daily.

    spark-submit services/spark-jobs/b2_region_daily.py --storage-root s3 --min-farms 3
"""

from __future__ import annotations

import argparse
import os
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql.functions import avg, col, count, sum as spark_sum, to_date
from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

from common import DEFAULT_STORAGE_ROOT, REFERENCE_DIR, STORAGE_ROOT_HELP, create_spark, default_paths, is_delta_table
from region_rules import COLUMNS, GoldDaily, Region, build_rows

SPARK_TYPES = {"date": DateType(), "string": StringType(), "int": IntegerType(), "double": DoubleType(),
               "boolean": BooleanType(), "timestamp": TimestampType()}
REGION_SCHEMA = StructType([StructField(name, SPARK_TYPES[kind]) for name, kind in COLUMNS])


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--storage-root", default=DEFAULT_STORAGE_ROOT, help=STORAGE_ROOT_HELP)
    parser.add_argument("--min-farms", type=int, default=int(os.getenv("REGION_MIN_FARMS", "3")),
                        help="Publish a figure only if at least this many farms contribute (default 3; demo with 2 farms: 2)")
    parser.add_argument("--every", type=int, default=0, metavar="SECONDS",
                        help="Recompute every SECONDS until stopped; 0 (default) runs once and exits")
    return parser


def daily_values(gold: DataFrame | None, alerts: DataFrame | None) -> GoldDaily:
    """Reduce Gold to the small daily aggregates region_rules needs (session time zone = Vietnam)."""
    result = GoldDaily()
    if gold is None:
        return result
    gold = gold.withColumn("day", to_date("window_start"))
    for row in gold.groupBy("day", "block_id").agg(avg("soil_moisture_avg").alias("moisture")).collect():
        if row.day is not None and row.block_id is not None:
            result.block_moisture[(row.day, row.block_id)] = row.moisture
    for row in gold.groupBy("day").agg(avg("soil_completeness_pct").alias("pct")).collect():
        if row.day is not None and row.pct is not None:
            result.completeness[row.day] = float(row.pct)
    # Weather is repeated on every block row of a farm-hour: keep one row per farm and hour.
    hourly = gold.dropDuplicates(["farm_id", "window_start"])
    farm_days = hourly.groupBy("farm_id", "day").agg(
        spark_sum("rain_sum_mm").alias("rain"),
        spark_sum("air_temp_avg").alias("temp_sum"),
        count("air_temp_avg").alias("temp_n"),
    )
    for row in farm_days.collect():
        if row.day is None or row.farm_id is None:
            continue
        result.farm_rain[(row.farm_id, row.day)] = row.rain
        if row.temp_n:
            result.farm_temp[(row.farm_id, row.day)] = (float(row.temp_sum), int(row.temp_n))
    if alerts is not None:
        per_day = alerts.withColumn("day", to_date("detected_at")).groupBy("day", "alert_type").count()
        for row in per_day.collect():
            if row.day is not None and row.alert_type is not None:
                result.alerts[(row.day, str(row.alert_type))] = int(row["count"])
    return result


def build_region_daily(spark, gold: DataFrame | None, alerts: DataFrame | None, region: Region,
                       min_farms: int) -> DataFrame:
    rows = build_rows(region, daily_values(gold, alerts), min_farms)
    return spark.createDataFrame([tuple(row[name] for name, _ in COLUMNS) for row in rows], REGION_SCHEMA)


def run_once(spark, paths: dict, region: Region, min_farms: int) -> int:
    gold = spark.read.format("delta").load(paths["gold"]) if is_delta_table(spark, paths["gold"]) else None
    alerts = spark.read.format("delta").load(paths["gold_alerts"]) if is_delta_table(spark, paths["gold_alerts"]) else None
    table = build_region_daily(spark, gold, alerts, region, min_farms)
    table.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(paths["gold_region"])
    days = table.count()
    print(f"B2 wrote {days} day(s) to gold/region_daily (min_farms={min_farms})", flush=True)
    return days


def main() -> None:
    args = build_parser().parse_args()
    if args.every < 0:
        raise ValueError("--every must be 0 or greater")
    paths = default_paths(args.storage_root)
    region = Region.load(REFERENCE_DIR)
    spark = create_spark("agristream-b2-region-daily")
    try:
        if args.every == 0:
            run_once(spark, paths, region, args.min_farms)
            return
        while True:  # Compose service b2-region; a failed run is logged and retried
            started = time.monotonic()
            stamp = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
            try:
                run_once(spark, paths, region, args.min_farms)
            except Exception as error:  # noqa: BLE001
                print(f"B2 {stamp}: run failed ({type(error).__name__}: {error}); retrying in {args.every}s", flush=True)
            time.sleep(max(0.0, args.every - (time.monotonic() - started)))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
