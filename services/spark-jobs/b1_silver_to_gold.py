"""B1: deterministic batch aggregation from Silver to hourly Gold.

Writes two Gold datasets: ``block_hourly_metrics`` (with crop context) and
``block_alerts`` (sesame agronomic alerts, scope P0-13).
"""

from __future__ import annotations

import argparse

from pyspark.sql.functions import avg, col, count, countDistinct, lit, max as spark_max, min as spark_min, sum as spark_sum, window, when

from agronomy import add_crop_context, build_alerts, finalize_gold
from common import DEFAULT_STORAGE_ROOT, STORAGE_ROOT_HELP, create_spark, default_paths, is_delta_table, join_path, topic_path_name


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--storage-root", default=DEFAULT_STORAGE_ROOT, help=STORAGE_ROOT_HELP)
    return parser


def build_gold(soil, weather):
    """Build deterministic hourly Gold rows from typed Silver DataFrames."""
    soil = soil.where("event_time IS NOT NULL AND block_id IS NOT NULL")
    soil_agg = soil.groupBy("tenant_id", "farm_id", "block_id", window("event_time", "1 hour").alias("hour")).agg(
        avg(when(col("measurement_valid"), col("soil_moisture_pct"))).alias("soil_moisture_avg"),
        spark_min(when(col("measurement_valid"), col("soil_moisture_pct"))).alias("soil_moisture_min"),
        spark_max(when(col("measurement_valid"), col("soil_moisture_pct"))).alias("soil_moisture_max"),
        avg(when(col("measurement_valid"), col("soil_temp_c"))).alias("soil_temp_avg"),
        avg(when(col("measurement_valid"), col("soil_ec_ds_m"))).alias("soil_ec_avg"),
        count(when(col("measurement_valid"), lit(1))).alias("valid_count"),
        count(when(~col("measurement_valid"), lit(1))).alias("invalid_count"),
    )
    weather_agg = weather.where("event_time IS NOT NULL AND farm_id IS NOT NULL").groupBy(
        "tenant_id", "farm_id", window("event_time", "1 hour").alias("hour")
    ).agg(
        avg(when(col("measurement_valid"), col("air_temp_c"))).alias("air_temp_avg"),
        spark_sum(when(col("measurement_valid"), col("rain_mm"))).alias("rain_sum_mm"),
        countDistinct(when(col("measurement_valid"), col("event_id"))).alias("weather_valid_count"),
    )
    joined = soil_agg.join(weather_agg, ["tenant_id", "farm_id", "hour"], "left")
    return joined.withColumn(
        "soil_completeness_pct", when(col("valid_count") >= 4, lit(100.0)).otherwise(col("valid_count") * lit(25.0))
    ).withColumn(
        "weather_completeness_pct", when(col("weather_valid_count").isNull(), lit(None).cast("double")).when(col("weather_valid_count") >= 4, lit(100.0)).otherwise(col("weather_valid_count") * lit(25.0))
    ).select(
        "tenant_id", "farm_id", "block_id", col("hour.start").alias("window_start"), col("hour.end").alias("window_end"),
        "soil_moisture_avg", "soil_moisture_min", "soil_moisture_max", "soil_temp_avg", "soil_ec_avg",
        "valid_count", "invalid_count", "soil_completeness_pct", "air_temp_avg", "rain_sum_mm", "weather_valid_count", "weather_completeness_pct",
    )


def main() -> None:
    args = build_parser().parse_args()
    paths = default_paths(args.storage_root)
    spark = create_spark("agristream-b1-silver-to-hourly-gold")
    soil_path = join_path(paths["silver"], topic_path_name("soil-readings"))
    weather_path = join_path(paths["silver"], topic_path_name("weather-readings"))
    if not is_delta_table(spark, soil_path) or not is_delta_table(spark, weather_path):
        raise FileNotFoundError("Both Silver soil and weather Delta tables are required; run S1 and S2 first")

    soil = spark.read.format("delta").load(soil_path)
    weather = spark.read.format("delta").load(weather_path)
    gold = build_gold(soil, weather)
    enriched = add_crop_context(gold).cache()
    # Overwrite keeps reruns deterministic: each run replaces the whole Gold
    # table in one Delta commit, and an empty result still replaces old alerts.
    (
        finalize_gold(enriched, gold.columns).write.format("delta")
        .mode("overwrite").option("overwriteSchema", "true").save(paths["gold"])
    )
    alerts = build_alerts(enriched)
    alerts.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(paths["gold_alerts"])
    print(f"B1 wrote Gold metrics and {alerts.count()} agronomic alerts")
    spark.stop()


if __name__ == "__main__":
    main()
