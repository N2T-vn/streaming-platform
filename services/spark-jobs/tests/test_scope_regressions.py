"""Regression checks for local identity validation and weather aggregation."""

import json
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import Row, SparkSession
from pyspark.sql.functions import col

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from b1_silver_to_gold import build_gold
from s2_bronze_to_silver import prepare_silver


def main():
    spark = SparkSession.builder.master("local[2]").appName("scope-regressions").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    time = datetime.fromisoformat("2026-01-01T08:00:00+07:00")
    soil = {
        "schema_version": "1.0", "event_id": "soil-1", "farm_id": "DT-TMU-01",
        "block_id": "DT-TMU-01-B01", "node_id": "SN-DT-TMU-01-B01",
        "measured_at": "2026-01-01T08:00:00+07:00", "soil_moisture_pct": 30,
        "soil_temp_c": 28, "soil_ec_ds_m": 0.5,
    }
    weather = {
        "schema_version": "1.0", "event_id": "weather-1", "farm_id": "DT-TMU-01",
        "station_id": "WS-DT-TMU-01", "observed_at": "2026-01-01T08:00:00+07:00",
        "air_temp_c": 30, "air_rh_pct": 70, "rain_mm": 1,
    }
    invalid_weather = {**weather, "event_id": "weather-2", "rain_mm": 500}
    bad_node = {**soil, "event_id": "bad-node", "node_id": "SN-DT-CLA-02-B01"}
    bad_block = {**soil, "event_id": "bad-block", "block_id": "DT-CLA-02-B01"}
    bad_version = {**soil, "event_id": "bad-version", "schema_version": None}
    rows = []
    for offset, (topic, payload) in enumerate([
        ("soil-readings", soil), ("weather-readings", weather),
        ("weather-readings", invalid_weather), ("soil-readings", bad_node),
        ("soil-readings", bad_block), ("soil-readings", bad_version),
    ]):
        rows.append(Row(topic=topic, partition=0, offset=offset, kafka_timestamp=time,
                        ingested_at=time, kafka_key="key", raw_value=json.dumps(payload)))
    try:
        prepared = prepare_silver(spark.createDataFrame(rows)).cache()
        errors = {row.event_id: row.structural_error for row in prepared.where(
            col("structural_error").isNotNull()
        ).select("event_id", "structural_error").collect()}
        assert errors == {
            "bad-node": "unrecognized_node",
            "bad-block": "unrecognized_block_or_farm",
            "bad-version": "unsupported_schema_version",
        }, errors
        valid = prepared.where(col("structural_error").isNull()).withColumn(
            "measurement_valid", col("measurement_invalid_reason").isNull()
        )
        result = build_gold(valid.where(col("topic") == "soil-readings"),
                            valid.where(col("topic") == "weather-readings")).first()
        assert result.rain_sum_mm == 1.0 and result.weather_valid_count == 1, result
        print("Scope regression checks passed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
