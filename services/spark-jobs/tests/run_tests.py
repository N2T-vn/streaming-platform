"""Small local Spark regression suite for S2 and B1.

Run with spark-submit from the Spark container.  It intentionally uses only
in-memory DataFrames and therefore does not modify the lakehouse outputs.
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import Row, SparkSession
from pyspark.sql.functions import col

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from b1_silver_to_gold import build_gold  # noqa: E402
from s2_bronze_to_silver import prepare_silver  # noqa: E402


def assert_close(actual: float, expected: float) -> None:
    assert abs(actual - expected) < 1e-6, (actual, expected)


def main() -> None:
    spark = SparkSession.builder.master("local[2]").appName("agristream-spark-regression").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    timestamp = datetime(2026, 1, 1, 1, 10, tzinfo=timezone.utc)
    rows = [
        Row(topic="soil-readings", partition=0, offset=1, kafka_timestamp=timestamp, ingested_at=timestamp, kafka_key="DT-TMU-01-B01", raw_value='{"schema_version":"1.0","event_id":"soil-1","node_id":"SN-DT-TMU-01-B01","farm_id":"DT-TMU-01","block_id":"DT-TMU-01-B01","measured_at":"2026-01-01T08:10:00+07:00","soil_moisture_pct":40.0,"soil_temp_c":28.0,"soil_ec_ds_m":0.5,"battery_v":4.0,"rssi_dbm":-70}'),
        Row(topic="soil-readings", partition=0, offset=2, kafka_timestamp=timestamp, ingested_at=timestamp, kafka_key="DT-TMU-01-B01", raw_value='{"schema_version":"1.0","event_id":"soil-1","node_id":"SN-DT-TMU-01-B01","farm_id":"DT-TMU-01","block_id":"DT-TMU-01-B01","measured_at":"2026-01-01T08:10:00+07:00","soil_moisture_pct":40.0,"soil_temp_c":28.0,"soil_ec_ds_m":0.5,"battery_v":4.0,"rssi_dbm":-70}'),
        Row(topic="soil-readings", partition=0, offset=3, kafka_timestamp=timestamp, ingested_at=timestamp, kafka_key="DT-TMU-01-B01", raw_value='{"schema_version":"1.0","event_id":"soil-2","node_id":"SN-DT-TMU-01-B01","farm_id":"DT-TMU-01","block_id":"DT-TMU-01-B01","measured_at":"2026-01-01T08:20:00+07:00","soil_moisture_pct":150.0,"soil_temp_c":29.0,"soil_ec_ds_m":0.5,"battery_v":4.0,"rssi_dbm":-70}'),
        Row(topic="weather-readings", partition=1, offset=1, kafka_timestamp=timestamp, ingested_at=timestamp, kafka_key="DT-TMU-01", raw_value='{"schema_version":"1.0","event_id":"weather-1","station_id":"WS-DT-TMU-01","farm_id":"DT-TMU-01","observed_at":"2026-01-01T08:15:00+07:00","air_temp_c":30.0,"air_rh_pct":70.0,"rain_mm":5.0,"wind_speed_ms":2.0,"solar_rad_wm2":100.0}'),
        Row(topic="farm-activities", partition=2, offset=1, kafka_timestamp=timestamp, ingested_at=timestamp, kafka_key="DT-TMU-01-B01", raw_value='{"schema_version":"1.0","event_id":"activity-1","activity_id":"ACT-1","farm_id":"DT-TMU-01","block_id":"DT-TMU-01-B01","activity_type":"irrigation","performed_at":"2026-01-01T08:15:00+07:00","recorded_at":"2026-01-01T08:20:00+07:00","actor_id":"FARMER-017","details":{"method":"sprinkler","water_mm":12.0}}'),
        Row(topic="farm-activities", partition=2, offset=2, kafka_timestamp=timestamp, ingested_at=timestamp, kafka_key="DT-TMU-01-B01", raw_value='{"schema_version":"1.0","event_id":"activity-2","activity_id":"ACT-2","farm_id":"DT-TMU-01","block_id":"DT-TMU-01-B01","activity_type":"unknown","performed_at":"2026-01-01T08:15:00+07:00","recorded_at":"2026-01-01T08:20:00+07:00","actor_id":"FARMER-017","details":{}}'),
        Row(topic="soil-readings", partition=0, offset=4, kafka_timestamp=timestamp, ingested_at=timestamp, kafka_key="bad", raw_value="not-json"),
        Row(topic="soil-readings", partition=0, offset=5, kafka_timestamp=timestamp, ingested_at=timestamp, kafka_key="DT-CLA-02-B01", raw_value='{"schema_version":"1.0","event_id":"soil-3","node_id":"SN-DT-CLA-02-B01","farm_id":"DT-CLA-02","block_id":"DT-CLA-02-B01","measured_at":"2026-01-01T08:20:00+07:00","soil_moisture_pct":50.0,"soil_temp_c":28.0,"soil_ec_ds_m":0.5,"battery_v":4.0,"rssi_dbm":-70}'),
    ]
    bronze = spark.createDataFrame(rows)
    prepared = prepare_silver(bronze)
    assert prepared.where(col("structural_error").isNotNull()).count() == 2
    valid = prepared.where(col("structural_error").isNull()).withColumn("measurement_valid", col("measurement_invalid_reason").isNull()).dropDuplicates(["dedup_key"])
    assert valid.where(col("topic") == "soil-readings").count() == 3
    assert valid.where(col("measurement_valid") == False).count() == 1
    assert valid.where(col("tenant_id") == "TEN-002").count() == 1
    activity = valid.where(col("topic") == "farm-activities").first()
    assert activity.details_json == '{"method":"sprinkler","water_mm":12.0}'

    soil = valid.where(col("topic") == "soil-readings")
    weather = valid.where(col("topic") == "weather-readings")
    gold = build_gold(soil, weather).collect()
    first = next(row for row in gold if row.block_id == "DT-TMU-01-B01")
    assert_close(first.soil_moisture_avg, 40.0)
    assert first.valid_count == 1 and first.invalid_count == 1
    assert_close(first.rain_sum_mm, 5.0)
    assert first.weather_valid_count == 1
    assert len({(row.tenant_id, row.farm_id, row.block_id) for row in gold}) == 2

    # Missing weather is represented as null, not as zero rainfall.
    no_weather = build_gold(soil, weather.limit(0)).collect()
    assert all(row.rain_sum_mm is None and row.weather_valid_count is None for row in no_weather)

    # A late event remains queryable; the streaming watermark controls when it
    # is accepted, while the pure transform itself does not discard it.
    late = rows[0].asDict()
    late["offset"] = 99
    late["raw_value"] = late["raw_value"].replace("soil-1", "soil-late").replace("08:10", "00:10")
    late_result = prepare_silver(spark.createDataFrame([Row(**late)])).first()
    assert late_result.event_time is not None and late_result.structural_error is None

    # Cloud provenance: IoT Rule adds ingest_client_id/iot_received_at_ms; a gateway
    # may only send its own farm's data, and both fields are optional locally.
    cloud = rows[0].asDict()
    cloud["raw_value"] = cloud["raw_value"][:-1] + ',"ingest_client_id":"DT-TMU-01","iot_received_at_ms":1767229800123}'
    spoofed = dict(cloud, offset=100, raw_value=cloud["raw_value"].replace('"ingest_client_id":"DT-TMU-01"', '"ingest_client_id":"DT-CLA-02"'))
    provenance = {row.offset: row for row in prepare_silver(spark.createDataFrame([Row(**cloud), Row(**spoofed)])).collect()}
    assert provenance[1].structural_error is None and provenance[1].ingest_client_id == "DT-TMU-01"
    assert provenance[1].iot_received_at is not None
    assert provenance[100].structural_error == "ingest_client_mismatch"
    assert prepare_silver(bronze).where(col("ingest_client_id").isNotNull()).count() == 0

    # B1 is deterministic: rerunning the same input produces the same rows.
    rerun = build_gold(soil, weather).collect()
    assert sorted(gold, key=lambda row: (row.tenant_id, row.block_id)) == sorted(rerun, key=lambda row: (row.tenant_id, row.block_id))
    print("Spark regression tests passed")
    spark.stop()


if __name__ == "__main__":
    main()
