"""S2: parse and quality-check Bronze into typed Silver and Quarantine."""

from __future__ import annotations

import argparse
import time

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    concat_ws,
    create_map,
    from_json,
    get_json_object,
    lit,
    to_timestamp,
    when,
)

from common import (
    BLOCKS,
    DEFAULT_STORAGE_ROOT,
    FARMS,
    STORAGE_ROOT_HELP,
    TENANT_BY_FARM,
    activity_schema,
    create_spark,
    default_paths,
    is_delta_table,
    join_path,
    soil_schema,
    topic_path_name,
    weather_schema,
)


def parse_topic(bronze: DataFrame, topic: str, schema, time_field: str, id_field: str, fields: list[str]) -> DataFrame:
    parsed = bronze.where(col("topic") == topic).withColumn("parsed", from_json(col("raw_value"), schema))
    selected = parsed.select(
        "topic", "partition", "offset", "kafka_timestamp", "ingested_at", "kafka_key", "raw_value",
        col("parsed.event_id").alias("event_id"),
        col("parsed.schema_version").alias("schema_version"),
        col(f"parsed.{id_field}").alias(id_field),
        *[col(f"parsed.{field}").alias(field) for field in fields],
        to_timestamp(col(f"parsed.{time_field}")).alias("event_time"),
    )
    return selected


def prepare_silver(bronze: DataFrame) -> DataFrame:
    soil = parse_topic(
        bronze, "soil-readings", soil_schema(), "measured_at", "node_id",
        ["farm_id", "block_id", "soil_moisture_pct", "soil_temp_c", "soil_ec_ds_m", "battery_v", "rssi_dbm"],
    ).withColumn("station_id", lit(None).cast("string")).withColumn("activity_id", lit(None).cast("string"))
    weather = parse_topic(
        bronze, "weather-readings", weather_schema(), "observed_at", "station_id",
        ["farm_id", "air_temp_c", "air_rh_pct", "rain_mm", "wind_speed_ms", "solar_rad_wm2"],
    ).withColumn("block_id", lit(None).cast("string")).withColumn("node_id", lit(None).cast("string")).withColumn("activity_id", lit(None).cast("string"))
    activity = parse_topic(
        bronze, "farm-activities", activity_schema(), "performed_at", "activity_id",
        ["farm_id", "block_id", "activity_type", "recorded_at", "actor_id"],
    ).withColumn("station_id", lit(None).cast("string")).withColumn("node_id", lit(None).cast("string")).withColumn("details_json", get_json_object(col("raw_value"), "$.details"))
    common = [
        "topic", "partition", "offset", "kafka_timestamp", "ingested_at", "kafka_key", "raw_value",
        "event_id", "schema_version", "farm_id", "block_id", "node_id", "station_id", "activity_id",
        "event_time", "soil_moisture_pct", "soil_temp_c", "soil_ec_ds_m", "battery_v", "rssi_dbm",
        "air_temp_c", "air_rh_pct", "rain_mm", "wind_speed_ms", "solar_rad_wm2", "activity_type",
        "recorded_at", "actor_id",
        "details_json",
    ]
    soil = soil.select(*[col(name) if name in soil.columns else lit(None).alias(name) for name in common])
    weather = weather.select(*[col(name) if name in weather.columns else lit(None).alias(name) for name in common])
    activity = activity.select(*[col(name) if name in activity.columns else lit(None).alias(name) for name in common])
    combined = soil.unionByName(weather).unionByName(activity)
    # Cloud path only (IoT Rule adds them, data-contract.md "MQTT"): the authenticated
    # gateway client ID and the time IoT Core received the message. Null locally.
    combined = combined.withColumn("ingest_client_id", get_json_object(col("raw_value"), "$.ingest_client_id")).withColumn(
        "iot_received_at",
        (get_json_object(col("raw_value"), "$.iot_received_at_ms").cast("double") / 1000).cast("timestamp"),
    )

    tenant_entries = []
    for farm_id, tenant_id in TENANT_BY_FARM.items():
        tenant_entries.extend([lit(farm_id), lit(tenant_id)])
    tenant_map = create_map(*tenant_entries)
    combined = combined.withColumn("tenant_id", tenant_map[col("farm_id")])
    block_entries = []
    node_entries = []
    station_entries = []
    for block in BLOCKS:
        block_entries.extend([lit(block["block_id"]), lit(block["farm_id"])])
        node_entries.extend([lit(block["block_id"]), lit(block["node_id"])])
    for farm in FARMS:
        station_entries.extend([lit(farm["farm_id"]), lit(farm["station_id"])])
    registered_farm = create_map(*block_entries)[col("block_id")]
    registered_node = create_map(*node_entries)[col("block_id")]
    registered_station = create_map(*station_entries)[col("farm_id")]

    structural_reason = (
        when(col("event_id").isNull() & col("raw_value").isNotNull(), lit("invalid_json_or_missing_event_id"))
        .when(col("schema_version").isNull() | (col("schema_version") != "1.0"), lit("unsupported_schema_version"))
        .when(col("event_id").isNull(), lit("missing_event_id"))
        .when(col("farm_id").isNull(), lit("missing_farm_id"))
        .when(col("tenant_id").isNull(), lit("unrecognized_farm"))
        # The gateway's IoT thing name is its farm_id: a payload claiming another farm is rejected.
        .when(col("ingest_client_id").isNotNull() & (col("ingest_client_id") != col("farm_id")), lit("ingest_client_mismatch"))
        .when(
            col("topic").isin("soil-readings", "farm-activities")
            & (registered_farm.isNull() | (registered_farm != col("farm_id"))),
            lit("unrecognized_block_or_farm"),
        )
        .when(
            (col("topic") == "soil-readings")
            & (col("node_id").isNull() | (col("node_id") != registered_node)),
            lit("unrecognized_node"),
        )
        .when(
            (col("topic") == "weather-readings")
            & (col("station_id").isNull() | (col("station_id") != registered_station)),
            lit("unrecognized_station"),
        )
        .when((col("topic") == "farm-activities") & col("activity_id").isNull(), lit("missing_activity_id"))
        .when(col("event_time").isNull(), lit("missing_or_invalid_event_time"))
        .when(
            (col("topic") == "farm-activities")
            & (
                col("activity_type").isNull()
                | ~col("activity_type").isin(
                    "land_prep", "basal_fertilizing", "sowing", "thinning", "top_dressing",
                    "irrigation", "weeding", "pest_scouting", "spraying", "soil_test", "harvest",
                )
            ),
            lit("unsupported_activity_type"),
        )
    )
    combined = combined.withColumn("structural_error", structural_reason)
    combined = combined.withColumn(
        "measurement_invalid_reason",
        when(
            (col("topic") == "soil-readings")
            & (col("soil_moisture_pct").isNotNull())
            & ~col("soil_moisture_pct").between(0, 100),
            lit("soil_moisture_out_of_range"),
        )
        .when(
            (col("topic") == "soil-readings")
            & col("soil_temp_c").isNotNull()
            & ~col("soil_temp_c").between(5, 60),
            lit("soil_temp_out_of_range"),
        )
        .when(
            (col("topic") == "soil-readings")
            & col("soil_ec_ds_m").isNotNull()
            & ~col("soil_ec_ds_m").between(0, 10),
            lit("soil_ec_out_of_range"),
        )
        .when(
            (col("topic") == "soil-readings")
            & col("battery_v").isNotNull()
            & ~col("battery_v").between(2.8, 4.2),
            lit("battery_out_of_range"),
        )
        .when(
            (col("topic") == "soil-readings")
            & col("rssi_dbm").isNotNull()
            & ~col("rssi_dbm").between(-140, -30),
            lit("rssi_out_of_range"),
        )
        .when(
            (col("topic") == "weather-readings")
            & col("air_rh_pct").isNotNull()
            & ~col("air_rh_pct").between(0, 100),
            lit("air_rh_out_of_range"),
        ),
    )
    combined = combined.withColumn(
        "measurement_invalid_reason",
        when(
            (col("topic") == "weather-readings")
            & col("air_temp_c").isNotNull()
            & ~col("air_temp_c").between(-50, 60),
            lit("air_temp_out_of_range"),
        ).when(
            (col("topic") == "weather-readings")
            & col("rain_mm").isNotNull()
            & ~col("rain_mm").between(0, 150),
            lit("rain_out_of_range"),
        ).when(
            (col("topic") == "weather-readings")
            & col("wind_speed_ms").isNotNull()
            & ~col("wind_speed_ms").between(0, 60),
            lit("wind_speed_out_of_range"),
        ).when(
            (col("topic") == "weather-readings")
            & col("solar_rad_wm2").isNotNull()
            & ~col("solar_rad_wm2").between(0, 1400),
            lit("solar_rad_out_of_range"),
        ).otherwise(col("measurement_invalid_reason")),
    )
    combined = combined.withColumn(
        "measurement_invalid_reason",
        when(
            (col("topic") == "soil-readings")
            & (
                col("soil_moisture_pct").isNull()
                | col("soil_temp_c").isNull()
                | col("soil_ec_ds_m").isNull()
            )
            & col("measurement_invalid_reason").isNull(),
            lit("missing_soil_measurement"),
        ).when(
            (col("topic") == "weather-readings")
            & (
                col("air_temp_c").isNull()
                | col("air_rh_pct").isNull()
                | col("rain_mm").isNull()
            )
            & col("measurement_invalid_reason").isNull(),
            lit("missing_weather_measurement"),
        ).otherwise(col("measurement_invalid_reason")),
    )
    return combined.withColumn(
        "dedup_key",
        when(col("event_id").isNotNull(), concat_ws(":", col("topic"), col("event_id")))
        .otherwise(concat_ws(":", col("topic"), col("partition"), col("offset"))),
    )


def append_idempotent(frame: DataFrame, path: str, app_id: str, batch_id: int) -> None:
    """Append one micro-batch to a Delta table at most once.

    Delta records (txnAppId, txnVersion) in the table log and skips a write
    whose version it has already committed, so a micro-batch replayed after a
    failure does not duplicate rows. The app id is tied to the checkpoint
    location: a new checkpoint restarts batch ids at 0 and must not be skipped.
    """
    (
        frame.write.format("delta")
        .mode("append")
        .option("txnAppId", app_id)
        .option("txnVersion", batch_id)
        .save(path)
    )


def write_batch(batch: DataFrame, batch_id: int, paths: dict, app_id: str) -> None:
    batch = batch.dropDuplicates(["dedup_key"])
    valid = batch.withColumn("measurement_valid", col("measurement_invalid_reason").isNull())
    for topic in ("soil-readings", "weather-readings", "farm-activities"):
        topic_batch = valid.where(col("topic") == topic).drop("structural_error")
        if not topic_batch.isEmpty():
            append_idempotent(topic_batch, join_path(paths["silver"], topic_path_name(topic)), app_id, batch_id)


def write_quarantine(batch: DataFrame, batch_id: int, paths: dict, app_id: str) -> None:
    quarantine = batch.withColumn("quarantine_reason", col("structural_error"))
    if not quarantine.isEmpty():
        append_idempotent(quarantine, paths["quarantine"], app_id, batch_id)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--storage-root", default=DEFAULT_STORAGE_ROOT, help=STORAGE_ROOT_HELP)
    parser.add_argument("--checkpoint", default=None)
    parser.add_argument("--trigger", default="10 seconds")
    parser.add_argument("--shuffle-partitions", type=int, default=8)
    parser.add_argument(
        "--wait-for-bronze",
        type=int,
        default=0,
        metavar="SECONDS",
        help="If Bronze does not exist yet, check again every SECONDS instead of failing (used when S1 and S2 start together)",
    )
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Process the Bronze rows available at start, then stop (tests and experiments)",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    paths = default_paths(args.storage_root)
    checkpoint = args.checkpoint or join_path(paths["checkpoints"], "s2")
    quarantine_checkpoint = checkpoint + "-quarantine"
    if args.shuffle_partitions <= 0:
        raise ValueError("--shuffle-partitions must be greater than 0")
    spark = create_spark("agristream-s2-bronze-to-silver")
    spark.conf.set("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
    while not is_delta_table(spark, paths["bronze"]):
        if args.wait_for_bronze <= 0:
            raise FileNotFoundError("Bronze Delta table does not exist; start S1 and wait for its first micro-batch")
        print(f"S2: Bronze not found at {paths['bronze']}; checking again in {args.wait_for_bronze}s", flush=True)
        time.sleep(args.wait_for_bronze)
    bronze = spark.readStream.format("delta").load(paths["bronze"])
    prepared = prepare_silver(bronze)
    # Invalid timestamps must be quarantined before event-time watermarking.
    quarantine = prepared.where(col("structural_error").isNotNull())
    valid = prepared.where(col("structural_error").isNull()).withWatermark("event_time", "2 hours").dropDuplicates(["dedup_key"])
    valid_app_id = f"agristream-s2-silver:{checkpoint}"
    quarantine_app_id = f"agristream-s2-quarantine:{quarantine_checkpoint}"
    quarantine_writer = quarantine.writeStream.foreachBatch(
        lambda batch, batch_id: write_quarantine(batch, batch_id, paths, quarantine_app_id)
    ).option("checkpointLocation", quarantine_checkpoint)
    valid_writer = valid.writeStream.foreachBatch(
        lambda batch, batch_id: write_batch(batch, batch_id, paths, valid_app_id)
    ).option("checkpointLocation", checkpoint)
    if args.available_now:
        quarantine_query = quarantine_writer.trigger(availableNow=True).start()
        valid_query = valid_writer.trigger(availableNow=True).start()
        # Each query stops by itself once it has drained Bronze; wait for both.
        valid_query.awaitTermination()
        quarantine_query.awaitTermination()
        return
    quarantine_query = quarantine_writer.trigger(processingTime=args.trigger).start()
    valid_query = valid_writer.trigger(processingTime=args.trigger).start()
    try:
        spark.streams.awaitAnyTermination()
    finally:
        valid_query.stop()
        quarantine_query.stop()


if __name__ == "__main__":
    main()
