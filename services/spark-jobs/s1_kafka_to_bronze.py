"""S1: ingest Kafka messages into an append-only local Bronze dataset."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, get_json_object, lit

from common import TOPICS, default_paths


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-server", default="kafka:29092")
    parser.add_argument("--storage-root", default="data/lakehouse-local")
    parser.add_argument("--checkpoint", default=None)
    parser.add_argument("--starting-offsets", default="latest", choices=("latest", "earliest"))
    parser.add_argument("--trigger", default="10 seconds")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    paths = default_paths(args.storage_root)
    checkpoint = args.checkpoint or str(paths["checkpoints"] / "s1")
    spark = SparkSession.builder.appName("agristream-s1-kafka-to-bronze").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_server)
        .option("subscribe", ",".join(TOPICS))
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "true")
        .load()
    )
    bronze = source.select(
        col("topic").cast("string"),
        col("partition").cast("int"),
        col("offset").cast("long"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingested_at"),
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_value"),
        get_json_object(col("value").cast("string"), "$.event_id").alias("event_id"),
        get_json_object(col("value").cast("string"), "$.schema_version").alias("schema_version"),
        lit("unknown").alias("producer_timezone"),
    )
    query = (
        bronze.writeStream.format("parquet")
        .outputMode("append")
        .option("path", str(paths["bronze"]))
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=args.trigger)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
