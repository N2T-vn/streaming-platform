"""S1: ingest Kafka messages into the append-only Bronze Delta table."""

from __future__ import annotations

import argparse
import os

from pyspark.sql.functions import col, current_timestamp, get_json_object, lit

from common import DEFAULT_STORAGE_ROOT, STORAGE_ROOT_HELP, TOPICS, create_spark, default_paths, join_path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-server", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
                        help="Kafka brokers; for MSK the IAM bootstrap string (port 9098)")
    parser.add_argument("--kafka-auth", choices=("none", "iam"), default=os.getenv("KAFKA_AUTH", "none"),
                        help="none: local Kafka; iam: Amazon MSK IAM auth with the EC2 instance role")
    parser.add_argument("--storage-root", default=DEFAULT_STORAGE_ROOT, help=STORAGE_ROOT_HELP)
    parser.add_argument("--checkpoint", default=None)
    parser.add_argument("--starting-offsets", default="latest", choices=("latest", "earliest"))
    parser.add_argument("--trigger", default="10 seconds")
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Process the Kafka records available at start, then stop (tests and experiments)",
    )
    return parser


def kafka_auth_options(auth: str) -> dict[str, str]:
    """Kafka source options; IAM uses aws-msk-iam-auth from conf/spark-defaults.conf."""
    if auth == "none":
        return {}
    return {
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "AWS_MSK_IAM",
        "kafka.sasl.jaas.config": "software.amazon.msk.auth.iam.IAMLoginModule required;",
        "kafka.sasl.client.callback.handler.class": "software.amazon.msk.auth.iam.IAMClientCallbackHandler",
        # MSK t3 brokers accept only a few new IAM connections per second.
        "kafka.reconnect.backoff.ms": "1000",
    }


def main() -> None:
    args = build_parser().parse_args()
    paths = default_paths(args.storage_root)
    checkpoint = args.checkpoint or join_path(paths["checkpoints"], "s1")
    spark = create_spark("agristream-s1-kafka-to-bronze")

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_server)
        .option("subscribe", ",".join(TOPICS))
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "true")
        .options(**kafka_auth_options(args.kafka_auth))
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
    writer = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
    )
    writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime=args.trigger)
    query = writer.start(paths["bronze"])
    query.awaitTermination()


if __name__ == "__main__":
    main()
