"""Shared schemas, storage paths, Spark setup and local identity rules for Spark jobs.

Storage roots may be a local directory (development, CI) or an S3 URI. Every
table under a root is a Delta Lake table with exactly one writer job.
"""

from __future__ import annotations

from pathlib import Path
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


TOPICS = ("soil-readings", "weather-readings", "farm-activities")
TENANT_BY_FARM = {
    "DT-TMU-01": "TEN-001",
    "DT-CLA-02": "TEN-002",
    "DT-LVO-03": "TEN-003",
}

REFERENCE_DIR = Path(__file__).resolve().parents[2] / "data" / "reference"
with (REFERENCE_DIR / "farms.json").open(encoding="utf-8") as file:
    FARMS = json.load(file)["farms"]
with (REFERENCE_DIR / "blocks.json").open(encoding="utf-8") as file:
    BLOCKS = json.load(file)["blocks"]
with (REFERENCE_DIR / "varieties.json").open(encoding="utf-8") as file:
    VARIETIES = json.load(file)["varieties"]


def topic_path_name(topic: str) -> str:
    return topic.replace("-", "_")


def soil_schema() -> StructType:
    return StructType(
        [
            StructField("schema_version", StringType()),
            StructField("event_id", StringType()),
            StructField("node_id", StringType()),
            StructField("farm_id", StringType()),
            StructField("block_id", StringType()),
            StructField("measured_at", StringType()),
            StructField("soil_moisture_pct", DoubleType()),
            StructField("soil_temp_c", DoubleType()),
            StructField("soil_ec_ds_m", DoubleType()),
            StructField("battery_v", DoubleType()),
            StructField("rssi_dbm", IntegerType()),
        ]
    )


def weather_schema() -> StructType:
    return StructType(
        [
            StructField("schema_version", StringType()),
            StructField("event_id", StringType()),
            StructField("station_id", StringType()),
            StructField("farm_id", StringType()),
            StructField("observed_at", StringType()),
            StructField("air_temp_c", DoubleType()),
            StructField("air_rh_pct", DoubleType()),
            StructField("rain_mm", DoubleType()),
            StructField("wind_speed_ms", DoubleType()),
            StructField("solar_rad_wm2", DoubleType()),
        ]
    )


def activity_schema() -> StructType:
    # details is intentionally kept as raw JSON. Its shape depends on
    # activity_type and is parsed by a future activity-specific job.
    return StructType(
        [
            StructField("schema_version", StringType()),
            StructField("event_id", StringType()),
            StructField("activity_id", StringType()),
            StructField("farm_id", StringType()),
            StructField("block_id", StringType()),
            StructField("activity_type", StringType()),
            StructField("performed_at", StringType()),
            StructField("recorded_at", StringType()),
            StructField("actor_id", StringType()),
        ]
    )


DEFAULT_STORAGE_ROOT = "data/lakehouse-local-delta"
STORAGE_ROOT_HELP = (
    "Local directory, s3a://<bucket>/<prefix>, or 's3' to use "
    "s3a://$LAKEHOUSE_BUCKET/$LAKEHOUSE_PREFIX from the environment"
)


def resolve_storage_root(value: str | Path) -> str:
    """Return a local path or an s3a:// URI without a trailing slash."""
    root = str(value).strip()
    if root == "s3":
        bucket = os.getenv("LAKEHOUSE_BUCKET", "").strip()
        prefix = os.getenv("LAKEHOUSE_PREFIX", "").strip().strip("/")
        if not bucket or "CHANGE-ME" in bucket:
            raise ValueError("--storage-root s3 needs LAKEHOUSE_BUCKET set to the real bucket name")
        if not prefix:
            raise ValueError("--storage-root s3 needs LAKEHOUSE_PREFIX, for example dev-<name>")
        root = f"s3a://{bucket}/{prefix}"
    elif root.startswith("s3://"):
        root = "s3a://" + root[len("s3://"):]
    return root.rstrip("/")


def join_path(root: str, *parts: str) -> str:
    """Join path segments for both local paths and object-store URIs."""
    return "/".join([root.rstrip("/"), *[part.strip("/") for part in parts]])


def default_paths(root: str | Path) -> dict[str, str]:
    base = resolve_storage_root(root)
    return {
        "root": base,
        "bronze": join_path(base, "bronze", "events"),
        "silver": join_path(base, "silver"),
        "quarantine": join_path(base, "quarantine"),
        "gold": join_path(base, "gold", "block_hourly_metrics"),
        "gold_alerts": join_path(base, "gold", "block_alerts"),
        "gold_region": join_path(base, "gold", "region_daily"),
        "checkpoints": join_path(base, "checkpoints"),
    }


def create_spark(app_name: str, master: str | None = None) -> SparkSession:
    """Create a SparkSession with the project time zone and S3A region.

    Delta, Kafka and S3A packages come from conf/spark-defaults.conf
    (SPARK_CONF_DIR). S3 credentials are resolved by the S3A default chain:
    AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY locally, the instance role on EC2.
    """
    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    region = os.getenv("AWS_REGION", "").strip()
    if region:
        spark.sparkContext._jsc.hadoopConfiguration().set("fs.s3a.endpoint.region", region)
    return spark


def path_exists(spark: SparkSession, path: str) -> bool:
    """Check a local or s3a:// path through the Hadoop FileSystem API."""
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = jvm_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return bool(fs.exists(jvm_path))


def is_delta_table(spark: SparkSession, path: str) -> bool:
    return path_exists(spark, join_path(path, "_delta_log"))
