"""Print record and file counts for a Bronze/Silver/Quarantine/Gold run (local or S3 root)."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from common import DEFAULT_STORAGE_ROOT, STORAGE_ROOT_HELP, create_spark, default_paths, is_delta_table, join_path, topic_path_name


def describe(spark: SparkSession, name: str, path: str) -> None:
    if not is_delta_table(spark, path):
        print(f"{name}=0 (no Delta table)")
        return
    rows = spark.read.format("delta").load(path).count()
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()
    print(f"{name}={rows} files={detail.numFiles} bytes={detail.sizeInBytes}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--storage-root", default=DEFAULT_STORAGE_ROOT, help=STORAGE_ROOT_HELP)
    args = parser.parse_args()
    paths = default_paths(args.storage_root)
    spark = create_spark("agristream-inspect-output", master="local[2]")
    try:
        print(f"root={paths['root']}")
        describe(spark, "bronze", paths["bronze"])
        for topic in ("soil-readings", "weather-readings", "farm-activities"):
            describe(spark, f"silver_{topic_path_name(topic)}", join_path(paths["silver"], topic_path_name(topic)))
        describe(spark, "quarantine", paths["quarantine"])
        describe(spark, "gold", paths["gold"])
        describe(spark, "gold_alerts", paths["gold_alerts"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
