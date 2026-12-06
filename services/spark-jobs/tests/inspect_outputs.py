"""Print record counts for a local Bronze/Silver/Quarantine/Gold run."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from common import default_paths, topic_path_name


def count_if_exists(spark: SparkSession, path: Path) -> int:
    return spark.read.option("recursiveFileLookup", "true").parquet(str(path)).count() if path.exists() else 0


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--storage-root", default="data/lakehouse-local")
    args = parser.parse_args()
    paths = default_paths(args.storage_root)
    spark = SparkSession.builder.master("local[2]").appName("agristream-inspect-local-output").getOrCreate()
    try:
        print(f"bronze={count_if_exists(spark, paths['bronze'])}")
        for topic in ("soil-readings", "weather-readings", "farm-activities"):
            print(f"silver_{topic_path_name(topic)}={count_if_exists(spark, paths['silver'] / topic_path_name(topic))}")
        print(f"quarantine={count_if_exists(spark, paths['quarantine'])}")
        print(f"gold={count_if_exists(spark, paths['gold'])}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
