"""Check a fresh local run against the seed-42 acceptance fixture."""

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession

from common import default_paths, topic_path_name


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage-root", default="data/lakehouse-local")
    args = parser.parse_args()
    expected = json.loads(Path("tests/expected/generated-seed-42.json").read_text(encoding="utf-8"))
    paths = default_paths(args.storage_root)
    spark = SparkSession.builder.appName("agristream-baseline-check").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        bronze = spark.read.parquet(str(paths["bronze"]))
        assert bronze.count() == expected["counts"]["total"], "Bronze count"
        for topic in ("soil-readings", "weather-readings", "farm-activities"):
            path = paths["silver"] / topic_path_name(topic)
            data = spark.read.option("recursiveFileLookup", "true").parquet(str(path))
            assert data.count() == expected["counts"][topic], topic
            assert data.select("event_id").distinct().count() == expected["counts"][topic], topic
        gold = spark.read.parquet(str(paths["gold"])).collect()
        assert len(gold) == expected["expected_gold"]["hourly_blocks"]
        for row in gold:
            assert row.tenant_id == expected["tenant_by_farm"][row.farm_id]
            assert row.valid_count == expected["expected_gold"]["soil_valid_count_per_block"]
            assert row.weather_valid_count == expected["expected_gold"]["weather_samples_per_farm"]
            assert row.rain_sum_mm is not None
        print("Baseline fixture checks passed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
