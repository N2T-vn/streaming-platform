"""Check a fresh run against the seed-42 acceptance fixture (local or S3 root)."""

import argparse
import json
from pathlib import Path

from common import DEFAULT_STORAGE_ROOT, STORAGE_ROOT_HELP, create_spark, default_paths, join_path, topic_path_name


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage-root", default=DEFAULT_STORAGE_ROOT, help=STORAGE_ROOT_HELP)
    args = parser.parse_args()
    expected = json.loads(Path("tests/expected/generated-seed-42.json").read_text(encoding="utf-8"))
    paths = default_paths(args.storage_root)
    spark = create_spark("agristream-baseline-check")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        bronze = spark.read.format("delta").load(paths["bronze"])
        assert bronze.count() == expected["counts"]["total"], "Bronze count"
        for topic in ("soil-readings", "weather-readings", "farm-activities"):
            data = spark.read.format("delta").load(join_path(paths["silver"], topic_path_name(topic)))
            assert data.count() == expected["counts"][topic], topic
            assert data.select("event_id").distinct().count() == expected["counts"][topic], topic
        gold = spark.read.format("delta").load(paths["gold"]).collect()
        assert len(gold) == expected["expected_gold"]["hourly_blocks"]
        for row in gold:
            assert row.tenant_id == expected["tenant_by_farm"][row.farm_id]
            assert row.valid_count == expected["expected_gold"]["soil_valid_count_per_block"]
            assert row.weather_valid_count == expected["expected_gold"]["weather_samples_per_farm"]
            assert row.rain_sum_mm is not None
        print(f"Baseline fixture checks passed for {paths['root']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
