"""Print local Gold rows for one explicitly selected tenant."""

import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from common import default_paths


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tenant", required=True)
    parser.add_argument("--storage-root", default="data/lakehouse-local")
    parser.add_argument("--limit", type=int, default=20)
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be positive")
    spark = SparkSession.builder.appName("agristream-query-gold").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    try:
        rows = (spark.read.parquet(str(default_paths(args.storage_root)["gold"]))
                .where(col("tenant_id") == args.tenant)
                .orderBy("window_start", "block_id")
                .limit(args.limit).toJSON().collect())
        print(json.dumps([json.loads(row) for row in rows], ensure_ascii=False, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
