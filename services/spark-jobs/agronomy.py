"""Sesame-specific analytics for Gold (scope P0-13).

Adds crop context to hourly block metrics and derives two agronomic alerts.
All thresholds are simulation assumptions derived from the reference data in
``data/reference/`` and are documented in docs/data-contract.md.  They are not
field-calibrated agronomic values.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    date_format,
    datediff,
    lag,
    lit,
    round as spark_round,
    struct,
    sum as spark_sum,
    to_date,
    to_json,
    when,
)
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from common import BLOCKS, VARIETIES

# Fraction of available water (field capacity - wilting point) that may be
# depleted before the block counts as dry: threshold = WP + 0.5 * (FC - WP).
DROUGHT_DEPLETION_FRACTION = 0.5
# Hourly average moisture at or above FC + margin counts as waterlogged.
# The generator's normal daily curve peaks near FC + 8 percentage points.
WATERLOGGING_MARGIN_PCT = 10.0
DROUGHT_MIN_CONSECUTIVE_HOURS = 2
WATERLOGGING_MIN_CONSECUTIVE_HOURS = 3
DROUGHT_STAGES = ("flowering", "capsule")


def block_context(spark) -> DataFrame:
    """Reference data per block, including derived moisture thresholds."""
    rows = []
    for block in BLOCKS:
        fc = float(block["field_capacity_pct"])
        wp = float(block["wilting_point_pct"])
        rows.append(
            (
                block["block_id"],
                block["variety_code"],
                block["sowing_date"],
                block.get("drainage", "good"),
                fc,
                wp,
                wp + DROUGHT_DEPLETION_FRACTION * (fc - wp),
                fc + WATERLOGGING_MARGIN_PCT,
            )
        )
    schema = StructType(
        [
            StructField("block_id", StringType()),
            StructField("variety_code", StringType()),
            StructField("sowing_date", StringType()),
            StructField("drainage", StringType()),
            StructField("field_capacity_pct", DoubleType()),
            StructField("wilting_point_pct", DoubleType()),
            StructField("drought_threshold_pct", DoubleType()),
            StructField("waterlogging_threshold_pct", DoubleType()),
        ]
    )
    return spark.createDataFrame(rows, schema).withColumn("sowing_date", to_date("sowing_date"))


def stage_table(spark) -> DataFrame:
    rows = [
        (variety["code"], stage["stage"], int(stage["from_das"]), int(stage["to_das"]))
        for variety in VARIETIES
        for stage in variety["stages"]
    ]
    schema = StructType(
        [
            StructField("variety_code", StringType()),
            StructField("stage", StringType()),
            StructField("from_das", IntegerType()),
            StructField("to_das", IntegerType()),
        ]
    )
    return spark.createDataFrame(rows, schema)


def add_crop_context(gold: DataFrame) -> DataFrame:
    """Add variety, days after sowing (DAS), crop stage and thresholds.

    DAS uses the local calendar date of ``window_start`` (session time zone
    Asia/Ho_Chi_Minh).  Before sowing the stage is ``pre_sowing``; after the
    last stage of the variety it is ``post_harvest``.  Blocks missing from the
    reference data keep null crop fields.
    """
    spark = gold.sparkSession
    context = block_context(spark)
    stages = stage_table(spark)
    enriched = gold.join(context, "block_id", "left").withColumn(
        "days_after_sowing", datediff(to_date(col("window_start")), col("sowing_date"))
    )
    matched = enriched.alias("g").join(
        stages.alias("s"),
        (col("g.variety_code") == col("s.variety_code"))
        & col("g.days_after_sowing").between(col("s.from_das"), col("s.to_das")),
        "left",
    )
    return matched.select(
        "g.*",
        when(col("s.stage").isNotNull(), col("s.stage"))
        .when(col("g.days_after_sowing") < 0, lit("pre_sowing"))
        .when(col("g.days_after_sowing").isNotNull(), lit("post_harvest"))
        .alias("crop_stage"),
    )


def _qualifying_run(condition, hours: int):
    """True when ``condition`` held for the current hour and the hours-1 before it.

    Gold has at most one row per block and hour, so summing the condition over
    a range window of ``hours`` hourly slots equals ``hours`` only when every
    slot exists and is true.
    """
    epoch = col("window_start").cast("long")
    frame = Window.partitionBy("block_id").orderBy(epoch).rangeBetween(-(hours - 1) * 3600, 0)
    return spark_sum(when(condition, 1).otherwise(0)).over(frame) == hours


def _onset(qualifies_col: str):
    """Mark only the first hour of each qualifying episode (no repeated alerts)."""
    epoch = col("window_start").cast("long")
    ordered = Window.partitionBy("block_id").orderBy(epoch)
    previous_contiguous = lag(epoch).over(ordered) == epoch - 3600
    previous_qualifies = coalesce(lag(col(qualifies_col)).over(ordered), lit(False))
    return col(qualifies_col) & ~(previous_contiguous & previous_qualifies)


def build_alerts(enriched: DataFrame) -> DataFrame:
    """Derive Gold ``block_alerts`` rows from crop-enriched hourly metrics.

    One row per alert episode onset.  ``alert_id`` is deterministic, so
    rerunning B1 overwrites the same alerts instead of duplicating them.
    """
    moisture = col("soil_moisture_avg")
    dry = moisture.isNotNull() & (moisture < col("drought_threshold_pct")) & col("crop_stage").isin(*DROUGHT_STAGES)
    wet = moisture.isNotNull() & (moisture >= col("waterlogging_threshold_pct"))
    flagged = (
        enriched.withColumn("drought_run", _qualifying_run(dry, DROUGHT_MIN_CONSECUTIVE_HOURS))
        .withColumn("waterlogging_run", _qualifying_run(wet, WATERLOGGING_MIN_CONSECUTIVE_HOURS))
        .withColumn("drought_onset", _onset("drought_run"))
        .withColumn("waterlogging_onset", _onset("waterlogging_run"))
    )

    drought = flagged.where("drought_onset").select(
        "*",
        lit("drought_at_flowering").alias("alert_type"),
        when(moisture < col("wilting_point_pct"), lit("critical")).otherwise(lit("warning")).alias("severity"),
        col("drought_threshold_pct").alias("threshold_pct"),
        lit(DROUGHT_MIN_CONSECUTIVE_HOURS).alias("consecutive_hours"),
    )
    waterlogging = flagged.where("waterlogging_onset").select(
        "*",
        lit("waterlogging").alias("alert_type"),
        when(col("drainage") == "poor", lit("critical")).otherwise(lit("warning")).alias("severity"),
        col("waterlogging_threshold_pct").alias("threshold_pct"),
        lit(WATERLOGGING_MIN_CONSECUTIVE_HOURS).alias("consecutive_hours"),
    )
    alerts = drought.unionByName(waterlogging)
    window_label = date_format(col("window_start"), "yyyy-MM-dd'T'HH:mm:ssXXX")
    return alerts.select(
        lit("1.0").alias("schema_version"),
        concat_ws(":", col("block_id"), col("alert_type"), window_label).alias("alert_id"),
        "tenant_id",
        "farm_id",
        "block_id",
        "alert_type",
        "severity",
        col("window_end").alias("detected_at"),
        "window_start",
        "window_end",
        when(
            col("alert_type") == "waterlogging",
            concat_ws(
                " ",
                lit("Độ ẩm đất trung bình"),
                spark_round(moisture, 1).cast("string"),
                lit("% ≥ ngưỡng úng"),
                spark_round(col("threshold_pct"), 1).cast("string"),
                lit("% trong"),
                col("consecutive_hours").cast("string"),
                lit("giờ liên tiếp."),
            ),
        )
        .otherwise(
            concat_ws(
                " ",
                lit("Độ ẩm đất trung bình"),
                spark_round(moisture, 1).cast("string"),
                lit("% < ngưỡng khô hạn"),
                spark_round(col("threshold_pct"), 1).cast("string"),
                lit("% ở giai đoạn"),
                col("crop_stage"),
                lit("trong"),
                col("consecutive_hours").cast("string"),
                lit("giờ liên tiếp."),
            )
        )
        .alias("message"),
        to_json(
            struct(
                spark_round(moisture, 2).alias("soil_moisture_avg"),
                spark_round(col("threshold_pct"), 2).alias("threshold_pct"),
                col("consecutive_hours"),
                col("crop_stage"),
                col("days_after_sowing"),
                col("variety_code"),
                col("drainage"),
                col("rain_sum_mm"),
            )
        ).alias("evidence_json"),
    )


GOLD_CONTEXT_COLUMNS = ("variety_code", "days_after_sowing", "crop_stage")


def finalize_gold(enriched: DataFrame, base_columns: list[str]) -> DataFrame:
    """Keep the original Gold columns plus the crop context, without thresholds."""
    return enriched.select(*base_columns, *GOLD_CONTEXT_COLUMNS)
