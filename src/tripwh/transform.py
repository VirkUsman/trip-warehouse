"""Spark transforms for raw trips. Pure DataFrame in, DataFrame out, so each step is testable."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

RAW_COLUMNS = [
    "trip_id", "driver_id", "rider_id", "pickup_zone_id", "dropoff_zone_id",
    "pickup_ts", "dropoff_ts", "distance_km", "fare_amount", "tip_amount",
    "payment_type", "status", "updated_at",
]
RAW_SCHEMA = StructType([StructField(c, StringType(), True) for c in RAW_COLUMNS])

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
PAYMENT_TYPES = ["card", "cash", "wallet"]
STATUSES = ["completed", "cancelled"]
MAX_DISTANCE_KM = 200.0

# Order matters: the first failing rule names the row.
REJECT_REASONS = [
    "missing_trip_id", "missing_driver", "bad_timestamp", "non_positive_duration",
    "bad_fare", "bad_distance", "bad_payment_type", "bad_status",
]


def _blank_to_null(col: str) -> F.Column:
    return F.when(F.trim(F.col(col)) == "", F.lit(None)).otherwise(F.trim(F.col(col)))


def parse(df: DataFrame) -> DataFrame:
    """Trim, cast and normalise. Anything that does not parse becomes null, never an error."""
    return (
        df.select(
            _blank_to_null("trip_id").alias("trip_id"),
            _blank_to_null("driver_id").alias("driver_id"),
            _blank_to_null("rider_id").alias("rider_id"),
            _blank_to_null("pickup_zone_id").cast("int").alias("pickup_zone_id"),
            _blank_to_null("dropoff_zone_id").cast("int").alias("dropoff_zone_id"),
            F.to_timestamp(F.col("pickup_ts"), TS_FORMAT).alias("pickup_ts"),
            F.to_timestamp(F.col("dropoff_ts"), TS_FORMAT).alias("dropoff_ts"),
            _blank_to_null("distance_km").cast("double").alias("distance_km"),
            _blank_to_null("fare_amount").cast("decimal(10,2)").alias("fare_amount"),
            F.coalesce(_blank_to_null("tip_amount").cast("decimal(10,2)"),
                       F.lit(0).cast("decimal(10,2)")).alias("tip_amount"),
            F.lower(_blank_to_null("payment_type")).alias("payment_type"),
            F.lower(_blank_to_null("status")).alias("status"),
            F.to_timestamp(F.col("updated_at"), TS_FORMAT).alias("updated_at"),
            *([F.col("source_file")] if "source_file" in df.columns else []),
        )
    )


def with_reject_reason(df: DataFrame) -> DataFrame:
    """Add reject_reason: null for a usable row, otherwise the first rule it breaks."""
    reason = (
        F.when(F.col("trip_id").isNull(), "missing_trip_id")
        .when(F.col("driver_id").isNull(), "missing_driver")
        .when(F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull(), "bad_timestamp")
        .when(F.col("dropoff_ts") <= F.col("pickup_ts"), "non_positive_duration")
        .when(F.col("fare_amount").isNull() | (F.col("fare_amount") < 0), "bad_fare")
        .when(F.col("distance_km").isNull() | (F.col("distance_km") < 0)
              | (F.col("distance_km") > MAX_DISTANCE_KM), "bad_distance")
        .when(~F.coalesce(F.col("payment_type").isin(PAYMENT_TYPES), F.lit(False)),
              "bad_payment_type")
        .when(~F.coalesce(F.col("status").isin(STATUSES), F.lit(False)), "bad_status")
    )
    return df.withColumn("reject_reason", reason)


def dedupe(df: DataFrame) -> DataFrame:
    """One row per trip_id: the latest updated_at wins, source_file breaks a tie."""
    order = [F.col("updated_at").desc_nulls_last()]
    if "source_file" in df.columns:
        order.append(F.col("source_file").desc())
    w = Window.partitionBy("trip_id").orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def add_derived(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("trip_date", F.to_date("pickup_ts"))
        .withColumn("duration_min",
                    F.round((F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60, 2))
    )


def clean(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (good, rejected). good is deduplicated and carries trip_date and duration_min."""
    flagged = with_reject_reason(parse(raw))
    rejected = flagged.filter(F.col("reject_reason").isNotNull())
    good = flagged.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    return add_derived(dedupe(good)).drop("source_file"), rejected
