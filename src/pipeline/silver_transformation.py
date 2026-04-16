"""
silver_transformation.py
------------------------
Medallion Layer 2 — Clean, typed, validated data.

What happens here:
  - All columns cast from StringType (Bronze) to correct target types
  - Surrogate key (trip_id) generated via SHA-256 hash
  - Derived columns: trip_duration_minutes, is_valid_trip
  - Business validity rules applied as a flag (rows are NOT dropped)
  - Deduplication on trip_id — latest record wins
  - Delta MERGE handles late-arriving data without full rewrites
  - Strict schema enforcement: no unexpected columns accepted

Run:
    python -m pipeline.silver_transformation --date 2024-01-15 --env local
"""

import argparse
import logging

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType, TimestampType, BooleanType,
)
from delta.tables import DeltaTable

from utils.spark_utils import get_spark_session, get_pipeline_run_id
from utils.delta_utils import table_exists, optimize_delta_table
from quality.data_quality import DataQualityChecker, QualityRule, Severity

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s — %(message)s")
logger = logging.getLogger(__name__)

# ── Silver schema (strict) ────────────────────────────────────────────────────
SILVER_SCHEMA = StructType([
    StructField("trip_id",               StringType(),    False),
    StructField("vendor_id",             IntegerType(),   True),
    StructField("pickup_datetime",       TimestampType(), False),
    StructField("dropoff_datetime",      TimestampType(), False),
    StructField("passenger_count",       IntegerType(),   True),
    StructField("trip_distance_miles",   DoubleType(),    True),
    StructField("rate_code_id",          IntegerType(),   True),
    StructField("store_and_fwd_flag",    BooleanType(),   True),
    StructField("pickup_location_id",    IntegerType(),   True),
    StructField("dropoff_location_id",   IntegerType(),   True),
    StructField("payment_type",          IntegerType(),   True),
    StructField("fare_amount",           DoubleType(),    True),
    StructField("extra",                 DoubleType(),    True),
    StructField("mta_tax",              DoubleType(),    True),
    StructField("tip_amount",            DoubleType(),    True),
    StructField("tolls_amount",          DoubleType(),    True),
    StructField("total_amount",          DoubleType(),    True),
    StructField("congestion_surcharge",  DoubleType(),    True),
    StructField("trip_duration_minutes", DoubleType(),    True),
    StructField("is_valid_trip",         BooleanType(),   True),
    StructField("_partition_date",       StringType(),    False),
    StructField("_pipeline_run_id",      StringType(),    False),
    StructField("_updated_at",           TimestampType(), False),
])

# Business rule thresholds
_MAX_DISTANCE_MI = 200.0
_MAX_FARE_USD    = 1_000.0
_MAX_DURATION_M  = 480.0   # 8 hours


def transform_silver(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    partition_date: str,
    pipeline_run_id: str,
) -> int:
    """
    Read one Bronze partition, transform, and merge into the Silver Delta table.

    Returns:
        Number of rows written / updated in Silver.
    """
    logger.info("SILVER start | date=%s | run=%s", partition_date, pipeline_run_id)

    df_bronze = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("_partition_date") == partition_date)
    )

    raw_count = df_bronze.count()
    if raw_count == 0:
        logger.warning("SILVER — Bronze partition empty, nothing to do")
        return 0

    logger.info("SILVER — Bronze rows: %d", raw_count)

    # Transform pipeline
    df = (
        df_bronze
        .transform(_cast_types)
        .transform(_derive_columns)
        .transform(_flag_validity)
        .transform(_deduplicate)
        .withColumn("_partition_date",  F.lit(partition_date))
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
        .withColumn("_updated_at",      F.current_timestamp())
        .select([f.name for f in SILVER_SCHEMA])   # enforce exact schema
    )

    # Quality gates
    dq = DataQualityChecker(spark, layer="silver", run_id=pipeline_run_id)
    dq.add_rule(QualityRule(
        name        = "row_retention_95pct",
        check       = lambda df: df.count() >= raw_count * 0.95,
        severity    = Severity.CRITICAL,
        description = "Silver must retain ≥95% of Bronze rows after deduplication",
    ))
    dq.add_rule(QualityRule(
        name        = "trip_id_unique",
        check       = lambda df: df.count() == df.dropDuplicates(["trip_id"]).count(),
        severity    = Severity.CRITICAL,
        description = "trip_id must be unique across the Silver partition",
    ))
    dq.add_rule(QualityRule(
        name        = "pickup_datetime_not_null",
        check       = lambda df: df.filter(F.col("pickup_datetime").isNull()).count() == 0,
        severity    = Severity.CRITICAL,
        description = "pickup_datetime cannot be null in Silver",
    ))
    dq.add_rule(QualityRule(
        name        = "valid_trip_rate_above_90pct",
        check       = lambda df: (
            df.filter(F.col("is_valid_trip")).count() / df.count() > 0.90
        ),
        severity    = Severity.WARNING,
        description = "≥90% of trips should pass business validity rules",
    ))
    dq.run(df)

    row_count = df.count()

    if table_exists(silver_path):
        _merge(spark, df, silver_path)
    else:
        logger.info("SILVER — first write, creating table")
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("_partition_date")
            .save(silver_path)
        )

    optimize_delta_table(spark, silver_path, zorder_cols=["pickup_datetime", "pickup_location_id"])

    logger.info("SILVER done | rows=%d", row_count)
    return row_count


# ── Transformation helpers ────────────────────────────────────────────────────

def _cast_types(df: DataFrame) -> DataFrame:
    """Cast all Bronze string columns to correct Silver types."""
    return (
        df
        .withColumn("vendor_id",            F.col("VendorID").cast(IntegerType()))
        .withColumn("pickup_datetime",       F.to_timestamp("tpep_pickup_datetime"))
        .withColumn("dropoff_datetime",      F.to_timestamp("tpep_dropoff_datetime"))
        .withColumn("passenger_count",       F.col("passenger_count").cast(IntegerType()))
        .withColumn("trip_distance_miles",   F.col("trip_distance").cast(DoubleType()))
        .withColumn("rate_code_id",          F.col("RatecodeID").cast(IntegerType()))
        .withColumn("store_and_fwd_flag",    (F.col("store_and_fwd_flag") == "Y"))
        .withColumn("pickup_location_id",    F.col("PULocationID").cast(IntegerType()))
        .withColumn("dropoff_location_id",   F.col("DOLocationID").cast(IntegerType()))
        .withColumn("payment_type",          F.col("payment_type").cast(IntegerType()))
        .withColumn("fare_amount",           F.col("fare_amount").cast(DoubleType()))
        .withColumn("extra",                 F.col("extra").cast(DoubleType()))
        .withColumn("mta_tax",              F.col("mta_tax").cast(DoubleType()))
        .withColumn("tip_amount",            F.col("tip_amount").cast(DoubleType()))
        .withColumn("tolls_amount",          F.col("tolls_amount").cast(DoubleType()))
        .withColumn("total_amount",          F.col("total_amount").cast(DoubleType()))
        .withColumn("congestion_surcharge",  F.col("congestion_surcharge").cast(DoubleType()))
    )


def _derive_columns(df: DataFrame) -> DataFrame:
    """Add computed columns: trip_id (surrogate key) and trip_duration_minutes."""
    return (
        df
        .withColumn("trip_id",
            F.sha2(
                F.concat_ws("|",
                    F.col("tpep_pickup_datetime"),
                    F.col("tpep_dropoff_datetime"),
                    F.col("VendorID"),
                    F.col("total_amount"),
                ),
                256,
            )
        )
        .withColumn("trip_duration_minutes",
            (
                F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")
            ) / 60.0
        )
    )


def _flag_validity(df: DataFrame) -> DataFrame:
    """
    Tag each row is_valid_trip = True/False based on business rules.
    Invalid rows are retained so analysts can query and profile them.
    Gold layer filters to is_valid_trip = True before aggregation.
    """
    return df.withColumn("is_valid_trip",
        (F.col("fare_amount").between(0.0, _MAX_FARE_USD))
        & (F.col("trip_distance_miles").between(0.0, _MAX_DISTANCE_MI))
        & (F.col("trip_duration_minutes").between(0.0, _MAX_DURATION_M))
        & F.col("pickup_datetime").isNotNull()
        & F.col("dropoff_datetime").isNotNull()
        & (F.col("pickup_datetime") < F.col("dropoff_datetime"))
    )


def _deduplicate(df: DataFrame) -> DataFrame:
    """Keep the most recently ingested record per trip_id."""
    w = Window.partitionBy("trip_id").orderBy(F.col("_ingested_at").desc())
    return (
        df
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_ingested_at", "_source_file", "_corrupt_record")
    )


def _merge(spark: SparkSession, df_new: DataFrame, silver_path: str) -> None:
    """
    Delta MERGE — upsert on trip_id.
    Handles late-arriving data (corrections to fare, tip, etc.) gracefully.
    """
    silver = DeltaTable.forPath(spark, silver_path)
    (
        silver.alias("s")
        .merge(df_new.alias("n"), "s.trip_id = n.trip_id")
        .whenMatchedUpdate(set={
            "fare_amount":           "n.fare_amount",
            "total_amount":          "n.total_amount",
            "tip_amount":            "n.tip_amount",
            "is_valid_trip":         "n.is_valid_trip",
            "_pipeline_run_id":      "n._pipeline_run_id",
            "_updated_at":           "n._updated_at",
        })
        .whenNotMatchedInsertAll()
        .execute()
    )
    logger.info("SILVER MERGE complete")


# ── CLI ───────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NYC Taxi — Silver transformation")
    parser.add_argument("--date",   required=True)
    parser.add_argument("--bronze", default="data/delta/bronze")
    parser.add_argument("--silver", default="data/delta/silver")
    parser.add_argument("--env",    default="local")
    args = parser.parse_args()

    spark  = get_spark_session("nyc_taxi_silver", env=args.env)
    run_id = get_pipeline_run_id(args.date, "silver")

    count = transform_silver(spark, args.bronze, args.silver, args.date, run_id)
    logger.info("SILVER pipeline finished | total_rows=%d", count)
    spark.stop()
