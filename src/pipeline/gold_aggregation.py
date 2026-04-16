"""
gold_aggregation.py
-------------------
Medallion Layer 3 — Analytics-ready and ML-ready tables.

Produces two Gold tables:

  daily_trip_metrics
    BI / reporting table. One row per (pickup_zone, dropoff_zone, hour, payment_type)
    per day. Consumed by dashboards and operational reports.

  zone_features
    ML feature table. One row per pickup_location_id per day.
    Contains 7-day and 30-day rolling aggregates designed to feed a feature store
    or a training pipeline directly.

Design rules:
  - Only valid trips (is_valid_trip = True) from Silver are consumed
  - Partition overwrites are idempotent — safe to re-run
  - Z-ordering applied after write for fast downstream queries

Run:
    python -m pipeline.gold_aggregation --date 2024-01-15 --env local
"""

import argparse
import logging
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from utils.spark_utils import get_spark_session, get_pipeline_run_id
from utils.delta_utils import optimize_delta_table
from quality.data_quality import DataQualityChecker, QualityRule, Severity

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s — %(message)s")
logger = logging.getLogger(__name__)


def build_gold(
    spark: SparkSession,
    silver_path: str,
    gold_base_path: str,
    partition_date: str,
    pipeline_run_id: str,
) -> dict[str, int]:
    """
    Build all Gold tables from validated Silver data.

    Args:
        spark:            Active SparkSession.
        silver_path:      Delta path for the Silver table.
        gold_base_path:   Root path; sub-tables are written as sub-folders.
        partition_date:   Date being processed, format YYYY-MM-DD.
        pipeline_run_id:  Unique identifier for lineage tracking.

    Returns:
        dict mapping table name → row count written.
    """
    logger.info("GOLD start | date=%s | run=%s", partition_date, pipeline_run_id)

    # Valid trips for today's partition only
    df_today = (
        spark.read.format("delta")
        .load(silver_path)
        .filter(
            (F.col("is_valid_trip") == True)
            & (F.col("_partition_date") == partition_date)
        )
        .cache()
    )

    today_count = df_today.count()
    logger.info("GOLD — valid Silver rows today: %d", today_count)

    results: dict[str, int] = {}

    # ── Table 1: daily_trip_metrics ───────────────────────────────────────────
    metrics_path = f"{gold_base_path}/daily_trip_metrics"
    df_metrics   = _build_daily_metrics(df_today, partition_date, pipeline_run_id)
    _overwrite_partition(df_metrics, metrics_path, partition_date)
    optimize_delta_table(spark, metrics_path, zorder_cols=["pickup_location_id"])
    results["daily_trip_metrics"] = df_metrics.count()

    # ── Table 2: zone_features (needs 30-day window) ──────────────────────────
    lookback_start = _date_minus(partition_date, 30)
    df_window = (
        spark.read.format("delta")
        .load(silver_path)
        .filter(
            (F.col("is_valid_trip") == True)
            & (F.col("_partition_date").between(lookback_start, partition_date))
        )
    )

    features_path = f"{gold_base_path}/zone_features"
    df_features   = _build_zone_features(df_window, partition_date, pipeline_run_id)
    _overwrite_partition(df_features, features_path, partition_date)
    optimize_delta_table(spark, features_path, zorder_cols=["pickup_location_id"])
    results["zone_features"] = df_features.count()

    df_today.unpersist()

    # Quality gate on Gold output
    dq = DataQualityChecker(spark, layer="gold", run_id=pipeline_run_id)
    dq.add_rule(QualityRule(
        name        = "daily_metrics_has_rows",
        check       = lambda df: df.count() > 0,
        severity    = Severity.CRITICAL,
        description = "daily_trip_metrics must not be empty",
    ))
    dq.run(df_metrics)

    logger.info("GOLD done | %s", results)
    return results


# ── Table builders ─────────────────────────────────────────────────────────────

def _build_daily_metrics(
    df: DataFrame,
    partition_date: str,
    run_id: str,
) -> DataFrame:
    """
    Aggregate to (pickup_zone × dropoff_zone × hour × payment_type) grain.
    Primary consumer: BI dashboards and operational reports.
    """
    return (
        df
        .withColumn("pickup_hour", F.hour("pickup_datetime"))
        .groupBy(
            "pickup_location_id",
            "dropoff_location_id",
            "pickup_hour",
            "payment_type",
        )
        .agg(
            F.count("trip_id")                              .alias("total_trips"),
            F.sum("total_amount")                           .alias("total_revenue"),
            F.avg("fare_amount")                            .alias("avg_fare"),
            F.avg("tip_amount")                             .alias("avg_tip"),
            F.avg("trip_distance_miles")                    .alias("avg_distance_miles"),
            F.avg("trip_duration_minutes")                  .alias("avg_duration_minutes"),
            F.sum("passenger_count")                        .alias("total_passengers"),
            F.percentile_approx("fare_amount", 0.5)         .alias("median_fare"),
            F.percentile_approx("trip_duration_minutes", 0.95).alias("p95_duration_minutes"),
        )
        .withColumn("revenue_per_mile",
            F.when(
                (F.col("avg_distance_miles") > 0) & (F.col("total_trips") > 0),
                F.col("total_revenue") / F.col("total_trips") / F.col("avg_distance_miles"),
            )
        )
        .withColumn("_partition_date",  F.lit(partition_date))
        .withColumn("_pipeline_run_id", F.lit(run_id))
        .withColumn("_created_at",      F.current_timestamp())
    )


def _build_zone_features(
    df: DataFrame,
    partition_date: str,
    run_id: str,
) -> DataFrame:
    """
    Zone-level ML feature table with 7-day and 30-day rolling windows.

    Each row = one pickup_location_id on partition_date.
    Designed to be consumed directly by a feature store or training pipeline.

    Features:
      trips_7d / trips_30d          — volume signal
      revenue_7d / revenue_30d      — demand signal
      avg_fare_7d / avg_fare_30d    — pricing signal
      tip_rate_7d / tip_rate_30d    — tipping behaviour
      weekend_trip_pct              — temporal pattern
      peak_trip_pct                 — commute pattern
    """
    df = (
        df
        .withColumn("is_weekend",   (F.dayofweek("pickup_datetime").isin([1, 7])).cast("int"))
        .withColumn("pickup_hour",  F.hour("pickup_datetime"))
        .withColumn("is_peak",      (
            F.col("pickup_hour").between(7, 9) | F.col("pickup_hour").between(16, 19)
        ).cast("int"))
        .withColumn("has_tip",      (F.col("tip_amount") > 0).cast("int"))
    )

    # Aggregate to (zone, date) level first
    df_zone_day = (
        df.groupBy("pickup_location_id", "_partition_date")
        .agg(
            F.count("trip_id")             .alias("daily_trips"),
            F.sum("total_amount")          .alias("daily_revenue"),
            F.avg("fare_amount")           .alias("daily_avg_fare"),
            F.avg("trip_duration_minutes") .alias("daily_avg_duration"),
            F.avg("tip_amount")            .alias("daily_avg_tip"),
            F.avg("has_tip")               .alias("daily_tip_rate"),
            F.avg("is_weekend")            .alias("daily_weekend_pct"),
            F.avg("is_peak")               .alias("daily_peak_pct"),
        )
    )

    # Rolling windows over the zone dimension
    w7  = Window.partitionBy("pickup_location_id").orderBy("_partition_date").rowsBetween(-6,  0)
    w30 = Window.partitionBy("pickup_location_id").orderBy("_partition_date").rowsBetween(-29, 0)

    return (
        df_zone_day
        .filter(F.col("_partition_date") == partition_date)
        .withColumn("trips_7d",        F.sum("daily_trips")      .over(w7))
        .withColumn("revenue_7d",      F.sum("daily_revenue")    .over(w7))
        .withColumn("avg_fare_7d",     F.avg("daily_avg_fare")   .over(w7))
        .withColumn("tip_rate_7d",     F.avg("daily_tip_rate")   .over(w7))
        .withColumn("trips_30d",       F.sum("daily_trips")      .over(w30))
        .withColumn("revenue_30d",     F.sum("daily_revenue")    .over(w30))
        .withColumn("avg_fare_30d",    F.avg("daily_avg_fare")   .over(w30))
        .withColumn("tip_rate_30d",    F.avg("daily_tip_rate")   .over(w30))
        .withColumn("weekend_trip_pct", F.col("daily_weekend_pct"))
        .withColumn("peak_trip_pct",    F.col("daily_peak_pct"))
        .withColumn("_feature_date",   F.lit(partition_date))
        .withColumn("_pipeline_run_id",F.lit(run_id))
        .withColumn("_created_at",     F.current_timestamp())
        .withColumn("_partition_date", F.lit(partition_date))
    )


# ── Write helper ──────────────────────────────────────────────────────────────

def _overwrite_partition(df: DataFrame, path: str, partition_date: str) -> None:
    """Idempotent write: replace only the target partition."""
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_partition_date = '{partition_date}'")
        .partitionBy("_partition_date")
        .save(path)
    )
    logger.info("GOLD written: %s", path)


def _date_minus(date_str: str, days: int) -> str:
    return (datetime.strptime(date_str, "%Y-%m-%d") - timedelta(days=days)).strftime("%Y-%m-%d")


# ── CLI ───────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NYC Taxi — Gold aggregation")
    parser.add_argument("--date",   required=True)
    parser.add_argument("--silver", default="data/delta/silver")
    parser.add_argument("--gold",   default="data/delta/gold")
    parser.add_argument("--env",    default="local")
    args = parser.parse_args()

    spark  = get_spark_session("nyc_taxi_gold", env=args.env)
    run_id = get_pipeline_run_id(args.date, "gold")

    results = build_gold(spark, args.silver, args.gold, args.date, run_id)
    logger.info("GOLD pipeline finished | %s", results)
    spark.stop()
