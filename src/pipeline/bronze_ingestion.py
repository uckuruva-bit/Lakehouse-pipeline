"""
bronze_ingestion.py
-------------------
Medallion Layer 1 — Raw ingestion into Delta Lake.

Rules:
  - Schema-on-read: no type casting, data lands exactly as received
  - Append-only:    every run creates a new partition; full audit trail is kept
  - Incremental:    file-based watermarking ensures only new files are processed
  - Metadata:       _ingested_at, _source_file, _pipeline_run_id injected on every row

Run:
    python -m pipeline.bronze_ingestion --date 2024-01-15 --env local
"""

import argparse
import logging
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

from utils.spark_utils import get_spark_session, get_pipeline_run_id
from utils.delta_utils import get_last_watermark, update_watermark
from quality.data_quality import DataQualityChecker, QualityRule, Severity

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s — %(message)s")
logger = logging.getLogger(__name__)

# ── Bronze schema: intentionally loose (all StringType) ───────────────────────
# Silver layer is responsible for strict casting and validation.
_BRONZE_SCHEMA = StructType([
    StructField("VendorID",                 StringType(), True),
    StructField("tpep_pickup_datetime",     StringType(), True),
    StructField("tpep_dropoff_datetime",    StringType(), True),
    StructField("passenger_count",          StringType(), True),
    StructField("trip_distance",            StringType(), True),
    StructField("RatecodeID",               StringType(), True),
    StructField("store_and_fwd_flag",       StringType(), True),
    StructField("PULocationID",             StringType(), True),
    StructField("DOLocationID",             StringType(), True),
    StructField("payment_type",             StringType(), True),
    StructField("fare_amount",              StringType(), True),
    StructField("extra",                    StringType(), True),
    StructField("mta_tax",                  StringType(), True),
    StructField("tip_amount",               StringType(), True),
    StructField("tolls_amount",             StringType(), True),
    StructField("improvement_surcharge",    StringType(), True),
    StructField("total_amount",             StringType(), True),
    StructField("congestion_surcharge",     StringType(), True),
])


def ingest_bronze(
    spark: SparkSession,
    source_path: str,
    bronze_path: str,
    partition_date: str,
    pipeline_run_id: str,
) -> int:
    """
    Incrementally ingest raw CSV files into the Bronze Delta table.

    Args:
        spark:            Active SparkSession.
        source_path:      Root folder containing date-partitioned CSV files.
        bronze_path:      Delta Lake path for the Bronze table.
        partition_date:   Date being processed, format YYYY-MM-DD.
        pipeline_run_id:  Unique identifier for this run (used for lineage).

    Returns:
        Number of rows ingested (0 if no new files were found).
    """
    logger.info("BRONZE start | date=%s | run=%s", partition_date, pipeline_run_id)

    # 1. Find new files since the last watermark
    last_mark = get_last_watermark(spark, bronze_path)
    new_files  = _discover_new_files(source_path, partition_date, last_mark)

    if not new_files:
        logger.info("BRONZE — no new files found, exiting")
        return 0

    logger.info("BRONZE — found %d file(s) to ingest", len(new_files))

    # 2. Read raw CSV with PERMISSIVE mode (bad rows land in _corrupt_record)
    df_raw = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(_BRONZE_SCHEMA)
        .csv(new_files)
    )

    # 3. Inject pipeline metadata
    df_bronze = (
        df_raw
        .withColumn("_partition_date",  F.lit(partition_date))
        .withColumn("_ingested_at",     F.current_timestamp())
        .withColumn("_source_file",     F.input_file_name())
        .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
    )

    # 4. Lightweight quality checks (non-blocking at Bronze)
    dq = DataQualityChecker(spark, layer="bronze", run_id=pipeline_run_id)
    dq.add_rule(QualityRule(
        name        = "has_rows",
        check       = lambda df: df.count() > 0,
        severity    = Severity.CRITICAL,
        description = "Ingested dataset must contain at least one row",
    ))
    dq.add_rule(QualityRule(
        name        = "pickup_datetime_mostly_present",
        check       = lambda df: (
            df.filter(F.col("tpep_pickup_datetime").isNull()).count() / df.count() < 0.05
        ),
        severity    = Severity.WARNING,
        description = "Fewer than 5% of rows should have null pickup_datetime",
    ))
    dq.run(df_bronze)

    # 5. Append to Delta, partition by date
    row_count = df_bronze.count()
    (
        df_bronze.write
        .format("delta")
        .mode("append")
        .partitionBy("_partition_date")
        .option("mergeSchema", "true")   # allow source schema evolution at Bronze
        .save(bronze_path)
    )

    # 6. Advance watermark so next run skips these files
    update_watermark(spark, bronze_path, partition_date)

    logger.info("BRONZE done | rows=%d", row_count)
    return row_count


def _discover_new_files(source_path: str, partition_date: str, last_mark: str) -> list[str]:
    """Return CSV files under source_path/partition_date not yet processed."""
    folder = Path(source_path) / partition_date
    if not folder.exists():
        logger.warning("Source folder not found: %s", folder)
        return []
    return [str(f) for f in sorted(folder.glob("*.csv")) if str(f) > last_mark]


# ── CLI ───────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NYC Taxi — Bronze ingestion")
    parser.add_argument("--date",   required=True,              help="YYYY-MM-DD")
    parser.add_argument("--source", default="data/raw",         help="Source CSV root")
    parser.add_argument("--output", default="data/delta/bronze",help="Bronze Delta path")
    parser.add_argument("--env",    default="local",            help="local | dev | prod")
    args = parser.parse_args()

    spark  = get_spark_session("nyc_taxi_bronze", env=args.env)
    run_id = get_pipeline_run_id(args.date, "bronze")

    count = ingest_bronze(spark, args.source, args.output, args.date, run_id)
    logger.info("BRONZE pipeline finished | total_rows=%d", count)
    spark.stop()
