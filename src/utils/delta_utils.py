"""
delta_utils.py
--------------
Delta Lake helper functions: existence checks, OPTIMIZE, VACUUM, watermark control.
Import: from utils.delta_utils import table_exists, optimize_delta_table
"""

import logging
from pathlib import Path

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

_WATERMARK_TABLE = "data/delta/_control/watermarks"


def table_exists(path: str) -> bool:
    """Return True if a Delta table already exists at *path*."""
    delta_log = Path(path) / "_delta_log"
    return delta_log.is_dir()


def optimize_delta_table(
    spark: SparkSession,
    path: str,
    zorder_cols: list[str] | None = None,
) -> None:
    """
    Compact small files (OPTIMIZE) and optionally Z-ORDER by *zorder_cols*.

    Z-ordering co-locates related data in the same files so that
    point-lookups and range filters read far fewer files.
    Runs as a best-effort — a failure here never blocks the pipeline.
    """
    try:
        if zorder_cols:
            cols = ", ".join(zorder_cols)
            spark.sql(f"OPTIMIZE delta.`{path}` ZORDER BY ({cols})")
            logger.info("OPTIMIZE + ZORDER(%s) done: %s", zorder_cols, path)
        else:
            spark.sql(f"OPTIMIZE delta.`{path}`")
            logger.info("OPTIMIZE done: %s", path)
    except Exception as exc:
        logger.warning("OPTIMIZE skipped (non-critical): %s", exc)


def vacuum_delta_table(
    spark: SparkSession,
    path: str,
    retain_hours: int = 168,
) -> None:
    """
    Remove data files older than *retain_hours* (default = 7 days).
    Schedule weekly via Airflow to control storage costs.
    """
    try:
        spark.sql(f"VACUUM delta.`{path}` RETAIN {retain_hours} HOURS")
        logger.info("VACUUM done (retain=%dh): %s", retain_hours, path)
    except Exception as exc:
        logger.warning("VACUUM failed: %s", exc)


def get_last_watermark(spark: SparkSession, table_path: str) -> str:
    """
    Read the last successfully processed partition date for *table_path*.
    Returns '1970-01-01' if no watermark exists yet.
    """
    try:
        df = spark.read.format("delta").load(_WATERMARK_TABLE)
        row = (
            df.filter(df.table_path == table_path)
            .orderBy(df.updated_at.desc())
            .first()
        )
        return row["watermark_value"] if row else "1970-01-01"
    except Exception:
        return "1970-01-01"


def update_watermark(
    spark: SparkSession,
    table_path: str,
    watermark_value: str,
) -> None:
    """Persist the latest successfully processed watermark."""
    from pyspark.sql import functions as F

    df = (
        spark
        .createDataFrame([(table_path, watermark_value)], ["table_path", "watermark_value"])
        .withColumn("updated_at", F.current_timestamp())
    )
    df.write.format("delta").mode("append").option("mergeSchema", "true").save(_WATERMARK_TABLE)
    logger.info("Watermark updated: %s → %s", table_path, watermark_value)
