"""
spark_utils.py
--------------
SparkSession factory with environment-aware configuration.
Import: from utils.spark_utils import get_spark_session, get_pipeline_run_id
"""

import uuid
import logging
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

# Configs per environment
_CONFIGS = {
    "local": {
        "spark.master":                          "local[*]",
        "spark.sql.extensions":                  "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog":       "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.shuffle.partitions":          "4",
        "spark.sql.adaptive.enabled":            "true",
        "spark.databricks.delta.retentionDurationCheck.enabled": "false",
    },
    "dev": {
        "spark.sql.extensions":                  "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog":       "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.adaptive.enabled":            "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.shuffle.partitions":          "200",
    },
    "prod": {
        "spark.sql.extensions":                  "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog":       "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.adaptive.enabled":            "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled":   "true",
        "spark.sql.shuffle.partitions":          "800",
        "spark.sql.files.maxPartitionBytes":     "134217728",   # 128 MB
        "spark.sql.autoBroadcastJoinThreshold":  "10485760",    # 10 MB
    },
}


def get_spark_session(app_name: str, env: str = "local") -> SparkSession:
    """
    Return (or create) a SparkSession configured for the target environment.

    Args:
        app_name: Spark application name shown in the Spark UI.
        env:      "local" | "dev" | "prod"

    Returns:
        SparkSession
    """
    configs = _CONFIGS.get(env, _CONFIGS["local"])
    builder = SparkSession.builder.appName(app_name)
    for key, val in configs.items():
        builder = builder.config(key, val)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession ready | app=%s | env=%s", app_name, env)
    return spark


def get_pipeline_run_id(partition_date: str, layer: str) -> str:
    """Generate a unique run ID for audit/lineage tracking."""
    return f"{layer}_{partition_date}_{uuid.uuid4().hex[:8]}"
