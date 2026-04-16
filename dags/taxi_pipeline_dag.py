"""
taxi_pipeline_dag.py
--------------------
Airflow DAG: NYC Taxi Medallion Pipeline — Bronze → Silver → Gold.

Schedule: daily at 02:00 UTC, processes previous day's data.
Retry:    2 attempts with 5-minute back-off.
Alerts:   email on failure (configure SMTP in Airflow connections).
"""

from __future__ import annotations

import sys
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# Add src/ to path so pipeline modules resolve correctly
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from utils.spark_utils import get_spark_session, get_pipeline_run_id


# ── Shared config ─────────────────────────────────────────────────────────────

ENV         = os.getenv("PIPELINE_ENV", "dev")
SOURCE_PATH = os.getenv("RAW_DATA_PATH", "data/raw")
BRONZE_PATH = os.getenv("BRONZE_PATH",   "data/delta/bronze")
SILVER_PATH = os.getenv("SILVER_PATH",   "data/delta/silver")
GOLD_PATH   = os.getenv("GOLD_PATH",     "data/delta/gold")

DEFAULT_ARGS = {
    "owner":            "umesh.kuruva",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": True,
    "email":            ["uc.kuruva@gmail.com"],
    "depends_on_past":  False,
}


# ── Task callables ────────────────────────────────────────────────────────────

def run_bronze(**context) -> int:
    from pipeline.bronze_ingestion import ingest_bronze
    partition_date = context["ds"]
    spark  = get_spark_session("nyc_taxi_bronze", env=ENV)
    run_id = get_pipeline_run_id(partition_date, "bronze")
    try:
        return ingest_bronze(spark, SOURCE_PATH, BRONZE_PATH, partition_date, run_id)
    finally:
        spark.stop()


def run_silver(**context) -> int:
    from pipeline.silver_transformation import transform_silver
    partition_date = context["ds"]
    spark  = get_spark_session("nyc_taxi_silver", env=ENV)
    run_id = get_pipeline_run_id(partition_date, "silver")
    try:
        return transform_silver(spark, BRONZE_PATH, SILVER_PATH, partition_date, run_id)
    finally:
        spark.stop()


def run_gold(**context) -> dict:
    from pipeline.gold_aggregation import build_gold
    partition_date = context["ds"]
    spark  = get_spark_session("nyc_taxi_gold", env=ENV)
    run_id = get_pipeline_run_id(partition_date, "gold")
    try:
        return build_gold(spark, SILVER_PATH, GOLD_PATH, partition_date, run_id)
    finally:
        spark.stop()


# ── DAG definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id             = "nyc_taxi_medallion_pipeline",
    default_args       = DEFAULT_ARGS,
    description        = "NYC Taxi: Bronze → Silver → Gold medallion pipeline",
    schedule_interval  = "0 2 * * *",
    start_date         = datetime(2024, 1, 1),
    catchup            = False,
    max_active_runs    = 1,
    tags               = ["data-engineering", "delta-lake", "medallion", "nyc-taxi"],
) as dag:

    start = EmptyOperator(task_id="start")
    end   = EmptyOperator(task_id="end")

    bronze = PythonOperator(
        task_id         = "ingest_bronze",
        python_callable = run_bronze,
    )

    silver = PythonOperator(
        task_id         = "transform_silver",
        python_callable = run_silver,
    )

    gold = PythonOperator(
        task_id         = "build_gold",
        python_callable = run_gold,
    )

    start >> bronze >> silver >> gold >> end
