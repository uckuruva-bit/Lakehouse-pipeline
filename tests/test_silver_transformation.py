"""
test_silver_transformation.py
------------------------------
Unit tests for the Silver transformation layer.
Uses a local SparkSession with an in-memory dataset — no Delta Lake required.

Run:  pytest tests/test_silver_transformation.py -v
"""

import pytest
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

from pipeline.silver_transformation import (
    _cast_types,
    _derive_columns,
    _flag_validity,
    _deduplicate,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .appName("test_silver")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


@pytest.fixture()
def raw_schema():
    """Mimics the Bronze schema (all strings)."""
    return StructType([
        StructField("VendorID",              StringType(), True),
        StructField("tpep_pickup_datetime",  StringType(), True),
        StructField("tpep_dropoff_datetime", StringType(), True),
        StructField("passenger_count",       StringType(), True),
        StructField("trip_distance",         StringType(), True),
        StructField("RatecodeID",            StringType(), True),
        StructField("store_and_fwd_flag",    StringType(), True),
        StructField("PULocationID",          StringType(), True),
        StructField("DOLocationID",          StringType(), True),
        StructField("payment_type",          StringType(), True),
        StructField("fare_amount",           StringType(), True),
        StructField("extra",                 StringType(), True),
        StructField("mta_tax",              StringType(), True),
        StructField("tip_amount",            StringType(), True),
        StructField("tolls_amount",          StringType(), True),
        StructField("total_amount",          StringType(), True),
        StructField("congestion_surcharge",  StringType(), True),
        StructField("improvement_surcharge", StringType(), True),
        StructField("_ingested_at",          StringType(), True),
        StructField("_source_file",          StringType(), True),
        StructField("_corrupt_record",       StringType(), True),
    ])


def _make_row(spark, schema, overrides: dict = None):
    """Build a single-row DataFrame with sensible defaults."""
    defaults = {
        "VendorID":              "1",
        "tpep_pickup_datetime":  "2024-01-15 08:30:00",
        "tpep_dropoff_datetime": "2024-01-15 08:55:00",
        "passenger_count":       "2",
        "trip_distance":         "3.5",
        "RatecodeID":            "1",
        "store_and_fwd_flag":    "N",
        "PULocationID":          "161",
        "DOLocationID":          "236",
        "payment_type":          "1",
        "fare_amount":           "15.50",
        "extra":                 "0.5",
        "mta_tax":              "0.5",
        "tip_amount":            "3.00",
        "tolls_amount":          "0.0",
        "total_amount":          "19.50",
        "congestion_surcharge":  "2.5",
        "improvement_surcharge": "0.3",
        "_ingested_at":          "2024-01-15 09:00:00",
        "_source_file":          "s3://bucket/file.csv",
        "_corrupt_record":       None,
    }
    if overrides:
        defaults.update(overrides)
    return spark.createDataFrame([tuple(defaults.values())], schema)


# ── Tests: _cast_types ────────────────────────────────────────────────────────

class TestCastTypes:

    def test_fare_amount_cast_to_double(self, spark, raw_schema):
        df = _make_row(spark, raw_schema, {"fare_amount": "12.75"})
        result = _cast_types(df)
        assert result.schema["fare_amount"].dataType.simpleString() == "double"
        assert result.first()["fare_amount"] == pytest.approx(12.75)

    def test_passenger_count_cast_to_int(self, spark, raw_schema):
        df = _make_row(spark, raw_schema, {"passenger_count": "3"})
        result = _cast_types(df)
        assert result.first()["passenger_count"] == 3

    def test_store_and_fwd_flag_y_becomes_true(self, spark, raw_schema):
        df = _make_row(spark, raw_schema, {"store_and_fwd_flag": "Y"})
        result = _cast_types(df)
        assert result.first()["store_and_fwd_flag"] is True

    def test_store_and_fwd_flag_n_becomes_false(self, spark, raw_schema):
        df = _make_row(spark, raw_schema, {"store_and_fwd_flag": "N"})
        result = _cast_types(df)
        assert result.first()["store_and_fwd_flag"] is False

    def test_invalid_fare_casts_to_null(self, spark, raw_schema):
        df = _make_row(spark, raw_schema, {"fare_amount": "not_a_number"})
        result = _cast_types(df)
        assert result.first()["fare_amount"] is None


# ── Tests: _derive_columns ────────────────────────────────────────────────────

class TestDeriveColumns:

    def test_trip_duration_calculated_correctly(self, spark, raw_schema):
        df = _make_row(spark, raw_schema, {
            "tpep_pickup_datetime":  "2024-01-15 08:00:00",
            "tpep_dropoff_datetime": "2024-01-15 08:30:00",
        })
        result = _cast_types(df).transform(_derive_columns)
        assert result.first()["trip_duration_minutes"] == pytest.approx(30.0)

    def test_trip_id_is_not_null(self, spark, raw_schema):
        df = _make_row(spark, raw_schema)
        result = _cast_types(df).transform(_derive_columns)
        assert result.first()["trip_id"] is not None

    def test_same_trip_produces_same_trip_id(self, spark, raw_schema):
        """trip_id must be deterministic for the same input."""
        df1 = _make_row(spark, raw_schema)
        df2 = _make_row(spark, raw_schema)
        id1 = _cast_types(df1).transform(_derive_columns).first()["trip_id"]
        id2 = _cast_types(df2).transform(_derive_columns).first()["trip_id"]
        assert id1 == id2


# ── Tests: _flag_validity ─────────────────────────────────────────────────────

class TestFlagValidity:

    def _valid_df(self, spark, raw_schema, overrides=None):
        df = _make_row(spark, raw_schema, overrides)
        return _cast_types(df).transform(_derive_columns).transform(_flag_validity)

    def test_normal_trip_is_valid(self, spark, raw_schema):
        result = self._valid_df(spark, raw_schema)
        assert result.first()["is_valid_trip"] is True

    def test_negative_fare_is_invalid(self, spark, raw_schema):
        result = self._valid_df(spark, raw_schema, {"fare_amount": "-5.0"})
        assert result.first()["is_valid_trip"] is False

    def test_extreme_distance_is_invalid(self, spark, raw_schema):
        result = self._valid_df(spark, raw_schema, {"trip_distance": "999.0"})
        assert result.first()["is_valid_trip"] is False

    def test_dropoff_before_pickup_is_invalid(self, spark, raw_schema):
        result = self._valid_df(spark, raw_schema, {
            "tpep_pickup_datetime":  "2024-01-15 09:00:00",
            "tpep_dropoff_datetime": "2024-01-15 08:00:00",  # dropoff before pickup
        })
        assert result.first()["is_valid_trip"] is False


# ── Tests: _deduplicate ───────────────────────────────────────────────────────

class TestDeduplicate:

    def test_duplicate_trips_reduced_to_one(self, spark, raw_schema):
        row = _make_row(spark, raw_schema)
        df_doubles = row.union(row)
        assert df_doubles.count() == 2

        result = _cast_types(df_doubles).transform(_derive_columns).transform(_deduplicate)
        assert result.count() == 1

    def test_distinct_trips_both_retained(self, spark, raw_schema):
        row_a = _make_row(spark, raw_schema, {"fare_amount": "10.0", "total_amount": "12.0"})
        row_b = _make_row(spark, raw_schema, {"fare_amount": "20.0", "total_amount": "24.0"})
        df = row_a.union(row_b)

        result = _cast_types(df).transform(_derive_columns).transform(_deduplicate)
        assert result.count() == 2
