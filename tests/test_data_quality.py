"""
test_data_quality.py
--------------------
Unit tests for the DataQualityChecker framework.

Run:  pytest tests/test_data_quality.py -v
"""

import pytest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from quality.data_quality import DataQualityChecker, QualityRule, Severity


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .appName("test_dq")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


@pytest.fixture()
def sample_df(spark):
    return spark.createDataFrame(
        [(1, "Alice", 50.0), (2, "Bob", 75.0), (3, None, 30.0)],
        ["id", "name", "amount"],
    )


class TestQualityRulePass:

    def test_passing_critical_rule_does_not_raise(self, spark, sample_df):
        dq = DataQualityChecker(spark, layer="test", run_id="run_001")
        dq.add_rule(QualityRule(
            name        = "has_rows",
            check       = lambda df: df.count() > 0,
            severity    = Severity.CRITICAL,
            description = "DataFrame must not be empty",
        ))
        results = dq.run(sample_df)    # should not raise
        assert results[0].passed is True

    def test_passing_warning_rule_does_not_raise(self, spark, sample_df):
        dq = DataQualityChecker(spark, layer="test", run_id="run_002")
        dq.add_rule(QualityRule(
            name        = "amount_positive",
            check       = lambda df: df.filter(F.col("amount") <= 0).count() == 0,
            severity    = Severity.WARNING,
            description = "All amounts should be positive",
        ))
        results = dq.run(sample_df)
        assert results[0].passed is True


class TestQualityRuleFail:

    def test_failing_critical_rule_raises_runtime_error(self, spark, sample_df):
        dq = DataQualityChecker(spark, layer="test", run_id="run_003")
        dq.add_rule(QualityRule(
            name        = "no_nulls_on_name",
            check       = lambda df: df.filter(F.col("name").isNull()).count() == 0,
            severity    = Severity.CRITICAL,
            description = "name must never be null",
        ))
        with pytest.raises(RuntimeError, match="CRITICAL"):
            dq.run(sample_df)

    def test_failing_warning_rule_does_not_raise(self, spark, sample_df):
        dq = DataQualityChecker(spark, layer="test", run_id="run_004")
        dq.add_rule(QualityRule(
            name        = "no_nulls_on_name",
            check       = lambda df: df.filter(F.col("name").isNull()).count() == 0,
            severity    = Severity.WARNING,
            description = "name ideally should not be null",
        ))
        results = dq.run(sample_df)    # WARNING — should not raise
        assert results[0].passed is False

    def test_multiple_rules_all_failures_reported(self, spark, sample_df):
        dq = DataQualityChecker(spark, layer="test", run_id="run_005")
        dq.add_rule(QualityRule(
            name="rule_a", check=lambda df: False,
            severity=Severity.CRITICAL, description="Always fails A",
        ))
        dq.add_rule(QualityRule(
            name="rule_b", check=lambda df: False,
            severity=Severity.CRITICAL, description="Always fails B",
        ))
        with pytest.raises(RuntimeError) as exc_info:
            dq.run(sample_df)
        assert "rule_a" in str(exc_info.value)
        assert "rule_b" in str(exc_info.value)


class TestMethodChaining:

    def test_add_rule_returns_self_for_chaining(self, spark, sample_df):
        dq = DataQualityChecker(spark, layer="test", run_id="run_006")
        result = (
            dq
            .add_rule(QualityRule("r1", lambda df: True, Severity.WARNING, "ok"))
            .add_rule(QualityRule("r2", lambda df: True, Severity.WARNING, "ok"))
        )
        assert result is dq
        assert len(dq._rules) == 2

    def test_empty_rule_set_returns_empty_list(self, spark, sample_df):
        dq = DataQualityChecker(spark, layer="test", run_id="run_007")
        results = dq.run(sample_df)
        assert results == []
