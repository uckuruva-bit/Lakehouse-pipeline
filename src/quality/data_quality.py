"""
data_quality.py
---------------
Reusable data quality validation framework for all pipeline layers.

Usage:
    from quality.data_quality import DataQualityChecker, QualityRule, Severity

    dq = DataQualityChecker(spark, layer="silver", run_id="silver_2024-01-01_abc")
    dq.add_rule(QualityRule(
        name="no_nulls_on_trip_id",
        check=lambda df: df.filter(df.trip_id.isNull()).count() == 0,
        severity=Severity.CRITICAL,
        description="trip_id must never be null",
    ))
    dq.run(df_silver)   # raises RuntimeError if any CRITICAL rule fails
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Callable

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, BooleanType, TimestampType,
)

logger = logging.getLogger(__name__)

_DQ_AUDIT_PATH = "data/delta/_control/dq_audit"

_AUDIT_SCHEMA = StructType([
    StructField("layer",       StringType(),    False),
    StructField("run_id",      StringType(),    False),
    StructField("rule_name",   StringType(),    False),
    StructField("passed",      BooleanType(),   False),
    StructField("severity",    StringType(),    False),
    StructField("description", StringType(),    True),
    StructField("error_msg",   StringType(),    True),
    StructField("checked_at",  TimestampType(), False),
])


class Severity(Enum):
    CRITICAL = "CRITICAL"   # Halt the pipeline immediately
    WARNING  = "WARNING"    # Log and continue


@dataclass
class QualityRule:
    """
    A single data quality assertion.

    Args:
        name:        Short machine-readable identifier, e.g. "trip_id_unique".
        check:       Callable(df) → bool. Return True = rule passed.
        severity:    CRITICAL halts the pipeline; WARNING only logs.
        description: Human-readable explanation shown in logs and audit table.
    """
    name:        str
    check:       Callable[[DataFrame], bool]
    severity:    Severity
    description: str


@dataclass
class _RuleResult:
    rule_name:   str
    passed:      bool
    severity:    Severity
    description: str
    error_msg:   str = ""
    checked_at:  datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class DataQualityChecker:
    """
    Run a configurable suite of QualityRules against a DataFrame,
    write results to a Delta audit table, and raise on CRITICAL failures.
    """

    def __init__(self, spark: SparkSession, layer: str, run_id: str) -> None:
        self.spark   = spark
        self.layer   = layer
        self.run_id  = run_id
        self._rules: list[QualityRule] = []

    def add_rule(self, rule: QualityRule) -> "DataQualityChecker":
        """Append a rule. Supports method chaining."""
        self._rules.append(rule)
        return self

    def run(self, df: DataFrame) -> list[_RuleResult]:
        """
        Execute all registered rules against *df*.

        Returns:
            List of _RuleResult (one per rule).

        Raises:
            RuntimeError: if one or more CRITICAL rules fail.
        """
        if not self._rules:
            logger.warning("[DQ] No rules registered for layer=%s", self.layer)
            return []

        results: list[_RuleResult] = []
        critical_failures: list[str] = []

        for rule in self._rules:
            try:
                passed    = bool(rule.check(df))
                error_msg = ""
            except Exception as exc:
                passed    = False
                error_msg = str(exc)

            result = _RuleResult(
                rule_name   = rule.name,
                passed      = passed,
                severity    = rule.severity,
                description = rule.description,
                error_msg   = error_msg,
            )
            results.append(result)

            status = "PASS" if passed else f"FAIL [{rule.severity.value}]"
            logger.info(
                "[DQ] %-8s %-40s %s — %s",
                self.layer, rule.name, status, rule.description,
            )

            if not passed and rule.severity == Severity.CRITICAL:
                critical_failures.append(rule.name)

        self._write_audit(results)

        if critical_failures:
            raise RuntimeError(
                f"[DQ] Pipeline halted — CRITICAL failures in layer={self.layer!r} "
                f"run_id={self.run_id!r}: {critical_failures}"
            )

        return results

    # ── private ───────────────────────────────────────────────────────────────

    def _write_audit(self, results: list[_RuleResult]) -> None:
        """Append DQ results to the shared Delta audit table."""
        try:
            rows = [
                (
                    self.layer,
                    self.run_id,
                    r.rule_name,
                    r.passed,
                    r.severity.value,
                    r.description,
                    r.error_msg,
                    r.checked_at,
                )
                for r in results
            ]
            df_audit = self.spark.createDataFrame(rows, _AUDIT_SCHEMA)
            (
                df_audit.write
                .format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(_DQ_AUDIT_PATH)
            )
        except Exception as exc:
            # Audit write failure must never block the pipeline itself
            logger.warning("[DQ] Failed to write audit results: %s", exc)
