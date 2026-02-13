#!/usr/bin/env python3
"""
Unit tests for spark_jobs/processing/anomaly_detection.py
T073 – pytest test cases for each detection rule using sample data
T074 – Boundary tests for high amount detection
T075 – High frequency detection tests
T076 – Balance inconsistency detection tests
"""

import pytest
from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, DecimalType,
    TimestampType, DateType, BooleanType, IntegerType,
)

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from spark_jobs.processing.anomaly_detection import (
    detect_high_amount_anomalies,
    detect_high_frequency_anomalies,
    detect_balance_inconsistencies,
    detect_zero_negative_amounts,
    refine_severity,
    add_investigation_fields,
    print_anomaly_report,
    DEFAULT_HIGH_AMOUNT_THRESHOLD,
    DEFAULT_CRITICAL_AMOUNT_THRESHOLD,
    DEFAULT_HIGH_FREQ_1H,
    DEFAULT_HIGH_FREQ_24H,
)


# ──────────────────────────────────────────────────────────────────────────────
# Fixtures
# ──────────────────────────────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def spark():
    """Create a local SparkSession for the entire test session."""
    session = (
        SparkSession.builder
        .appName("test-anomaly-detection")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# Silver-layer schema (minimal set required by detection functions)
SILVER_SCHEMA = StructType([
    StructField("transaction_id",        StringType(),    False),
    StructField("user_id",               StringType(),    False),
    StructField("amount",                DoubleType(),    True),
    StructField("amount_usd",            DoubleType(),    True),
    StructField("currency",              StringType(),    True),
    StructField("transaction_date",      DateType(),      True),
    StructField("transaction_timestamp", TimestampType(), True),
    StructField("transaction_hour",      IntegerType(),   True),
    StructField("transaction_day_of_week", StringType(), True),
    StructField("is_business_day",       BooleanType(),  True),
    StructField("merchant_name",         StringType(),   True),
    StructField("merchant_category",     StringType(),   True),
    StructField("transaction_type",      StringType(),   True),
    StructField("transaction_status",    StringType(),   True),
    StructField("country_code",          StringType(),   True),
    StructField("balance_before",        DoubleType(),   True),
    StructField("balance_after",         DoubleType(),   True),
    StructField("balance_change",        DoubleType(),   True),
    StructField("is_balance_consistent", BooleanType(), True),
    StructField("data_quality_score",    DoubleType(),   True),
])

TS_BASE = datetime(2026, 2, 10, 12, 0, 0, tzinfo=timezone.utc)


def make_txn(
    tx_id: str,
    user_id: str = "user001",
    amount: float = 100.0,
    amount_usd: float = 100.0,
    currency: str = "USD",
    tx_type: str = "purchase",
    tx_status: str = "completed",
    balance_before: float = 1000.0,
    balance_after: float = 900.0,
    balance_change: float = -100.0,
    is_balance_consistent: bool = True,
    timestamp: datetime = TS_BASE,
) -> dict:
    """Helper to build a minimal silver-layer transaction row."""
    return {
        "transaction_id": tx_id,
        "user_id": user_id,
        "amount": amount,
        "amount_usd": amount_usd,
        "currency": currency,
        "transaction_date": timestamp.date(),
        "transaction_timestamp": timestamp.replace(tzinfo=None),   # Spark needs naive TS
        "transaction_hour": timestamp.hour,
        "transaction_day_of_week": "Monday",
        "is_business_day": True,
        "merchant_name": "Test Merchant",
        "merchant_category": "Retail",
        "transaction_type": tx_type,
        "transaction_status": tx_status,
        "country_code": "US",
        "balance_before": balance_before,
        "balance_after": balance_after,
        "balance_change": balance_change,
        "is_balance_consistent": is_balance_consistent,
        "data_quality_score": 1.0,
    }


# ──────────────────────────────────────────────────────────────────────────────
# T073 / T074 – High Amount Detection
# ──────────────────────────────────────────────────────────────────────────────

class TestHighAmountDetection:
    """Tests for detect_high_amount_anomalies() (T063, T074)."""

    def _run(self, spark, rows, high=DEFAULT_HIGH_AMOUNT_THRESHOLD, critical=DEFAULT_CRITICAL_AMOUNT_THRESHOLD):
        df = spark.createDataFrame(rows, schema=SILVER_SCHEMA)
        return detect_high_amount_anomalies(df, high_threshold=high, critical_threshold=critical)

    # ── T074: Boundary tests ────────────────────────────────────────────────

    def test_amount_below_threshold_not_flagged(self, spark):
        """Transactions at $9 999 must NOT be flagged."""
        rows = [make_txn("t1", amount=9999.0, amount_usd=9999.0)]
        result = self._run(spark, rows)
        assert result.count() == 0, "Amount below threshold should not be flagged"

    def test_amount_exactly_at_threshold_not_flagged(self, spark):
        """Transactions at exactly $10 000 must NOT be flagged (exclusive >)."""
        rows = [make_txn("t2", amount=10000.0, amount_usd=10000.0)]
        result = self._run(spark, rows)
        assert result.count() == 0, "Amount exactly at threshold should not be flagged"

    def test_amount_above_threshold_flagged(self, spark):
        """Transactions at $10 001 MUST be flagged."""
        rows = [make_txn("t3", amount=10001.0, amount_usd=10001.0)]
        result = self._run(spark, rows)
        assert result.count() == 1
        row = result.collect()[0]
        assert row.anomaly_type == "high_amount"
        assert row.anomaly_rule == "AMOUNT_EXCEEDS_THRESHOLD"

    def test_amount_at_critical_boundary_is_high(self, spark):
        """Transactions at $50 000 (exactly at critical threshold) should be 'high'."""
        rows = [make_txn("t4", amount=50000.0, amount_usd=50000.0)]
        result = self._run(spark, rows)
        assert result.count() == 1
        row = result.collect()[0]
        assert row.severity == "high", "Exactly at critical threshold should be 'high' (exclusive >)"

    def test_amount_above_critical_flagged_as_critical(self, spark):
        """Transactions at $50 001 MUST have severity='critical'."""
        rows = [make_txn("t5", amount=50001.0, amount_usd=50001.0)]
        result = self._run(spark, rows)
        assert result.count() == 1
        row = result.collect()[0]
        assert row.severity == "critical"

    def test_multiple_transactions_mixed(self, spark):
        """Only transactions above threshold are flagged."""
        rows = [
            make_txn("t6",  amount=500.0,   amount_usd=500.0),    # normal
            make_txn("t7",  amount=9999.0,  amount_usd=9999.0),   # just below
            make_txn("t8",  amount=10001.0, amount_usd=10001.0),  # flagged
            make_txn("t9",  amount=50001.0, amount_usd=50001.0),  # critical
        ]
        result = self._run(spark, rows)
        assert result.count() == 2

    def test_null_amount_usd_not_flagged(self, spark):
        """Null amount_usd must NOT be flagged (cannot compare)."""
        rows = [make_txn("t10", amount=15000.0, amount_usd=None)]
        df = spark.createDataFrame(rows, schema=SILVER_SCHEMA)
        df_null = df.withColumn("amount_usd", F.lit(None).cast(DoubleType()))
        result = detect_high_amount_anomalies(df_null)
        assert result.count() == 0

    def test_output_schema_contains_required_fields(self, spark):
        """Output DataFrame must have all required anomaly schema fields."""
        rows = [make_txn("t11", amount=15000.0, amount_usd=15000.0)]
        result = self._run(spark, rows)
        cols = result.columns
        required = [
            "anomaly_id", "transaction_id", "user_id",
            "anomaly_type", "anomaly_rule", "severity",
            "detection_timestamp", "rule_threshold", "actual_value",
            "rule_parameters",
        ]
        for col in required:
            assert col in cols, f"Missing required column: {col}"

    def test_custom_threshold(self, spark):
        """Should respect a custom threshold passed as argument."""
        rows = [
            make_txn("t12", amount_usd=4000.0),
            make_txn("t13", amount_usd=6000.0),
        ]
        result = self._run(spark, rows, high=5000.0, critical=100000.0)
        assert result.count() == 1
        assert result.collect()[0].transaction_id == "t13"


# ──────────────────────────────────────────────────────────────────────────────
# T073 / T075 – High Frequency Detection
# ──────────────────────────────────────────────────────────────────────────────

class TestHighFrequencyDetection:
    """Tests for detect_high_frequency_anomalies() (T064, T075)."""

    def _run(self, spark, rows, freq_1h=DEFAULT_HIGH_FREQ_1H, freq_24h=DEFAULT_HIGH_FREQ_24H):
        df = spark.createDataFrame(rows, schema=SILVER_SCHEMA)
        return detect_high_frequency_anomalies(df, freq_1h_threshold=freq_1h, freq_24h_threshold=freq_24h)

    def _make_burst(self, user_id: str, n: int, base_ts: datetime, gap_seconds: int = 60) -> list:
        """Generate n transactions for a user at 'gap_seconds' intervals."""
        from datetime import timedelta
        return [
            make_txn(
                f"burst_{user_id}_{i}",
                user_id=user_id,
                timestamp=base_ts + timedelta(seconds=i * gap_seconds),
            )
            for i in range(n)
        ]

    # ── T075: High frequency tests ─────────────────────────────────────────

    def test_normal_user_not_flagged(self, spark):
        """A user with 3 transactions in 1 hour should NOT be flagged."""
        rows = self._make_burst("normal_user", 3, TS_BASE, gap_seconds=600)
        result = self._run(spark, rows)
        assert result.count() == 0

    def test_exactly_at_1h_threshold_not_flagged(self, spark):
        """Exactly DEFAULT_HIGH_FREQ_1H (10) txns must NOT be flagged (exclusive >)."""
        rows = self._make_burst("user_at_threshold", DEFAULT_HIGH_FREQ_1H, TS_BASE, gap_seconds=60)
        result = self._run(spark, rows)
        assert result.count() == 0, "Exactly at threshold should not be flagged"

    def test_11_transactions_in_1h_flagged(self, spark):
        """11 transactions in 1 hour should trigger high_frequency (> 10)."""
        rows = self._make_burst("high_freq_user", 11, TS_BASE, gap_seconds=60)
        result = self._run(spark, rows, freq_1h=10, freq_24h=50)
        flagged_users = [r.user_id for r in result.select("user_id").distinct().collect()]
        assert "high_freq_user" in flagged_users

    def test_high_frequency_anomaly_type_and_rule(self, spark):
        """Flagged rows must have correct anomaly_type and anomaly_rule."""
        rows = self._make_burst("burst_user", 12, TS_BASE, gap_seconds=30)
        result = self._run(spark, rows, freq_1h=10, freq_24h=50)
        assert result.count() > 0
        row = result.first()
        assert row.anomaly_type == "high_frequency"
        assert row.anomaly_rule in ("HIGH_FREQUENCY_1H", "HIGH_FREQUENCY_24H")

    def test_high_frequency_severity_is_high(self, spark):
        """High frequency anomalies must have severity='high'."""
        rows = self._make_burst("burst_user2", 12, TS_BASE, gap_seconds=30)
        result = self._run(spark, rows, freq_1h=10, freq_24h=50)
        severities = {r.severity for r in result.select("severity").collect()}
        assert severities == {"high"}, f"Expected {{'high'}}, got {severities}"

    def test_different_users_isolated(self, spark):
        """High-frequency user should not cause another low-frequency user to be flagged."""
        high_user_rows = self._make_burst("spammer", 15, TS_BASE, gap_seconds=30)
        low_user_rows  = self._make_burst("normal",  3,  TS_BASE, gap_seconds=600)
        all_rows = high_user_rows + low_user_rows
        result = self._run(spark, all_rows, freq_1h=10, freq_24h=50)
        flagged_users = {r.user_id for r in result.select("user_id").distinct().collect()}
        assert "normal" not in flagged_users, "Normal user should not be flagged"
        assert "spammer" in flagged_users, "Spammer user should be flagged"

    def test_output_contains_context_fields(self, spark):
        """Output must include transaction context fields."""
        rows = self._make_burst("ctx_user", 12, TS_BASE, gap_seconds=30)
        result = self._run(spark, rows, freq_1h=10, freq_24h=50)
        assert result.count() > 0
        cols = result.columns
        for col in ["merchant_name", "country_code", "transaction_date"]:
            assert col in cols, f"Missing context field: {col}"


# ──────────────────────────────────────────────────────────────────────────────
# T073 / T076 – Balance Inconsistency Detection
# ──────────────────────────────────────────────────────────────────────────────

class TestBalanceInconsistencyDetection:
    """Tests for detect_balance_inconsistencies() (T065, T076)."""

    def _run(self, spark, rows):
        df = spark.createDataFrame(rows, schema=SILVER_SCHEMA)
        return detect_balance_inconsistencies(df)

    def test_consistent_balance_not_flagged(self, spark):
        """Transactions with is_balance_consistent=True must not be flagged."""
        rows = [make_txn("bi1", is_balance_consistent=True)]
        result = self._run(spark, rows)
        assert result.count() == 0

    def test_inconsistent_balance_flagged(self, spark):
        """Transactions with is_balance_consistent=False MUST be flagged."""
        rows = [make_txn(
            "bi2",
            balance_before=1000.0,
            balance_after=800.0,   # should be 900 for a 100 purchase
            balance_change=-200.0,
            is_balance_consistent=False,
        )]
        result = self._run(spark, rows)
        assert result.count() == 1
        row = result.collect()[0]
        assert row.anomaly_type == "balance_inconsistency"
        assert row.anomaly_rule == "BALANCE_MISMATCH"

    def test_null_balance_consistency_not_flagged(self, spark):
        """Records with null is_balance_consistent should NOT be flagged."""
        rows = [make_txn("bi3")]
        df = spark.createDataFrame(rows, schema=SILVER_SCHEMA)
        df_null = df.withColumn("is_balance_consistent", F.lit(None).cast(BooleanType()))
        result = detect_balance_inconsistencies(df_null)
        assert result.count() == 0

    def test_severity_is_high(self, spark):
        """Balance inconsistency must have severity='high'."""
        rows = [make_txn("bi4", is_balance_consistent=False)]
        result = self._run(spark, rows)
        row = result.first()
        assert row.severity == "high"

    def test_mixed_transactions(self, spark):
        """Only inconsistent transactions are flagged when mixed with consistent ones."""
        rows = [
            make_txn("bi5", is_balance_consistent=True),
            make_txn("bi6", is_balance_consistent=False),
            make_txn("bi7", is_balance_consistent=True),
            make_txn("bi8", is_balance_consistent=False),
        ]
        result = self._run(spark, rows)
        assert result.count() == 2
        flagged_ids = {r.transaction_id for r in result.select("transaction_id").collect()}
        assert flagged_ids == {"bi6", "bi8"}

    def test_output_schema(self, spark):
        """Output must contain all required anomaly fields."""
        rows = [make_txn("bi9", is_balance_consistent=False)]
        result = self._run(spark, rows)
        required = [
            "anomaly_id", "transaction_id", "user_id",
            "anomaly_type", "anomaly_rule", "severity",
            "detection_timestamp", "rule_threshold", "actual_value",
            "rule_parameters",
        ]
        for col in required:
            assert col in result.columns, f"Missing column: {col}"


# ──────────────────────────────────────────────────────────────────────────────
# T073 – Zero / Negative Amount Detection
# ──────────────────────────────────────────────────────────────────────────────

class TestZeroNegativeAmountDetection:
    """Tests for detect_zero_negative_amounts() (T066)."""

    def _run(self, spark, rows):
        df = spark.createDataFrame(rows, schema=SILVER_SCHEMA)
        return detect_zero_negative_amounts(df)

    def test_positive_purchase_not_flagged(self, spark):
        """Normal purchase with positive amount must not be flagged."""
        rows = [make_txn("zn1", amount=50.0, tx_type="purchase")]
        result = self._run(spark, rows)
        assert result.count() == 0

    def test_zero_purchase_flagged(self, spark):
        """Purchase with amount=0 must be flagged."""
        rows = [make_txn("zn2", amount=0.0, tx_type="purchase")]
        result = self._run(spark, rows)
        assert result.count() == 1
        row = result.first()
        assert row.anomaly_type == "zero_negative_amount"
        assert row.anomaly_rule == "ZERO_OR_NEGATIVE_PURCHASE"

    def test_negative_withdrawal_flagged(self, spark):
        """Withdrawal with negative amount must be flagged."""
        rows = [make_txn("zn3", amount=-50.0, tx_type="withdrawal")]
        result = self._run(spark, rows)
        assert result.count() == 1

    def test_negative_deposit_not_flagged(self, spark):
        """Deposit with negative amount is NOT flagged (rule only covers purchase/withdrawal)."""
        rows = [make_txn("zn4", amount=-50.0, tx_type="deposit")]
        result = self._run(spark, rows)
        assert result.count() == 0

    def test_severity_is_medium(self, spark):
        """Zero/negative amount anomalies must have severity='medium'."""
        rows = [make_txn("zn5", amount=0.0, tx_type="purchase")]
        result = self._run(spark, rows)
        assert result.first().severity == "medium"

    def test_zero_transfer_not_flagged(self, spark):
        """Transfer with zero amount must NOT be flagged (only purchase/withdrawal)."""
        rows = [make_txn("zn6", amount=0.0, tx_type="transfer")]
        result = self._run(spark, rows)
        assert result.count() == 0


# ──────────────────────────────────────────────────────────────────────────────
# T073 – Severity Refinement
# ──────────────────────────────────────────────────────────────────────────────

class TestRefineSeverity:
    """Tests for refine_severity() post-processing."""

    ANOMALY_SCHEMA = StructType([
        StructField("anomaly_type",  StringType(), True),
        StructField("actual_value",  DoubleType(), True),
        StructField("severity",      StringType(), True),
    ])

    def test_high_amount_above_critical_becomes_critical(self, spark):
        data = [("high_amount", 60000.0, "high")]
        df = spark.createDataFrame(data, schema=self.ANOMALY_SCHEMA)
        result = refine_severity(df)
        assert result.first().severity == "critical"

    def test_high_amount_below_critical_stays_high(self, spark):
        data = [("high_amount", 20000.0, "critical")]
        df = spark.createDataFrame(data, schema=self.ANOMALY_SCHEMA)
        result = refine_severity(df)
        assert result.first().severity == "high"

    def test_balance_inconsistency_is_high(self, spark):
        data = [("balance_inconsistency", 100.0, "low")]
        df = spark.createDataFrame(data, schema=self.ANOMALY_SCHEMA)
        result = refine_severity(df)
        assert result.first().severity == "high"

    def test_high_frequency_is_high(self, spark):
        data = [("high_frequency", 15.0, "low")]
        df = spark.createDataFrame(data, schema=self.ANOMALY_SCHEMA)
        result = refine_severity(df)
        assert result.first().severity == "high"

    def test_zero_negative_is_medium(self, spark):
        data = [("zero_negative_amount", 0.0, "high")]
        df = spark.createDataFrame(data, schema=self.ANOMALY_SCHEMA)
        result = refine_severity(df)
        assert result.first().severity == "medium"


# ──────────────────────────────────────────────────────────────────────────────
# T073 – Investigation Fields
# ──────────────────────────────────────────────────────────────────────────────

class TestInvestigationFields:
    """Tests for add_investigation_fields()."""

    def test_default_investigation_status(self, spark):
        rows = [make_txn("inv1")]
        df = spark.createDataFrame(rows, schema=SILVER_SCHEMA)
        result = add_investigation_fields(df)
        row = result.first()
        assert row.investigation_status == "new"

    def test_investigation_notes_is_null(self, spark):
        rows = [make_txn("inv2")]
        df = spark.createDataFrame(rows, schema=SILVER_SCHEMA)
        result = add_investigation_fields(df)
        row = result.first()
        assert row.investigation_notes is None

    def test_resolved_fields_are_null(self, spark):
        rows = [make_txn("inv3")]
        df = spark.createDataFrame(rows, schema=SILVER_SCHEMA)
        result = add_investigation_fields(df)
        row = result.first()
        assert row.resolved_by is None
        assert row.resolved_timestamp is None


# ──────────────────────────────────────────────────────────────────────────────
# T073 / T081 – Anomaly Report
# ──────────────────────────────────────────────────────────────────────────────

class TestAnomalyReport:
    """Tests for print_anomaly_report() (T081 validation report stub)."""

    def test_report_runs_without_error(self, capsys):
        """print_anomaly_report should not raise and should produce output."""
        print_anomaly_report(
            input_count=1000,
            anomaly_counts={
                "high_amount": 25,
                "high_frequency": 10,
                "balance_inconsistency": 5,
                "zero_negative_amount": 3,
            },
            duration_secs=12.5,
        )
        captured = capsys.readouterr()
        assert "1,000" in captured.out
        assert "43" in captured.out         # total anomalies
        assert "4.30%" in captured.out      # anomaly rate

    def test_report_zero_transactions(self, capsys):
        """Edge case: 0 input transactions (avoid divide by zero)."""
        print_anomaly_report(
            input_count=0,
            anomaly_counts={},
            duration_secs=0.1,
        )
        captured = capsys.readouterr()
        assert "0.00%" in captured.out
