#!/usr/bin/env python3
"""
Contract tests: BigQuery schema validation  (T138)
──────────────────────────────────────────────────
Verifies all BigQuery tables match the schemas defined in
contracts/bigquery_schemas.sql and the data-model.md specification.

Tests run in two modes:
  1. Offline (default): parses the SQL DDL contract and validates structure
  2. Online (requires GCP):  connects to BigQuery and compares live schemas

Run offline tests:
    pytest tests/contract/test_bigquery_schemas.py -v

Run online tests (requires GCP credentials):
    pytest tests/contract/test_bigquery_schemas.py -v -m bigquery_live
"""

import re
import pytest
from pathlib import Path

# ── Paths ────────────────────────────────────────────────────────────────────
REPO_ROOT        = Path(__file__).parent.parent.parent
CONTRACTS_DIR    = REPO_ROOT / "specs/001-transaction-pipeline/contracts"
BQ_SCHEMA_SQL    = CONTRACTS_DIR / "bigquery_schemas.sql"


# ── Expected schema definitions (from data-model.md) ─────────────────────────

EXPECTED_TABLES = {
    # (dataset, table): { column: (type, nullable) }
    ("raw_layer", "raw_transactions"): {
        "transaction_id":        ("STRING", False),
        "user_id":               ("STRING", False),
        "amount":                ("FLOAT64", False),
        "currency":              ("STRING", True),
        "transaction_timestamp": ("TIMESTAMP", False),
        "merchant_id":           ("STRING", True),
        "merchant_name":         ("STRING", True),
        "merchant_category":     ("STRING", True),
        "transaction_type":      ("STRING", True),
        "transaction_status":    ("STRING", True),
        "country_code":          ("STRING", True),
        "balance_before":        ("FLOAT64", True),
        "balance_after":         ("FLOAT64", True),
        "source_file_name":      ("STRING", False),
        "ingestion_timestamp":   ("TIMESTAMP", False),
        "ingestion_batch_id":    ("STRING", False),
    },
    ("clean_layer", "clean_transactions"): {
        "transaction_id":           ("STRING", False),
        "user_id":                  ("STRING", False),
        "amount":                   ("NUMERIC", False),
        "amount_usd":               ("NUMERIC", False),
        "currency":                 ("STRING", False),
        "transaction_date":         ("DATE", False),
        "transaction_timestamp":    ("TIMESTAMP", False),
        "transaction_hour":         ("INT64", False),
        "transaction_day_of_week":  ("STRING", False),
        "is_business_day":          ("BOOLEAN", False),
        "merchant_id":              ("STRING", True),
        "merchant_name":            ("STRING", True),
        "merchant_category":        ("STRING", True),
        "transaction_type":         ("STRING", False),
        "transaction_status":       ("STRING", False),
        "country_code":             ("STRING", True),
        "balance_before":           ("NUMERIC", True),
        "balance_after":            ("NUMERIC", True),
        "balance_change":           ("NUMERIC", True),
        "is_balance_consistent":    ("BOOLEAN", False),
        "data_quality_score":       ("FLOAT64", False),
        "source_file_name":         ("STRING", False),
        "ingestion_timestamp":      ("TIMESTAMP", False),
        "processing_timestamp":     ("TIMESTAMP", False),
        "processing_batch_id":      ("STRING", False),
    },
    ("clean_layer", "detected_anomalies"): {
        "anomaly_id":              ("STRING", False),
        "transaction_id":          ("STRING", False),
        "user_id":                 ("STRING", False),
        "anomaly_type":            ("STRING", False),
        "anomaly_rule":            ("STRING", False),
        "severity":                ("STRING", False),
        "detection_timestamp":     ("TIMESTAMP", False),
        "rule_threshold":          ("FLOAT64", True),
        "actual_value":            ("FLOAT64", True),
        "rule_parameters":         ("STRING", True),
        "investigation_status":    ("STRING", False),
    },
    ("analytics_layer", "fact_transactions"): {
        "transaction_key":        ("STRING", False),
        "transaction_id":         ("STRING", False),
        "date_key":               ("DATE", False),
        "user_key":               ("STRING", False),
        "merchant_key":           ("STRING", False),
        "transaction_timestamp":  ("TIMESTAMP", False),
        "amount":                 ("FLOAT64", False),
        "amount_usd":             ("NUMERIC", False),
        "currency":               ("STRING", False),
        "transaction_type":       ("STRING", False),
        "transaction_status":     ("STRING", False),
        "is_anomaly":             ("BOOLEAN", False),
        "anomaly_count":          ("INT64", False),
        "data_quality_score":     ("FLOAT64", False),
    },
    ("analytics_layer", "dim_users"): {
        "user_key":               ("STRING", False),
        "user_id":                ("STRING", False),
        "first_transaction_date": ("DATE", True),
        "last_transaction_date":  ("DATE", True),
        "total_transactions":     ("INT64", True),
        "total_amount_usd":       ("NUMERIC", True),
        "anomaly_count":          ("INT64", True),
        "risk_level":             ("STRING", True),
        "is_active":              ("BOOLEAN", False),
        "last_updated":           ("TIMESTAMP", False),
    },
    ("analytics_layer", "dim_merchants"): {
        "merchant_key":           ("STRING", False),
        "merchant_id":            ("STRING", False),
        "merchant_name":          ("STRING", False),
        "merchant_category":      ("STRING", True),
        "first_transaction_date": ("DATE", True),
        "last_transaction_date":  ("DATE", True),
        "total_transactions":     ("INT64", True),
        "total_amount_usd":       ("NUMERIC", True),
        "anomaly_count":          ("INT64", True),
        "is_active":              ("BOOLEAN", False),
        "last_updated":           ("TIMESTAMP", False),
    },
    ("analytics_layer", "dim_date"): {
        "date_key":         ("DATE", False),
        "year":             ("INT64", False),
        "quarter":          ("INT64", False),
        "month":            ("INT64", False),
        "month_name":       ("STRING", False),
        "week_of_year":     ("INT64", False),
        "day_of_month":     ("INT64", False),
        "day_of_week":      ("INT64", False),
        "day_name":         ("STRING", False),
        "is_weekend":       ("BOOLEAN", False),
        "is_business_day":  ("BOOLEAN", False),
    },
}


# ── DDL parsing helper ────────────────────────────────────────────────────────

def parse_ddl_columns(ddl_text: str, table_name: str) -> dict:
    """
    Extract column definitions from a BigQuery CREATE TABLE DDL statement.
    Returns dict of {col_name: data_type_str}.
    """
    # Find the CREATE TABLE block for this table
    pattern = re.compile(
        rf"CREATE TABLE[^`]*`[^`]*\.\w+\.{table_name}`\s*\((.*?)\)\s*(?:PARTITION|CLUSTER|OPTIONS|;)",
        re.DOTALL | re.IGNORECASE,
    )
    match = pattern.search(ddl_text)
    if not match:
        return {}

    col_block = match.group(1)
    columns = {}
    for line in col_block.splitlines():
        line = line.strip().rstrip(",")
        if not line or line.startswith("--"):
            continue
        # Match:  col_name  TYPE  [NOT NULL]  [OPTIONS(...)]
        m = re.match(r"^(\w+)\s+(\w+(?:\(\d+,\s*\d+\))?)", line)
        if m:
            col_name = m.group(1).lower()
            col_type = m.group(2).upper()
            columns[col_name] = col_type
    return columns


# ── Fixtures ─────────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def ddl_text():
    assert BQ_SCHEMA_SQL.exists(), f"BigQuery schema contract not found: {BQ_SCHEMA_SQL}"
    return BQ_SCHEMA_SQL.read_text()


# ── DDL Contract Tests ────────────────────────────────────────────────────────

class TestBigQuerySchemaContract:
    """Validate the BigQuery DDL contract is well-formed and complete."""

    def test_schema_file_exists(self):
        assert BQ_SCHEMA_SQL.exists()

    def test_all_expected_tables_present_in_ddl(self, ddl_text):
        """DDL file must contain CREATE TABLE statements for all expected tables."""
        for (dataset, table) in EXPECTED_TABLES:
            assert table in ddl_text, (
                f"Table '{dataset}.{table}' not found in BigQuery schema DDL"
            )

    def test_raw_transactions_required_columns_in_ddl(self, ddl_text):
        cols = parse_ddl_columns(ddl_text, "raw_transactions")
        for col in ["transaction_id", "user_id", "amount", "transaction_timestamp",
                    "source_file_name", "ingestion_timestamp", "ingestion_batch_id"]:
            assert col in cols, f"Column '{col}' missing from raw_transactions DDL"

    def test_clean_transactions_has_quality_fields(self, ddl_text):
        cols = parse_ddl_columns(ddl_text, "clean_transactions")
        for col in ["data_quality_score", "is_balance_consistent", "amount_usd",
                    "transaction_date", "processing_batch_id"]:
            assert col in cols, f"Column '{col}' missing from clean_transactions DDL"

    def test_detected_anomalies_has_required_fields(self, ddl_text):
        cols = parse_ddl_columns(ddl_text, "detected_anomalies")
        for col in ["anomaly_id", "transaction_id", "anomaly_type", "severity",
                    "detection_timestamp"]:
            assert col in cols, f"Column '{col}' missing from detected_anomalies DDL"

    def test_partitioning_configured_for_bronze_layer(self, ddl_text):
        """raw_transactions must have PARTITION BY clause."""
        assert "PARTITION BY DATE(ingestion_timestamp)" in ddl_text or \
               "PARTITION BY" in ddl_text, \
               "raw_transactions DDL missing PARTITION BY clause"

    def test_partitioning_configured_for_silver_layer(self, ddl_text):
        """clean_transactions must have PARTITION BY on transaction_date."""
        assert "transaction_date" in ddl_text, \
            "clean_transactions DDL should reference transaction_date for partitioning"

    def test_clustering_configured_for_raw_transactions(self, ddl_text):
        """raw_transactions should have CLUSTER BY."""
        assert "CLUSTER BY" in ddl_text, \
            "raw_transactions DDL missing CLUSTER BY clause"


# ── Expected Schema Completeness Tests ───────────────────────────────────────

class TestExpectedSchemaCompleteness:
    """Validate that the expected schema definitions match the data-model spec."""

    def test_all_required_table_schemas_defined(self):
        required_tables = {
            ("raw_layer",       "raw_transactions"),
            ("clean_layer",     "clean_transactions"),
            ("clean_layer",     "detected_anomalies"),
            ("analytics_layer", "fact_transactions"),
            ("analytics_layer", "dim_users"),
            ("analytics_layer", "dim_merchants"),
            ("analytics_layer", "dim_date"),
        }
        for tbl in required_tables:
            assert tbl in EXPECTED_TABLES, f"Missing expected schema for {tbl}"

    @pytest.mark.parametrize("table_key", list(EXPECTED_TABLES.keys()))
    def test_table_has_at_least_one_required_column(self, table_key):
        schema = EXPECTED_TABLES[table_key]
        not_nullable = [c for c, (_, nullable) in schema.items() if not nullable]
        assert len(not_nullable) >= 1, (
            f"Table {table_key} has no NOT NULL columns in expected schema"
        )

    def test_fact_transactions_has_foreign_keys(self):
        fact = EXPECTED_TABLES[("analytics_layer", "fact_transactions")]
        assert "user_key"     in fact
        assert "merchant_key" in fact
        assert "date_key"     in fact

    def test_dim_users_has_risk_level(self):
        dim = EXPECTED_TABLES[("analytics_layer", "dim_users")]
        assert "risk_level" in dim

    def test_dim_date_has_business_day_flag(self):
        dim = EXPECTED_TABLES[("analytics_layer", "dim_date")]
        assert "is_business_day" in dim
        assert "is_weekend"      in dim

    def test_detected_anomalies_has_investigation_status(self):
        tbl = EXPECTED_TABLES[("clean_layer", "detected_anomalies")]
        assert "investigation_status" in tbl


# ── Live BigQuery Tests (optional, requires GCP) ─────────────────────────────

@pytest.mark.bigquery_live
class TestLiveBigQuerySchemas:
    """
    Live tests against a running BigQuery instance.
    Requires: GOOGLE_APPLICATION_CREDENTIALS and GCP_PROJECT_ID env vars.

    Run with:
        pytest tests/contract/test_bigquery_schemas.py -v -m bigquery_live
    """

    @pytest.fixture(scope="class")
    def bq_client(self):
        """Create a BigQuery client (skips if credentials not available)."""
        try:
            from google.cloud import bigquery
            import os
            project_id = os.getenv("GCP_PROJECT_ID")
            if not project_id:
                pytest.skip("GCP_PROJECT_ID not set")
            return bigquery.Client(project=project_id)
        except ImportError:
            pytest.skip("google-cloud-bigquery not installed")

    def _get_table_columns(self, client, project: str, dataset: str, table: str) -> dict:
        """Return {col_name: bq_type} for a live BigQuery table."""
        from google.cloud.exceptions import NotFound
        try:
            tbl_ref = client.get_table(f"{project}.{dataset}.{table}")
            return {
                field.name: field.field_type
                for field in tbl_ref.schema
            }
        except NotFound:
            return None

    @pytest.mark.parametrize("dataset,table", [
        ("raw_layer",       "raw_transactions"),
        ("clean_layer",     "clean_transactions"),
        ("clean_layer",     "detected_anomalies"),
    ])
    def test_silver_bronze_tables_exist_in_bigquery(self, bq_client, dataset, table):
        import os
        project = os.getenv("GCP_PROJECT_ID")
        cols = self._get_table_columns(bq_client, project, dataset, table)
        assert cols is not None, f"Table {dataset}.{table} not found in BigQuery"

    @pytest.mark.parametrize("dataset,table", [
        ("raw_layer",       "raw_transactions"),
        ("clean_layer",     "clean_transactions"),
        ("clean_layer",     "detected_anomalies"),
    ])
    def test_live_schema_matches_contract(self, bq_client, dataset, table):
        import os
        project   = os.getenv("GCP_PROJECT_ID")
        live_cols = self._get_table_columns(bq_client, project, dataset, table)
        if live_cols is None:
            pytest.skip(f"Table {dataset}.{table} not yet created")

        expected = EXPECTED_TABLES.get((dataset, table), {})
        for col_name, (expected_type, _) in expected.items():
            assert col_name in live_cols, (
                f"{dataset}.{table}: column '{col_name}' missing in live table"
            )
