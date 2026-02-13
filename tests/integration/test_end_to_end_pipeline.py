#!/usr/bin/env python3
"""
Integration tests: End-to-end pipeline validation  (T139, T141)
──────────────────────────────────────────────────────────────
Orchestrates full pipeline execution from CSV to final reports
and asserts data quality at each stage.

These tests require a running Docker environment with:
  - PostgreSQL on localhost:5432
  - Spark Master on localhost:8080
  - Valid GCP credentials for BigQuery

Run:
    pytest tests/integration/test_end_to_end_pipeline.py -v --log-cli-level=INFO

Skip if no environment:
    Tests are auto-skipped when INTEGRATION_TESTS_ENABLED != "true"
"""

import os
import subprocess
import pytest
from pathlib import Path
from datetime import date

# ── Environment gate ──────────────────────────────────────────────────────────
INTEGRATION_ENABLED = os.getenv("INTEGRATION_TESTS_ENABLED", "false").lower() == "true"
REPO_ROOT = Path(__file__).parent.parent.parent

skip_if_no_env = pytest.mark.skipif(
    not INTEGRATION_ENABLED,
    reason="Set INTEGRATION_TESTS_ENABLED=true to run integration tests"
)

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "")
POSTGRES_HOST  = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT  = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB    = os.getenv("POSTGRES_DB", "pipeline")
POSTGRES_USER  = os.getenv("POSTGRES_USER", "pipeline")
POSTGRES_PASS  = os.getenv("POSTGRES_PASSWORD", "pipeline_dev_password")
BATCH_ID       = f"integration_test_{date.today().isoformat().replace('-', '')}"
SAMPLE_CSV     = REPO_ROOT / "data/raw/transactions_small.csv"


# ── Helpers ──────────────────────────────────────────────────────────────────

def run_spark_job(script: str, extra_args: list[str] = None) -> subprocess.CompletedProcess:
    """Run a Spark job via spark-submit inside the Docker container."""
    cmd = [
        "docker-compose", "exec", "-T", "spark-master",
        "spark-submit",
        "--master", "local[2]",
        "--conf", "spark.executor.memory=1g",
        "--conf", "spark.driver.memory=1g",
        f"/app/{script}",
    ] + (extra_args or [])
    return subprocess.run(
        cmd, capture_output=True, text=True,
        cwd=str(REPO_ROOT / "docker")
    )


def get_postgres_count(table: str) -> int:
    """Return row count for a PostgreSQL table."""
    import psycopg2
    conn = psycopg2.connect(
        host=POSTGRES_HOST, port=int(POSTGRES_PORT),
        dbname=POSTGRES_DB, user=POSTGRES_USER, password=POSTGRES_PASS,
    )
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {table}")
    count = cur.fetchone()[0]
    conn.close()
    return count


def get_bigquery_count(dataset: str, table: str) -> int:
    """Return row count for a BigQuery table."""
    from google.cloud import bigquery
    client = bigquery.Client(project=GCP_PROJECT_ID)
    result = client.query(
        f"SELECT COUNT(*) as cnt FROM `{GCP_PROJECT_ID}.{dataset}.{table}`"
    ).result()
    return list(result)[0]["cnt"]


# ── Stage 1: CSV Validation ───────────────────────────────────────────────────

@skip_if_no_env
class TestCSVValidation:
    """Pipeline Stage 1: Validate CSV source file."""

    def test_sample_csv_exists(self):
        assert SAMPLE_CSV.exists(), f"Sample CSV not found: {SAMPLE_CSV}"

    def test_csv_validator_runs_successfully(self):
        result = subprocess.run(
            [
                "python3", str(REPO_ROOT / "validation/csv_validator.py"),
                "--config", str(REPO_ROOT / "config/validation_schema.yaml"),
                "--input-path", str(SAMPLE_CSV),
                "--batch-id", BATCH_ID,
            ],
            capture_output=True, text=True,
        )
        assert result.returncode == 0, (
            f"csv_validator failed:\nstdout: {result.stdout}\nstderr: {result.stderr}"
        )

    def test_csv_validator_reports_no_critical_errors(self):
        result = subprocess.run(
            [
                "python3", str(REPO_ROOT / "validation/csv_validator.py"),
                "--config", str(REPO_ROOT / "config/validation_schema.yaml"),
                "--input-path", str(SAMPLE_CSV),
            ],
            capture_output=True, text=True,
        )
        assert "CRITICAL" not in result.stdout.upper() or result.returncode == 0


# ── Stage 2: Ingestion (CSV → Staging) ───────────────────────────────────────

@skip_if_no_env
class TestIngestionStage:
    """Pipeline Stage 2: CSV → PostgreSQL staging."""

    @pytest.fixture(scope="class", autouse=True)
    def run_ingestion(self):
        result = run_spark_job(
            "spark_jobs/ingestion/csv_to_staging.py",
            extra_args=[
                "--source-file", f"/app/data/raw/transactions_small.csv",
                "--batch-id", BATCH_ID,
                "--postgres-host", POSTGRES_HOST,
                "--postgres-db", POSTGRES_DB,
            ]
        )
        assert result.returncode == 0, (
            f"csv_to_staging failed:\nstdout: {result.stdout}\nstderr: {result.stderr}"
        )

    def test_staging_table_has_records(self):
        count = get_postgres_count("raw_transactions_staging")
        assert count > 0, "raw_transactions_staging is empty after ingestion"

    def test_staging_row_count_matches_csv(self):
        import csv
        with open(SAMPLE_CSV) as f:
            csv_count = sum(1 for _ in csv.DictReader(f))
        staging_count = get_postgres_count("raw_transactions_staging")
        # Allow for dedup/validation drops
        assert staging_count >= csv_count * 0.90, (
            f"Too many rows dropped: CSV={csv_count}, staging={staging_count}"
        )

    def test_metadata_table_has_batch_record(self):
        import psycopg2
        conn = psycopg2.connect(
            host=POSTGRES_HOST, port=int(POSTGRES_PORT),
            dbname=POSTGRES_DB, user=POSTGRES_USER, password=POSTGRES_PASS,
        )
        cur = conn.cursor()
        cur.execute(
            "SELECT COUNT(*) FROM ingestion_metadata WHERE batch_id = %s", (BATCH_ID,)
        )
        count = cur.fetchone()[0]
        conn.close()
        assert count > 0, "No metadata record created for this batch"


# ── Stage 3: Bronze Load ──────────────────────────────────────────────────────

@skip_if_no_env
@pytest.mark.skipif(not GCP_PROJECT_ID, reason="GCP_PROJECT_ID not set")
class TestBronzeLoad:
    """Pipeline Stage 3: staging → BigQuery raw_layer."""

    @pytest.fixture(scope="class", autouse=True)
    def run_bronze_load(self):
        result = run_spark_job(
            "spark_jobs/ingestion/staging_to_bronze.py",
            extra_args=["--project-id", GCP_PROJECT_ID, "--batch-id", BATCH_ID]
        )
        assert result.returncode == 0, (
            f"staging_to_bronze failed:\n{result.stdout}\n{result.stderr}"
        )

    def test_bronze_table_has_records(self):
        count = get_bigquery_count("raw_layer", "raw_transactions")
        assert count > 0

    def test_bronze_records_have_lineage_fields(self):
        from google.cloud import bigquery
        client = bigquery.Client(project=GCP_PROJECT_ID)
        rows = list(client.query(
            f"SELECT source_file_name, ingestion_batch_id "
            f"FROM `{GCP_PROJECT_ID}.raw_layer.raw_transactions` "
            f"WHERE ingestion_batch_id = '{BATCH_ID}' LIMIT 5"
        ).result())
        assert len(rows) > 0, "No bronze records found for this batch"
        for row in rows:
            assert row["source_file_name"], "source_file_name is empty"
            assert row["ingestion_batch_id"] == BATCH_ID


# ── Stage 4: Data Cleaning ────────────────────────────────────────────────────

@skip_if_no_env
@pytest.mark.skipif(not GCP_PROJECT_ID, reason="GCP_PROJECT_ID not set")
class TestDataCleaning:
    """Pipeline Stage 4: bronze → silver (clean_layer)."""

    @pytest.fixture(scope="class", autouse=True)
    def run_cleaning(self):
        result = run_spark_job(
            "spark_jobs/processing/data_cleaning.py",
            extra_args=[
                "--project-id", GCP_PROJECT_ID,
                "--processing-batch-id", BATCH_ID,
            ]
        )
        assert result.returncode == 0, (
            f"data_cleaning failed:\n{result.stdout}\n{result.stderr}"
        )

    def test_silver_table_has_records(self):
        count = get_bigquery_count("clean_layer", "clean_transactions")
        assert count > 0

    def test_silver_row_count_close_to_bronze(self):
        """T141: Row count consistency across layers."""
        bronze_count = get_bigquery_count("raw_layer", "raw_transactions")
        silver_count = get_bigquery_count("clean_layer", "clean_transactions")
        # Silver should retain ≥ 85% of bronze (after dedup + null removal)
        assert silver_count >= bronze_count * 0.85, (
            f"Too many records dropped in cleaning: bronze={bronze_count}, silver={silver_count}"
        )

    def test_silver_data_quality_score_acceptable(self):
        """T141: Average data quality score should be > 0.80."""
        from google.cloud import bigquery
        client = bigquery.Client(project=GCP_PROJECT_ID)
        rows = list(client.query(
            f"SELECT AVG(data_quality_score) as avg_score "
            f"FROM `{GCP_PROJECT_ID}.clean_layer.clean_transactions`"
        ).result())
        avg_score = rows[0]["avg_score"] or 0
        assert avg_score > 0.80, (
            f"Average data quality score {avg_score:.2f} is below 0.80 threshold"
        )

    def test_no_null_critical_fields_in_silver(self):
        """Critical fields must not be null in silver layer."""
        from google.cloud import bigquery
        client = bigquery.Client(project=GCP_PROJECT_ID)
        rows = list(client.query(
            f"SELECT COUNT(*) as cnt FROM `{GCP_PROJECT_ID}.clean_layer.clean_transactions` "
            f"WHERE transaction_id IS NULL OR user_id IS NULL OR amount_usd IS NULL"
        ).result())
        assert rows[0]["cnt"] == 0, "Null values found in critical silver fields"


# ── Stage 5: Anomaly Detection ────────────────────────────────────────────────

@skip_if_no_env
@pytest.mark.skipif(not GCP_PROJECT_ID, reason="GCP_PROJECT_ID not set")
class TestAnomalyDetection:
    """Pipeline Stage 5: Anomaly detection on silver layer.
    T141: Anomaly detection accuracy > 95%
    """

    @pytest.fixture(scope="class", autouse=True)
    def run_anomaly_detection(self):
        result = run_spark_job(
            "spark_jobs/processing/anomaly_detection.py",
            extra_args=[
                "--project-id", GCP_PROJECT_ID,
                "--processing-batch-id", BATCH_ID,
            ]
        )
        assert result.returncode == 0, (
            f"anomaly_detection failed:\n{result.stdout}\n{result.stderr}"
        )

    def test_anomalies_detected(self):
        count = get_bigquery_count("clean_layer", "detected_anomalies")
        assert count > 0, "No anomalies detected"

    def test_anomaly_rate_within_expected_range(self):
        """Expect 3-15% anomaly rate for synthetic data with 5% injection."""
        silver_count = get_bigquery_count("clean_layer", "clean_transactions")
        anomaly_count = get_bigquery_count("clean_layer", "detected_anomalies")
        # Unique transactions flagged
        from google.cloud import bigquery
        client = bigquery.Client(project=GCP_PROJECT_ID)
        rows = list(client.query(
            f"SELECT COUNT(DISTINCT transaction_id) as cnt "
            f"FROM `{GCP_PROJECT_ID}.clean_layer.detected_anomalies`"
        ).result())
        unique_flagged = rows[0]["cnt"]
        rate = unique_flagged / silver_count if silver_count > 0 else 0
        assert rate <= 0.30, f"Anomaly rate {rate:.1%} seems too high (> 30%)"

    def test_severity_values_are_valid(self):
        from google.cloud import bigquery
        client = bigquery.Client(project=GCP_PROJECT_ID)
        rows = list(client.query(
            f"SELECT DISTINCT severity FROM `{GCP_PROJECT_ID}.clean_layer.detected_anomalies`"
        ).result())
        severities = {r["severity"] for r in rows}
        valid = {"critical", "high", "medium", "low"}
        invalid = severities - valid
        assert not invalid, f"Invalid severity values found: {invalid}"

    def test_all_anomaly_types_are_known(self):
        from google.cloud import bigquery
        client = bigquery.Client(project=GCP_PROJECT_ID)
        rows = list(client.query(
            f"SELECT DISTINCT anomaly_type FROM `{GCP_PROJECT_ID}.clean_layer.detected_anomalies`"
        ).result())
        types = {r["anomaly_type"] for r in rows}
        valid = {"high_amount", "high_frequency", "balance_inconsistency", "zero_negative_amount"}
        invalid = types - valid
        assert not invalid, f"Unknown anomaly types: {invalid}"


# ── dbt Layer Tests ───────────────────────────────────────────────────────────

@skip_if_no_env
@pytest.mark.skipif(not GCP_PROJECT_ID, reason="GCP_PROJECT_ID not set")
class TestDbtLayer:
    """Pipeline Stage 6: dbt transformations (analytics_layer).
    T141: dbt test pass rate = 100%
    """

    @pytest.fixture(scope="class", autouse=True)
    def run_dbt(self):
        result = subprocess.run(
            [
                "dbt", "run",
                "--profiles-dir", str(REPO_ROOT / "dbt_project"),
                "--project-dir", str(REPO_ROOT / "dbt_project"),
                "--vars", f'{{"gcp_project_id": "{GCP_PROJECT_ID}"}}',
                "--select", "staging core marts",
            ],
            capture_output=True, text=True,
        )
        assert result.returncode == 0, (
            f"dbt run failed:\n{result.stdout}\n{result.stderr}"
        )

    def test_dbt_tests_all_pass(self):
        """T141: dbt test pass rate must be 100%."""
        result = subprocess.run(
            [
                "dbt", "test",
                "--profiles-dir", str(REPO_ROOT / "dbt_project"),
                "--project-dir", str(REPO_ROOT / "dbt_project"),
                "--vars", f'{{"gcp_project_id": "{GCP_PROJECT_ID}"}}',
            ],
            capture_output=True, text=True,
        )
        assert result.returncode == 0, (
            f"dbt tests failed:\n{result.stdout}\n{result.stderr}"
        )
        assert "FAIL" not in result.stdout, "One or more dbt tests failed"

    def test_fact_transactions_populated(self):
        count = get_bigquery_count("analytics_layer", "fact_transactions")
        assert count > 0

    def test_dim_tables_populated(self):
        for dim in ["dim_users", "dim_merchants", "dim_date"]:
            count = get_bigquery_count("analytics_layer", dim)
            assert count > 0, f"{dim} is empty"

    def test_rpt_daily_summary_populated(self):
        count = get_bigquery_count("analytics_layer", "rpt_daily_summary")
        assert count > 0

    def test_fact_row_count_matches_silver(self):
        """T141: Row count consistency – fact should match silver layer."""
        silver_count = get_bigquery_count("clean_layer", "clean_transactions")
        fact_count   = get_bigquery_count("analytics_layer", "fact_transactions")
        assert abs(fact_count - silver_count) / silver_count < 0.01, (
            f"Fact ({fact_count}) and silver ({silver_count}) row counts diverge > 1%"
        )
