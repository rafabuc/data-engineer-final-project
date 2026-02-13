#!/usr/bin/env python3
"""
Integration tests: Kestra workflow validation  (T140)
──────────────────────────────────────────────────────
Validates Kestra workflow YAML files are well-formed and, when a live
Kestra instance is available, triggers and monitors workflow executions.

Tests run in two modes:
  1. Offline (default): parses and validates YAML structure
  2. Online (requires Kestra):  calls Kestra API to trigger workflows

Run offline tests:
    pytest tests/integration/test_kestra_workflows.py -v

Run online tests (requires Kestra running on localhost:8080):
    KESTRA_TESTS_ENABLED=true pytest tests/integration/test_kestra_workflows.py -v

Skip if no environment:
    Tests tagged @kestra_live are auto-skipped when KESTRA_TESTS_ENABLED != "true"
"""

import os
import time
import pytest
import yaml
from pathlib import Path

# ── Environment gate ──────────────────────────────────────────────────────────
KESTRA_ENABLED   = os.getenv("KESTRA_TESTS_ENABLED", "false").lower() == "true"
KESTRA_BASE_URL  = os.getenv("KESTRA_BASE_URL", "http://localhost:8080")
KESTRA_NAMESPACE = os.getenv("KESTRA_NAMESPACE", "transaction_pipeline")
REPO_ROOT        = Path(__file__).parent.parent.parent
FLOWS_DIR        = REPO_ROOT / "kestra_flows"

skip_if_no_kestra = pytest.mark.skipif(
    not KESTRA_ENABLED,
    reason="Set KESTRA_TESTS_ENABLED=true to run Kestra live tests",
)


# ── Helpers ───────────────────────────────────────────────────────────────────

def load_flow(filename: str) -> dict:
    """Load and parse a Kestra flow YAML file."""
    path = FLOWS_DIR / filename
    assert path.exists(), f"Flow file not found: {path}"
    with open(path) as f:
        return yaml.safe_load(f)


def kestra_api(method: str, path: str, **kwargs):
    """Make an HTTP request to the Kestra API."""
    import requests
    url = f"{KESTRA_BASE_URL}/api/v1{path}"
    response = getattr(requests, method)(url, **kwargs)
    return response


def trigger_execution(flow_id: str, inputs: dict = None) -> str:
    """Trigger a Kestra flow execution and return the execution ID."""
    payload = {"inputs": inputs or {}}
    response = kestra_api(
        "post",
        f"/executions/{KESTRA_NAMESPACE}/{flow_id}",
        json=payload,
        timeout=30,
    )
    assert response.status_code in (200, 201), (
        f"Failed to trigger {flow_id}: {response.status_code} {response.text}"
    )
    return response.json()["id"]


def wait_for_execution(execution_id: str, timeout_seconds: int = 300) -> dict:
    """Poll until execution completes or times out."""
    deadline = time.time() + timeout_seconds
    terminal_states = {"SUCCESS", "FAILED", "KILLED", "WARNING"}
    while time.time() < deadline:
        response = kestra_api("get", f"/executions/{execution_id}", timeout=10)
        if response.status_code == 200:
            exec_data = response.json()
            state = exec_data.get("state", {}).get("current", "")
            if state in terminal_states:
                return exec_data
        time.sleep(5)
    raise TimeoutError(
        f"Execution {execution_id} did not complete within {timeout_seconds}s"
    )


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def daily_flow():
    return load_flow("daily_batch_pipeline.yml")


@pytest.fixture(scope="module")
def backfill_flow():
    return load_flow("backfill_pipeline.yml")


@pytest.fixture(scope="module")
def validation_flow():
    return load_flow("validation_only.yml")


# ── Offline: YAML structure tests ─────────────────────────────────────────────

class TestDailyFlowStructure:
    """Validate daily_batch_pipeline.yml YAML structure."""

    def test_flow_file_exists(self):
        assert (FLOWS_DIR / "daily_batch_pipeline.yml").exists()

    def test_flow_has_required_top_level_keys(self, daily_flow):
        for key in ("id", "namespace", "tasks"):
            assert key in daily_flow, f"Missing top-level key '{key}' in daily flow"

    def test_flow_id_is_correct(self, daily_flow):
        assert daily_flow["id"] == "daily_batch_pipeline"

    def test_flow_namespace_matches_expected(self, daily_flow):
        assert daily_flow["namespace"] == "transaction_pipeline"

    def test_flow_has_schedule_trigger(self, daily_flow):
        triggers = daily_flow.get("triggers", [])
        assert len(triggers) > 0, "Daily flow must have at least one trigger"
        trigger_types = [t.get("type", "") for t in triggers]
        has_schedule = any("Schedule" in t or "Cron" in t for t in trigger_types)
        assert has_schedule, f"No Schedule trigger found in: {trigger_types}"

    def test_flow_has_all_pipeline_stages(self, daily_flow):
        """Verify all 6 pipeline stages are present as tasks."""
        tasks = daily_flow.get("tasks", [])
        task_ids = {t.get("id", "") for t in tasks}
        required_stages = {
            "validate_csv",
            "ingest_to_staging",
            "load_to_bronze",
            "clean_data",
            "detect_anomalies",
            "run_dbt",
        }
        missing = required_stages - task_ids
        assert not missing, f"Missing pipeline stages: {missing}"

    def test_flow_has_error_handler(self, daily_flow):
        assert "errors" in daily_flow, "Daily flow should have an error handler"

    def test_flow_tasks_have_retry_config(self, daily_flow):
        """At least one task should have retry configuration."""
        tasks = daily_flow.get("tasks", [])
        tasks_with_retry = [t for t in tasks if "retry" in t]
        assert len(tasks_with_retry) > 0, (
            "No tasks have retry config; pipeline stages should retry on transient failure"
        )

    def test_flow_variables_defined(self, daily_flow):
        variables = daily_flow.get("variables", {})
        assert "gcp_project_id" in variables or len(variables) > 0, (
            "Flow should define pipeline variables"
        )

    def test_flow_tasks_use_docker_runner(self, daily_flow):
        """Spark tasks should run in Docker containers."""
        tasks = daily_flow.get("tasks", [])
        spark_tasks = [
            t for t in tasks
            if t.get("id", "") in ("ingest_to_staging", "clean_data", "detect_anomalies")
        ]
        assert len(spark_tasks) > 0, "Expected at least one Spark task"
        for task in spark_tasks:
            task_str = str(task)
            assert "docker" in task_str.lower() or "Docker" in task_str, (
                f"Spark task '{task.get('id')}' should use Docker runner"
            )


class TestBackfillFlowStructure:
    """Validate backfill_pipeline.yml YAML structure."""

    def test_flow_file_exists(self):
        assert (FLOWS_DIR / "backfill_pipeline.yml").exists()

    def test_flow_has_required_keys(self, backfill_flow):
        for key in ("id", "namespace", "inputs", "tasks"):
            assert key in backfill_flow, f"Missing key '{key}' in backfill flow"

    def test_flow_id_is_correct(self, backfill_flow):
        assert backfill_flow["id"] == "backfill_pipeline"

    def test_backfill_flow_has_date_range_inputs(self, backfill_flow):
        inputs = backfill_flow.get("inputs", [])
        input_ids = {i.get("id", "") for i in inputs}
        assert "start_date" in input_ids, "Backfill flow needs 'start_date' input"
        assert "end_date"   in input_ids, "Backfill flow needs 'end_date' input"

    def test_backfill_flow_has_full_refresh_option(self, backfill_flow):
        inputs = backfill_flow.get("inputs", [])
        input_ids = {i.get("id", "") for i in inputs}
        assert "full_refresh" in input_ids, (
            "Backfill flow should have 'full_refresh' boolean input"
        )

    def test_backfill_flow_uses_each_sequential(self, backfill_flow):
        """Backfill must iterate over dates sequentially."""
        tasks = backfill_flow.get("tasks", [])
        has_sequential = any(
            "EachSequential" in str(t.get("type", "")) or "ForEach" in str(t.get("type", ""))
            for t in tasks
        )
        assert has_sequential, (
            "Backfill flow should use EachSequential for date iteration"
        )

    def test_backfill_flow_includes_dbt_step(self, backfill_flow):
        flow_str = str(backfill_flow)
        assert "dbt" in flow_str.lower(), (
            "Backfill flow must include a dbt run step after data processing"
        )


class TestValidationFlowStructure:
    """Validate validation_only.yml YAML structure."""

    def test_flow_file_exists(self):
        assert (FLOWS_DIR / "validation_only.yml").exists()

    def test_flow_has_required_keys(self, validation_flow):
        for key in ("id", "namespace", "tasks"):
            assert key in validation_flow, f"Missing key '{key}' in validation flow"

    def test_flow_id_is_correct(self, validation_flow):
        assert validation_flow["id"] == "validation_only"

    def test_validation_flow_has_target_date_input(self, validation_flow):
        inputs = validation_flow.get("inputs", [])
        input_ids = {i.get("id", "") for i in inputs}
        assert "target_date" in input_ids, (
            "Validation flow must accept 'target_date' input"
        )

    def test_validation_flow_does_not_modify_data(self, validation_flow):
        """Validation-only flow must not include ingestion or cleaning tasks."""
        flow_str = str(validation_flow).lower()
        assert "csv_to_staging" not in flow_str, (
            "validation_only flow should not run ingestion"
        )
        assert "data_cleaning" not in flow_str or "dbt run" not in flow_str, (
            "validation_only flow should not run data transformation"
        )

    def test_validation_flow_includes_dbt_test(self, validation_flow):
        """Validation flow should run dbt tests (not dbt run)."""
        flow_str = str(validation_flow)
        assert "dbt test" in flow_str or "dbt_test" in flow_str.lower(), (
            "Validation flow must run dbt tests"
        )


class TestAllFlowsConsistency:
    """Cross-flow consistency checks."""

    def test_all_flows_use_same_namespace(self, daily_flow, backfill_flow, validation_flow):
        namespaces = {
            daily_flow.get("namespace"),
            backfill_flow.get("namespace"),
            validation_flow.get("namespace"),
        }
        assert len(namespaces) == 1, (
            f"All flows should use the same namespace, got: {namespaces}"
        )

    def test_no_hardcoded_project_ids(self):
        """Flows must not contain hardcoded GCP project IDs."""
        for flow_file in FLOWS_DIR.glob("*.yml"):
            content = flow_file.read_text()
            # Look for patterns that suggest hardcoded project IDs
            import re
            hardcoded = re.findall(r'"[a-z0-9-]+-\d{12}"', content)
            assert not hardcoded, (
                f"{flow_file.name}: possible hardcoded GCP project ID: {hardcoded}"
            )

    def test_flow_files_are_valid_yaml(self):
        """All flow files must be parseable YAML."""
        for flow_file in FLOWS_DIR.glob("*.yml"):
            try:
                with open(flow_file) as f:
                    parsed = yaml.safe_load(f)
                assert isinstance(parsed, dict), f"{flow_file.name} did not parse as dict"
            except yaml.YAMLError as e:
                pytest.fail(f"{flow_file.name} is invalid YAML: {e}")

    def test_no_plaintext_credentials_in_flows(self):
        """Flows must not contain plaintext passwords or API keys."""
        suspicious_patterns = [
            r"password\s*[:=]\s*['\"][^'\"]{8,}['\"]",
            r"api_key\s*[:=]\s*['\"][^'\"]{16,}['\"]",
            r"secret\s*[:=]\s*['\"][^'\"]{16,}['\"]",
            r"AKIA[0-9A-Z]{16}",  # AWS access key pattern
        ]
        import re
        for flow_file in FLOWS_DIR.glob("*.yml"):
            content = flow_file.read_text()
            for pattern in suspicious_patterns:
                matches = re.findall(pattern, content, re.IGNORECASE)
                # Filter out env var references like {{ env.SECRET }}
                real_matches = [m for m in matches if "{{" not in m and "env." not in m.lower()]
                assert not real_matches, (
                    f"{flow_file.name}: potential credential found matching '{pattern}': {real_matches}"
                )


# ── Online: Live Kestra API tests ─────────────────────────────────────────────

@skip_if_no_kestra
class TestKestraAPIConnectivity:
    """Verify Kestra API is reachable and flows are registered."""

    def test_kestra_api_is_reachable(self):
        response = kestra_api("get", "/flows", timeout=10)
        assert response.status_code == 200, (
            f"Kestra API not reachable at {KESTRA_BASE_URL}: {response.status_code}"
        )

    def test_flows_are_registered(self):
        """All three flows must be registered in the Kestra namespace."""
        response = kestra_api(
            "get", f"/flows/{KESTRA_NAMESPACE}", timeout=10
        )
        assert response.status_code == 200
        registered = {f["id"] for f in response.json()}
        expected = {"daily_batch_pipeline", "backfill_pipeline", "validation_only"}
        missing = expected - registered
        assert not missing, f"Flows not registered in Kestra: {missing}"


@skip_if_no_kestra
class TestValidationFlowExecution:
    """
    Trigger validation_only flow and verify it completes successfully.
    This is the safest smoke test as it is read-only.
    """

    @pytest.fixture(scope="class")
    def execution_result(self):
        from datetime import date
        exec_id = trigger_execution(
            "validation_only",
            inputs={
                "target_date": date.today().isoformat(),
                "validate_source_csv": False,
                "validate_bigquery": False,
            },
        )
        return wait_for_execution(exec_id, timeout_seconds=180)

    def test_validation_flow_completes(self, execution_result):
        state = execution_result.get("state", {}).get("current")
        assert state in ("SUCCESS", "WARNING"), (
            f"Validation flow ended in state '{state}', expected SUCCESS or WARNING"
        )

    def test_validation_flow_has_task_runs(self, execution_result):
        task_runs = execution_result.get("taskRunList", [])
        assert len(task_runs) > 0, "No task runs recorded for validation flow"

    def test_no_task_run_failed(self, execution_result):
        task_runs = execution_result.get("taskRunList", [])
        failed = [
            t for t in task_runs
            if t.get("state", {}).get("current") == "FAILED"
        ]
        assert not failed, (
            f"Task(s) failed: {[t.get('taskId') for t in failed]}"
        )
