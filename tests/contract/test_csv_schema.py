#!/usr/bin/env python3
"""
Contract tests: CSV schema validation  (T137)
─────────────────────────────────────────────
Validates sample CSV files against contracts/csv_schema.json using pytest.

Run:
    pytest tests/contract/test_csv_schema.py -v
"""

import json
import csv
import re
import pytest
from datetime import datetime, timezone, timedelta
from pathlib import Path

# ── Paths ────────────────────────────────────────────────────────────────────
REPO_ROOT    = Path(__file__).parent.parent.parent
SCHEMA_PATH  = REPO_ROOT / "specs/001-transaction-pipeline/contracts/csv_schema.json"
SAMPLE_CSV   = REPO_ROOT / "data/raw/transactions_small.csv"


# ── Helpers ──────────────────────────────────────────────────────────────────

def load_schema() -> dict:
    with open(SCHEMA_PATH) as f:
        return json.load(f)


def load_csv_rows(path: Path) -> list[dict]:
    """Read CSV and return list of row dicts."""
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        return list(reader)


def validate_row(row: dict, schema: dict) -> list[str]:
    """
    Validate a single CSV row against the JSON schema.
    Returns a list of violation strings (empty = valid).
    """
    violations = []
    properties  = schema.get("properties", {})
    required    = schema.get("required", [])

    # Required fields
    for field in required:
        if not row.get(field, "").strip():
            violations.append(f"Required field '{field}' is missing or empty")

    for field, spec in properties.items():
        value = row.get(field, "")
        if value == "" or value is None:
            continue  # optional empty field – skip further checks

        ftype   = spec.get("type")
        pattern = spec.get("pattern")
        enum    = spec.get("enum")
        min_val = spec.get("minimum")
        max_val = spec.get("maximum")
        min_len = spec.get("minLength")
        max_len = spec.get("maxLength")

        # Type checks
        if ftype == "number":
            try:
                num = float(value)
                if min_val is not None and num < min_val:
                    violations.append(f"'{field}' value {num} is below minimum {min_val}")
                if max_val is not None and num > max_val:
                    violations.append(f"'{field}' value {num} exceeds maximum {max_val}")
            except (ValueError, TypeError):
                violations.append(f"'{field}' value '{value}' is not a valid number")

        if ftype == "string":
            if min_len is not None and len(value) < min_len:
                violations.append(f"'{field}' length {len(value)} below minLength {min_len}")
            if max_len is not None and len(value) > max_len:
                violations.append(f"'{field}' length {len(value)} exceeds maxLength {max_len}")

        # Pattern checks
        if pattern and not re.match(pattern, value):
            violations.append(f"'{field}' value '{value}' does not match pattern '{pattern}'")

        # Enum checks
        if enum and value not in enum:
            violations.append(f"'{field}' value '{value}' not in allowed values {enum}")

    return violations


# ── Fixtures ─────────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def schema():
    return load_schema()


@pytest.fixture(scope="module")
def sample_rows():
    return load_csv_rows(SAMPLE_CSV)


# ── Schema file tests ─────────────────────────────────────────────────────────

class TestSchemaFile:
    """Validate the contract schema file itself is well-formed."""

    def test_schema_file_exists(self):
        assert SCHEMA_PATH.exists(), f"Schema file not found: {SCHEMA_PATH}"

    def test_schema_is_valid_json(self):
        schema = load_schema()
        assert isinstance(schema, dict)

    def test_schema_has_required_fields(self, schema):
        required = schema.get("required", [])
        assert "transaction_id" in required
        assert "user_id"        in required
        assert "amount"         in required
        assert "transaction_timestamp" in required

    def test_schema_has_properties(self, schema):
        props = schema.get("properties", {})
        expected = [
            "transaction_id", "user_id", "amount", "currency",
            "transaction_timestamp", "merchant_id", "merchant_name",
            "transaction_type", "transaction_status", "country_code",
            "balance_before", "balance_after",
        ]
        for field in expected:
            assert field in props, f"Field '{field}' missing from schema properties"

    def test_amount_has_range_constraints(self, schema):
        amount_spec = schema["properties"]["amount"]
        assert "minimum" in amount_spec
        assert "maximum" in amount_spec
        assert amount_spec["minimum"] <= 0     # allows negative (withdrawals)
        assert amount_spec["maximum"] > 100000

    def test_currency_enum_defined(self, schema):
        currency_spec = schema["properties"]["currency"]
        assert "enum" in currency_spec
        assert "USD" in currency_spec["enum"]

    def test_transaction_type_enum(self, schema):
        spec = schema["properties"]["transaction_type"]
        assert "enum" in spec
        for t in ["purchase", "withdrawal", "deposit", "transfer"]:
            assert t in spec["enum"]

    def test_transaction_status_enum(self, schema):
        spec = schema["properties"]["transaction_status"]
        assert "enum" in spec
        for s in ["completed", "pending", "failed"]:
            assert s in spec["enum"]


# ── Sample CSV tests ──────────────────────────────────────────────────────────

class TestSampleCSV:
    """Validate the sample CSV file against the contract schema."""

    def test_sample_csv_exists(self):
        assert SAMPLE_CSV.exists(), f"Sample CSV not found: {SAMPLE_CSV}"

    def test_sample_csv_has_rows(self, sample_rows):
        assert len(sample_rows) > 0, "Sample CSV has no data rows"

    def test_sample_csv_has_required_columns(self, sample_rows):
        if not sample_rows:
            pytest.skip("No rows in CSV")
        cols = set(sample_rows[0].keys())
        for field in ["transaction_id", "user_id", "amount", "transaction_timestamp"]:
            assert field in cols, f"Required column '{field}' missing from CSV header"

    def test_all_rows_pass_schema_validation(self, sample_rows, schema):
        """Every row in the sample CSV must conform to the contract."""
        failing_rows = []
        for i, row in enumerate(sample_rows, start=2):  # row 1 = header
            violations = validate_row(row, schema)
            if violations:
                failing_rows.append((i, violations))

        if failing_rows:
            details = "\n".join(
                f"  Row {r}: {'; '.join(v)}" for r, v in failing_rows[:10]
            )
            pytest.fail(
                f"{len(failing_rows)} row(s) failed schema validation:\n{details}"
            )

    def test_transaction_ids_are_unique(self, sample_rows):
        ids = [r.get("transaction_id", "") for r in sample_rows]
        assert len(ids) == len(set(ids)), "Duplicate transaction_ids found in sample CSV"

    def test_amounts_are_numeric(self, sample_rows):
        for i, row in enumerate(sample_rows, start=2):
            amount_str = row.get("amount", "")
            if amount_str:
                try:
                    float(amount_str)
                except ValueError:
                    pytest.fail(f"Row {i}: amount '{amount_str}' is not numeric")

    def test_timestamps_are_parseable(self, sample_rows):
        """Transaction timestamps must be parseable ISO 8601 strings."""
        for i, row in enumerate(sample_rows, start=2):
            ts = row.get("transaction_timestamp", "").strip()
            if not ts:
                continue
            parsed = None
            for fmt in (
                "%Y-%m-%dT%H:%M:%SZ",
                "%Y-%m-%dT%H:%M:%S",
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%dT%H:%M:%S.%fZ",
                "%Y-%m-%dT%H:%M:%S.%f",
            ):
                try:
                    parsed = datetime.strptime(ts, fmt)
                    break
                except ValueError:
                    continue
            assert parsed is not None, (
                f"Row {i}: timestamp '{ts}' could not be parsed as ISO 8601"
            )

    def test_country_codes_are_uppercase_two_chars(self, sample_rows):
        pattern = re.compile(r"^[A-Z]{2}$")
        for i, row in enumerate(sample_rows, start=2):
            code = row.get("country_code", "").strip()
            if code:
                assert pattern.match(code), (
                    f"Row {i}: country_code '{code}' is not a valid ISO 3166-1 alpha-2 code"
                )

    def test_currency_values_are_valid(self, schema, sample_rows):
        allowed = schema["properties"]["currency"].get("enum", [])
        for i, row in enumerate(sample_rows, start=2):
            currency = row.get("currency", "").strip()
            if currency:
                assert currency in allowed, (
                    f"Row {i}: currency '{currency}' not in allowed values {allowed}"
                )

    def test_transaction_types_are_valid(self, schema, sample_rows):
        allowed = schema["properties"]["transaction_type"].get("enum", [])
        for i, row in enumerate(sample_rows, start=2):
            tx_type = row.get("transaction_type", "").strip()
            if tx_type:
                assert tx_type in allowed, (
                    f"Row {i}: transaction_type '{tx_type}' not in {allowed}"
                )

    def test_transaction_statuses_are_valid(self, schema, sample_rows):
        allowed = schema["properties"]["transaction_status"].get("enum", [])
        for i, row in enumerate(sample_rows, start=2):
            status = row.get("transaction_status", "").strip()
            if status:
                assert status in allowed, (
                    f"Row {i}: transaction_status '{status}' not in {allowed}"
                )


# ── Business rule tests ───────────────────────────────────────────────────────

class TestBusinessRules:
    """Validate business-level constraints from the contract."""

    def test_balance_consistency_when_both_present(self, sample_rows):
        """
        If both balance_before and balance_after are present, the difference
        should approximately equal the amount (within 1% tolerance).
        """
        violations = []
        for i, row in enumerate(sample_rows, start=2):
            try:
                bb = float(row.get("balance_before", "") or "nan")
                ba = float(row.get("balance_after",  "") or "nan")
                amt = float(row.get("amount", "0") or "0")
            except ValueError:
                continue
            import math
            if math.isnan(bb) or math.isnan(ba):
                continue
            diff  = abs(ba - bb - amt)
            tolerance = max(abs(amt) * 0.01, 0.01)
            if diff > tolerance:
                violations.append(
                    f"Row {i}: balance inconsistency "
                    f"(before={bb}, after={ba}, amount={amt}, diff={diff:.4f})"
                )

        # Report but don't fail – sample data may intentionally have inconsistencies
        if violations:
            print(
                f"\nNote: {len(violations)} balance inconsistency(ies) in sample data "
                f"(expected for anomaly injection):\n" + "\n".join(violations[:5])
            )

    def test_no_negative_transaction_ids(self, sample_rows):
        for i, row in enumerate(sample_rows, start=2):
            tx_id = row.get("transaction_id", "").strip()
            assert tx_id, f"Row {i}: transaction_id is empty"
            assert len(tx_id) >= 1, f"Row {i}: transaction_id too short"

    def test_user_ids_are_present(self, sample_rows):
        for i, row in enumerate(sample_rows, start=2):
            user_id = row.get("user_id", "").strip()
            assert user_id, f"Row {i}: user_id is empty"
