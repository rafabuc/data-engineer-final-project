#!/usr/bin/env python3
"""
Data Validation Utilities for Spark Jobs
Provides functions for schema validation, null checks, and duplicate detection
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from typing import Dict, List, Optional, Any, Tuple


class ValidationReport:
    """Report for data validation results"""

    def __init__(self, df_name: str = "DataFrame"):
        self.df_name = df_name
        self.total_records = 0
        self.validation_results = []
        self.error_count = 0
        self.warning_count = 0

    def add_result(self, check_name: str, status: str, message: str, count: int = 0):
        """Add a validation result"""
        self.validation_results.append({
            "check": check_name,
            "status": status,  # PASS, FAIL, WARN
            "message": message,
            "count": count
        })
        if status == "FAIL":
            self.error_count += 1
        elif status == "WARN":
            self.warning_count += 1

    def print_summary(self):
        """Print formatted validation summary"""
        print(f"\n{'=' * 60}")
        print(f"Validation Report: {self.df_name}")
        print(f"{'=' * 60}")
        print(f"Total records: {self.total_records}")
        print(f"Checks run: {len(self.validation_results)}")
        print(f"Errors: {self.error_count}")
        print(f"Warnings: {self.warning_count}")
        print(f"\n{'Check':<40} {'Status':<8} {'Count':>8} {'Message'}")
        print("-" * 80)

        for result in self.validation_results:
            status_symbol = "✅" if result["status"] == "PASS" else ("⚠️" if result["status"] == "WARN" else "❌")
            print(f"{result['check']:<40} {status_symbol} {result['status']:<6} {result['count']:>8} {result['message']}")

        print("-" * 80)
        if self.error_count == 0:
            print("✅ VALIDATION PASSED")
        else:
            print(f"❌ VALIDATION FAILED - {self.error_count} error(s) found")
        print(f"{'=' * 60}\n")

        return self.error_count == 0

    def to_dict(self) -> Dict[str, Any]:
        """Export as dictionary"""
        return {
            "df_name": self.df_name,
            "total_records": self.total_records,
            "error_count": self.error_count,
            "warning_count": self.warning_count,
            "validation_results": self.validation_results,
            "passed": self.error_count == 0
        }


def validate_schema(
    df: DataFrame,
    expected_schema: StructType,
    mode: str = "strict"
) -> Tuple[bool, List[str]]:
    """
    Validate DataFrame schema against expected schema

    Args:
        df: Spark DataFrame to validate
        expected_schema: Expected StructType schema
        mode: Validation mode
            - 'strict': All fields must match exactly (names, types, nullability)
            - 'fields': Field names must be present (types may differ)
            - 'subset': Expected fields must be subset of actual fields

    Returns:
        Tuple of (is_valid, list_of_errors)

    Example:
        >>> from pyspark.sql.types import StructType, StructField, StringType
        >>> schema = StructType([
        ...     StructField("transaction_id", StringType(), False),
        ...     StructField("amount", DoubleType(), False)
        ... ])
        >>> is_valid, errors = validate_schema(df, schema)
    """
    errors = []
    actual_fields = {f.name: f for f in df.schema.fields}
    expected_fields = {f.name: f for f in expected_schema.fields}

    if mode == "strict":
        # Check all actual fields match expected
        for name, expected_field in expected_fields.items():
            if name not in actual_fields:
                errors.append(f"Missing required field: {name}")
            elif str(actual_fields[name].dataType) != str(expected_field.dataType):
                errors.append(
                    f"Type mismatch for field '{name}': "
                    f"expected {expected_field.dataType}, "
                    f"got {actual_fields[name].dataType}"
                )

        # Check for unexpected fields
        unexpected = set(actual_fields.keys()) - set(expected_fields.keys())
        if unexpected:
            errors.append(f"Unexpected fields: {', '.join(unexpected)}")

    elif mode == "fields" or mode == "subset":
        # Only check that expected fields are present
        for name in expected_fields.keys():
            if name not in actual_fields:
                errors.append(f"Missing required field: {name}")

    return len(errors) == 0, errors


def check_nulls(
    df: DataFrame,
    required_fields: List[str],
    raise_on_critical: bool = True
) -> Tuple[DataFrame, ValidationReport]:
    """
    Check for null values in required fields and report findings

    Args:
        df: Spark DataFrame to check
        required_fields: List of field names that must not be null
        raise_on_critical: If True, raise exception when required fields have nulls

    Returns:
        Tuple of (cleaned_df, validation_report)
        cleaned_df has rows with null critical fields removed

    Example:
        >>> clean_df, report = check_nulls(
        ...     df,
        ...     required_fields=["transaction_id", "user_id", "amount"],
        ...     raise_on_critical=True
        ... )
    """
    report = ValidationReport(df_name=df.schema.simpleString())
    total_count = df.count()
    report.total_records = total_count

    null_conditions = []

    # Check each required field
    for field_name in required_fields:
        if field_name not in [f.name for f in df.schema.fields]:
            report.add_result(
                f"field_exists_{field_name}",
                "FAIL",
                f"Required field '{field_name}' not found in DataFrame"
            )
            continue

        null_count = df.filter(F.col(field_name).isNull()).count()

        if null_count > 0:
            status = "FAIL" if raise_on_critical else "WARN"
            report.add_result(
                f"null_check_{field_name}",
                status,
                f"Found {null_count} null values in required field",
                null_count
            )
            null_conditions.append(F.col(field_name).isNull())
        else:
            report.add_result(
                f"null_check_{field_name}",
                "PASS",
                f"No null values in {field_name}",
                0
            )

    # Also check all fields for null statistics
    field_stats = []
    for field in df.schema.fields:
        null_count = df.filter(F.col(field.name).isNull()).count()
        null_rate = null_count / total_count if total_count > 0 else 0
        if null_rate > 0:
            field_stats.append(f"{field.name}: {null_rate:.1%} null")

    if field_stats:
        print(f"Null statistics: {', '.join(field_stats)}")

    # Remove rows with null critical fields
    if null_conditions:
        null_filter = null_conditions[0]
        for condition in null_conditions[1:]:
            null_filter = null_filter | condition

        cleaned_df = df.filter(~null_filter)
        removed_count = total_count - cleaned_df.count()
        print(f"Removed {removed_count} rows with null critical fields")

        if raise_on_critical and removed_count > 0:
            raise ValueError(
                f"Found {removed_count} rows with null values in required fields. "
                f"See validation report for details."
            )

        return cleaned_df, report

    return df, report


def check_duplicates(
    df: DataFrame,
    key_fields: List[str],
    action: str = "report"
) -> Tuple[DataFrame, ValidationReport]:
    """
    Check for duplicate records based on key fields

    Args:
        df: Spark DataFrame to check
        key_fields: Fields that define a unique record
        action: What to do with duplicates
            - 'report': Just report, don't remove
            - 'remove': Remove duplicates, keep first occurrence
            - 'fail': Raise exception if duplicates found

    Returns:
        Tuple of (processed_df, validation_report)

    Example:
        >>> deduped_df, report = check_duplicates(
        ...     df,
        ...     key_fields=["transaction_id"],
        ...     action="remove"
        ... )
    """
    from pyspark.sql.window import Window

    report = ValidationReport(df_name=df.schema.simpleString())
    total_count = df.count()
    report.total_records = total_count

    # Find duplicates
    duplicate_count = total_count - df.dropDuplicates(key_fields).count()

    if duplicate_count > 0:
        duplicate_rate = duplicate_count / total_count if total_count > 0 else 0
        message = f"Found {duplicate_count} duplicate records ({duplicate_rate:.1%})"

        if action == "fail":
            report.add_result("duplicate_check", "FAIL", message, duplicate_count)
            report.print_summary()
            raise ValueError(f"Duplicate check failed: {message}")

        elif action == "remove":
            # Remove duplicates - keep first occurrence using row_number
            window = Window.partitionBy(key_fields).orderBy(key_fields[0])
            deduped_df = df \
                .withColumn("_row_num", F.row_number().over(window)) \
                .filter(F.col("_row_num") == 1) \
                .drop("_row_num")

            removed = total_count - deduped_df.count()
            report.add_result(
                "duplicate_check",
                "WARN",
                f"Removed {removed} duplicate records",
                removed
            )
            return deduped_df, report

        else:  # report
            report.add_result("duplicate_check", "WARN", message, duplicate_count)

    else:
        report.add_result(
            "duplicate_check",
            "PASS",
            "No duplicate records found",
            0
        )

    return df, report


def validate_value_ranges(
    df: DataFrame,
    range_rules: Dict[str, Dict[str, Any]]
) -> Tuple[DataFrame, ValidationReport]:
    """
    Validate that field values are within expected ranges

    Args:
        df: Spark DataFrame to validate
        range_rules: Dictionary of field rules:
            {
                "amount": {"min": -1000000, "max": 1000000},
                "currency": {"values": ["USD", "EUR", "GBP"]},
            }

    Returns:
        Tuple of (valid_df, validation_report)
        valid_df contains only rows passing all range checks

    Example:
        >>> valid_df, report = validate_value_ranges(
        ...     df,
        ...     range_rules={
        ...         "amount": {"min": -1000000, "max": 1000000},
        ...         "transaction_status": {"values": ["completed", "pending", "failed"]}
        ...     }
        ... )
    """
    report = ValidationReport(df_name=df.schema.simpleString())
    report.total_records = df.count()
    invalid_filter = None

    for field_name, rules in range_rules.items():
        if field_name not in [f.name for f in df.schema.fields]:
            report.add_result(
                f"range_{field_name}",
                "WARN",
                f"Field '{field_name}' not found in DataFrame"
            )
            continue

        # Numeric range validation
        if "min" in rules or "max" in rules:
            invalid_condition = F.lit(False)

            if "min" in rules:
                invalid_condition = invalid_condition | (
                    F.col(field_name).isNotNull() & (F.col(field_name) < rules["min"])
                )

            if "max" in rules:
                invalid_condition = invalid_condition | (
                    F.col(field_name).isNotNull() & (F.col(field_name) > rules["max"])
                )

            invalid_count = df.filter(invalid_condition).count()

            if invalid_count > 0:
                report.add_result(
                    f"range_{field_name}",
                    "WARN",
                    f"{invalid_count} records out of range [{rules.get('min', '-inf')}, {rules.get('max', 'inf')}]",
                    invalid_count
                )

                if invalid_filter is None:
                    invalid_filter = invalid_condition
                else:
                    invalid_filter = invalid_filter | invalid_condition
            else:
                report.add_result(
                    f"range_{field_name}",
                    "PASS",
                    f"All values within range",
                    0
                )

        # Allowed values validation
        if "values" in rules:
            invalid_condition = (
                F.col(field_name).isNotNull() &
                ~F.col(field_name).isin(rules["values"])
            )
            invalid_count = df.filter(invalid_condition).count()

            if invalid_count > 0:
                report.add_result(
                    f"values_{field_name}",
                    "WARN",
                    f"{invalid_count} records with invalid values (allowed: {rules['values']})",
                    invalid_count
                )
            else:
                report.add_result(
                    f"values_{field_name}",
                    "PASS",
                    f"All values are valid",
                    0
                )

    # Filter out invalid records
    if invalid_filter is not None:
        valid_df = df.filter(~invalid_filter)
        removed = df.count() - valid_df.count()
        print(f"Removed {removed} records failing range validation")
        return valid_df, report

    return df, report


def run_all_validations(
    df: DataFrame,
    required_fields: List[str],
    key_fields: List[str],
    range_rules: Optional[Dict] = None,
    raise_on_error: bool = True
) -> Tuple[DataFrame, Dict[str, Any]]:
    """
    Run complete validation suite on DataFrame

    Args:
        df: Spark DataFrame to validate
        required_fields: Fields that cannot be null
        key_fields: Fields that define unique records
        range_rules: Optional value range rules
        raise_on_error: If True, raise exception on validation failure

    Returns:
        Tuple of (validated_df, combined_report)

    Example:
        >>> clean_df, report = run_all_validations(
        ...     df,
        ...     required_fields=["transaction_id", "user_id", "amount"],
        ...     key_fields=["transaction_id"],
        ...     range_rules={"amount": {"min": -1000000, "max": 1000000}},
        ...     raise_on_error=True
        ... )
    """
    print("\nStarting data validation...")
    all_reports = {}

    # Check nulls
    print("1. Checking for null values...")
    df, null_report = check_nulls(df, required_fields, raise_on_critical=raise_on_error)
    all_reports["nulls"] = null_report.to_dict()

    # Check duplicates
    print("2. Checking for duplicates...")
    df, dup_report = check_duplicates(df, key_fields, action="remove")
    all_reports["duplicates"] = dup_report.to_dict()

    # Check ranges
    if range_rules:
        print("3. Validating value ranges...")
        df, range_report = validate_value_ranges(df, range_rules)
        all_reports["ranges"] = range_report.to_dict()

    # Summary
    total_errors = sum(r.get("error_count", 0) for r in all_reports.values())
    print(f"\nValidation complete: {total_errors} errors found")

    if raise_on_error and total_errors > 0:
        raise ValueError(f"Data validation failed with {total_errors} errors")

    return df, all_reports
