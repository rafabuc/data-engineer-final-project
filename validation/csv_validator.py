#!/usr/bin/env python3
"""
CSV Validator for Transaction Data
Validates CSV files against schema and data quality rules
"""

import csv
import json
import yaml
import re
from pathlib import Path
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Dict, List, Any, Tuple, Optional
from dataclasses import dataclass, field


@dataclass
class ValidationResult:
    """Stores validation results for a field or record"""
    is_valid: bool
    errors: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)


@dataclass
class ValidationReport:
    """Complete validation report for a CSV file"""
    file_path: str
    total_records: int = 0
    valid_records: int = 0
    invalid_records: int = 0
    error_count: int = 0
    warning_count: int = 0
    errors: List[Dict[str, Any]] = field(default_factory=list)
    warnings: List[Dict[str, Any]] = field(default_factory=list)
    field_statistics: Dict[str, Any] = field(default_factory=dict)
    validation_timestamp: str = field(default_factory=lambda: datetime.now().isoformat())

    @property
    def success_rate(self) -> float:
        """Calculate validation success rate"""
        if self.total_records == 0:
            return 0.0
        return self.valid_records / self.total_records * 100

    @property
    def error_rate(self) -> float:
        """Calculate error rate"""
        if self.total_records == 0:
            return 0.0
        return self.invalid_records / self.total_records * 100


class CSVValidator:
    """Validates CSV files against schema definitions"""

    def __init__(self, schema_path: str):
        """
        Initialize validator with schema file

        Args:
            schema_path: Path to YAML schema file
        """
        self.schema = self._load_schema(schema_path)
        self.fields = self.schema.get("fields", {})
        self.cross_field_rules = self.schema.get("cross_field_rules", [])
        self.aggregation_rules = self.schema.get("aggregation_rules", [])

    def _load_schema(self, schema_path: str) -> Dict[str, Any]:
        """Load validation schema from YAML file"""
        with open(schema_path, 'r') as f:
            return yaml.safe_load(f)

    def _validate_type(self, value: str, field_type: str) -> Tuple[bool, Any]:
        """
        Validate and convert value to expected type

        Returns:
            (is_valid, converted_value)
        """
        if not value or value.strip() == "":
            return True, None

        try:
            if field_type == "string":
                return True, str(value)

            elif field_type == "decimal":
                decimal_value = Decimal(value)
                return True, decimal_value

            elif field_type == "integer":
                int_value = int(value)
                return True, int_value

            elif field_type == "timestamp":
                # Try common timestamp formats
                for fmt in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%Y-%m-%dT%H:%M:%S"]:
                    try:
                        dt = datetime.strptime(value, fmt)
                        return True, dt
                    except ValueError:
                        continue
                return False, None

            else:
                return True, value

        except (ValueError, InvalidOperation):
            return False, None

    def _validate_field(
        self,
        field_name: str,
        value: str,
        field_config: Dict[str, Any]
    ) -> ValidationResult:
        """Validate a single field value against its configuration"""
        result = ValidationResult(is_valid=True)

        # Check required
        if field_config.get("required", False):
            if not value or value.strip() == "":
                result.is_valid = False
                result.errors.append(f"Field '{field_name}' is required")
                return result

        # Check nullable
        if not field_config.get("nullable", True):
            if not value or value.strip() == "":
                result.is_valid = False
                result.errors.append(f"Field '{field_name}' cannot be null")
                return result

        # If value is empty and field is optional/nullable, skip further validation
        if not value or value.strip() == "":
            return result

        # Validate type
        field_type = field_config.get("type", "string")
        is_valid_type, converted_value = self._validate_type(value, field_type)

        if not is_valid_type:
            result.is_valid = False
            result.errors.append(
                f"Field '{field_name}' has invalid type. Expected {field_type}, got '{value}'"
            )
            return result

        # Validate constraints
        constraints = field_config.get("constraints", {})

        # Pattern validation (for strings)
        if "pattern" in constraints and converted_value is not None:
            pattern = constraints["pattern"]
            if not re.match(pattern, str(value)):
                result.is_valid = False
                result.errors.append(
                    f"Field '{field_name}' does not match pattern {pattern}"
                )

        # Length validation
        if "min_length" in constraints and len(str(value)) < constraints["min_length"]:
            result.is_valid = False
            result.errors.append(
                f"Field '{field_name}' is too short (min: {constraints['min_length']})"
            )

        if "max_length" in constraints and len(str(value)) > constraints["max_length"]:
            result.is_valid = False
            result.errors.append(
                f"Field '{field_name}' is too long (max: {constraints['max_length']})"
            )

        if "length" in constraints and len(str(value)) != constraints["length"]:
            result.is_valid = False
            result.errors.append(
                f"Field '{field_name}' must be exactly {constraints['length']} characters"
            )

        # Numeric range validation
        if field_type in ["decimal", "integer"] and converted_value is not None:
            if "minimum" in constraints and converted_value < Decimal(str(constraints["minimum"])):
                result.is_valid = False
                result.errors.append(
                    f"Field '{field_name}' is below minimum ({constraints['minimum']})"
                )

            if "maximum" in constraints and converted_value > Decimal(str(constraints["maximum"])):
                result.is_valid = False
                result.errors.append(
                    f"Field '{field_name}' exceeds maximum ({constraints['maximum']})"
                )

        # Enum validation
        if "enum" in constraints and str(value) not in constraints["enum"]:
            result.is_valid = False
            result.errors.append(
                f"Field '{field_name}' has invalid value. "
                f"Must be one of: {', '.join(constraints['enum'])}"
            )

        # Date range validation
        if field_type == "timestamp" and converted_value is not None:
            if "min_date" in constraints:
                min_date = datetime.strptime(constraints["min_date"], "%Y-%m-%d %H:%M:%S")
                if converted_value < min_date:
                    result.is_valid = False
                    result.errors.append(
                        f"Field '{field_name}' is before minimum date ({constraints['min_date']})"
                    )

            if "max_date" in constraints:
                max_date = datetime.strptime(constraints["max_date"], "%Y-%m-%d %H:%M:%S")
                if converted_value > max_date:
                    result.is_valid = False
                    result.errors.append(
                        f"Field '{field_name}' is after maximum date ({constraints['max_date']})"
                    )

        return result

    def _validate_cross_fields(
        self,
        record: Dict[str, str],
        row_num: int
    ) -> ValidationResult:
        """Validate cross-field rules"""
        result = ValidationResult(is_valid=True)

        for rule in self.cross_field_rules:
            rule_name = rule.get("name", "unknown")
            severity = rule.get("severity", "error")

            # Balance consistency check
            if rule_name == "balance_consistency":
                try:
                    balance_before = Decimal(record.get("balance_before", "0"))
                    balance_after = Decimal(record.get("balance_after", "0"))
                    amount = Decimal(record.get("amount", "0"))
                    tolerance = Decimal(str(rule.get("tolerance", 0.01)))

                    expected_balance = balance_before + amount
                    difference = abs(balance_after - expected_balance)

                    if difference > tolerance:
                        message = (
                            f"Balance inconsistency: "
                            f"balance_before ({balance_before}) + amount ({amount}) "
                            f"!= balance_after ({balance_after})"
                        )
                        if severity == "error":
                            result.is_valid = False
                            result.errors.append(message)
                        else:
                            result.warnings.append(message)

                except (ValueError, InvalidOperation, KeyError):
                    pass  # Skip if values are missing or invalid

            # Future timestamp check
            elif rule_name == "future_timestamp":
                try:
                    timestamp_str = record.get("transaction_timestamp", "")
                    timestamp = datetime.strptime(timestamp_str, "%Y-%m-%d %H:%M:%S")

                    if timestamp > datetime.now():
                        message = "Transaction timestamp is in the future"
                        if severity == "error":
                            result.is_valid = False
                            result.errors.append(message)
                        else:
                            result.warnings.append(message)

                except (ValueError, KeyError):
                    pass

        return result

    def validate_file(self, csv_path: str) -> ValidationReport:
        """
        Validate entire CSV file

        Args:
            csv_path: Path to CSV file

        Returns:
            ValidationReport with results
        """
        report = ValidationReport(file_path=csv_path)
        field_stats = {field: {"null_count": 0, "error_count": 0} for field in self.fields}

        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            headers = reader.fieldnames

            # Validate headers
            missing_fields = set(self.fields.keys()) - set(headers)
            if missing_fields:
                report.errors.append({
                    "row": 0,
                    "type": "missing_fields",
                    "message": f"Missing required fields: {', '.join(missing_fields)}"
                })

            # Validate each row
            for row_num, record in enumerate(reader, start=2):  # Start at 2 (header is row 1)
                report.total_records += 1
                row_valid = True
                row_errors = []
                row_warnings = []

                # Validate each field
                for field_name, field_config in self.fields.items():
                    value = record.get(field_name, "")

                    # Track null values
                    if not value or value.strip() == "":
                        field_stats[field_name]["null_count"] += 1

                    # Validate field
                    field_result = self._validate_field(field_name, value, field_config)

                    if not field_result.is_valid:
                        row_valid = False
                        field_stats[field_name]["error_count"] += 1
                        row_errors.extend(field_result.errors)

                    row_warnings.extend(field_result.warnings)

                # Validate cross-field rules
                cross_field_result = self._validate_cross_fields(record, row_num)
                if not cross_field_result.is_valid:
                    row_valid = False
                    row_errors.extend(cross_field_result.errors)

                row_warnings.extend(cross_field_result.warnings)

                # Record errors and warnings
                if row_errors:
                    report.error_count += len(row_errors)
                    report.errors.append({
                        "row": row_num,
                        "transaction_id": record.get("transaction_id", "unknown"),
                        "errors": row_errors
                    })

                if row_warnings:
                    report.warning_count += len(row_warnings)
                    report.warnings.append({
                        "row": row_num,
                        "transaction_id": record.get("transaction_id", "unknown"),
                        "warnings": row_warnings
                    })

                # Update counts
                if row_valid:
                    report.valid_records += 1
                else:
                    report.invalid_records += 1

        # Calculate field statistics
        for field_name, stats in field_stats.items():
            report.field_statistics[field_name] = {
                "null_count": stats["null_count"],
                "null_rate": stats["null_count"] / report.total_records if report.total_records > 0 else 0,
                "error_count": stats["error_count"],
                "error_rate": stats["error_count"] / report.total_records if report.total_records > 0 else 0
            }

        return report

    def generate_report(self, report: ValidationReport, output_path: Optional[str] = None) -> str:
        """
        Generate validation report in JSON format

        Args:
            report: ValidationReport object
            output_path: Optional path to save report

        Returns:
            JSON string of report
        """
        report_dict = {
            "file_path": report.file_path,
            "validation_timestamp": report.validation_timestamp,
            "summary": {
                "total_records": report.total_records,
                "valid_records": report.valid_records,
                "invalid_records": report.invalid_records,
                "success_rate": round(report.success_rate, 2),
                "error_rate": round(report.error_rate, 2),
                "error_count": report.error_count,
                "warning_count": report.warning_count
            },
            "errors": report.errors[:100],  # Limit to first 100 errors
            "warnings": report.warnings[:100],  # Limit to first 100 warnings
            "field_statistics": report.field_statistics
        }

        report_json = json.dumps(report_dict, indent=2)

        if output_path:
            Path(output_path).parent.mkdir(parents=True, exist_ok=True)
            with open(output_path, 'w') as f:
                f.write(report_json)

        return report_json


def main():
    """CLI entry point"""
    import argparse

    parser = argparse.ArgumentParser(description="Validate CSV transaction file")
    parser.add_argument("csv_file", help="Path to CSV file to validate")
    parser.add_argument(
        "--schema",
        default="config/validation_schema.yaml",
        help="Path to validation schema (default: config/validation_schema.yaml)"
    )
    parser.add_argument(
        "--output",
        help="Path to save validation report (JSON)"
    )

    args = parser.parse_args()

    # Validate file
    print(f"Validating {args.csv_file}...")
    validator = CSVValidator(args.schema)
    report = validator.validate_file(args.csv_file)

    # Generate report
    output_path = args.output or f"data/validation/validation_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    validator.generate_report(report, output_path)

    # Print summary
    print("\n" + "=" * 60)
    print("VALIDATION REPORT")
    print("=" * 60)
    print(f"File: {report.file_path}")
    print(f"Total Records: {report.total_records}")
    print(f"Valid Records: {report.valid_records}")
    print(f"Invalid Records: {report.invalid_records}")
    print(f"Success Rate: {report.success_rate:.2f}%")
    print(f"Errors: {report.error_count}")
    print(f"Warnings: {report.warning_count}")
    print(f"\nReport saved to: {output_path}")
    print("=" * 60)

    # Exit with error code if validation failed
    if report.invalid_records > 0:
        return 1
    return 0


if __name__ == "__main__":
    exit(main())
