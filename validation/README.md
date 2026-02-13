# Data Validation Framework

This directory contains the data validation framework for the Financial Transaction Pipeline. The validation framework ensures data quality at ingestion time by validating CSV files against defined schemas and business rules.

## Components

### CSV Validator (`csv_validator.py`)

Validates CSV transaction files against schema definitions.

**Features**:
- Field-level validation (type, format, constraints)
- Cross-field validation (balance consistency, business rules)
- Detailed error and warning reporting
- Field statistics and quality metrics
- JSON report generation

**Usage**:

```bash
# Validate a CSV file
python validation/csv_validator.py data/raw/transactions.csv

# Specify custom schema
python validation/csv_validator.py data/raw/transactions.csv \
  --schema config/validation_schema.yaml

# Save report to specific location
python validation/csv_validator.py data/raw/transactions.csv \
  --output data/validation/my_report.json
```

**Programmatic Usage**:

```python
from validation import CSVValidator

# Initialize validator
validator = CSVValidator("config/validation_schema.yaml")

# Validate file
report = validator.validate_file("data/raw/transactions.csv")

# Check results
print(f"Success rate: {report.success_rate}%")
print(f"Errors: {report.error_count}")
print(f"Warnings: {report.warning_count}")

# Generate report
validator.generate_report(report, "validation_report.json")
```

## Validation Schema

The validation schema (`config/validation_schema.yaml`) defines:

1. **Field Definitions**: Type, constraints, and rules for each field
2. **Cross-Field Rules**: Rules that validate relationships between fields
3. **Aggregation Rules**: Rules for dataset-level validation
4. **Quality Metrics**: Thresholds for data quality assessment

### Field Constraints

Supported constraints:
- `pattern`: Regular expression pattern
- `min_length`, `max_length`, `length`: String length constraints
- `minimum`, `maximum`: Numeric range constraints
- `enum`: List of allowed values
- `min_date`, `max_date`: Date range constraints

### Cross-Field Rules

Examples:
- **Balance Consistency**: `balance_after == balance_before + amount`
- **Future Timestamp**: Transaction timestamp not in future
- **Merchant Required**: Merchant ID required for purchase transactions

### Severity Levels

- **error**: Validation failure, record marked as invalid
- **warning**: Data quality issue, record still valid but flagged

## Validation Report

The validation report includes:

```json
{
  "file_path": "data/raw/transactions.csv",
  "validation_timestamp": "2026-02-09T10:30:00",
  "summary": {
    "total_records": 1000,
    "valid_records": 950,
    "invalid_records": 50,
    "success_rate": 95.0,
    "error_rate": 5.0,
    "error_count": 75,
    "warning_count": 20
  },
  "errors": [
    {
      "row": 10,
      "transaction_id": "TXN_00000009",
      "errors": [
        "Field 'amount' exceeds maximum (1000000)"
      ]
    }
  ],
  "warnings": [
    {
      "row": 15,
      "transaction_id": "TXN_00000014",
      "warnings": [
        "Balance inconsistency: balance_before + amount != balance_after"
      ]
    }
  ],
  "field_statistics": {
    "transaction_id": {
      "null_count": 0,
      "null_rate": 0.0,
      "error_count": 0,
      "error_rate": 0.0
    },
    "amount": {
      "null_count": 5,
      "null_rate": 0.005,
      "error_count": 10,
      "error_rate": 0.01
    }
  }
}
```

## Integration with Pipeline

The validation framework is integrated into the pipeline at multiple stages:

1. **Ingestion Stage** (PostgreSQL staging):
   - Validate CSV before loading to staging table
   - Quarantine invalid records

2. **Spark Processing**:
   - Re-validate data after transformations
   - Check data quality thresholds

3. **dbt Tests**:
   - Additional validation in transformation layer
   - Business logic validation

## Error Handling

The validation framework supports different error handling strategies:

- **quarantine**: Move invalid records to error table/file
- **reject**: Reject entire batch if errors exceed threshold
- **log**: Log errors but continue processing

Configure in `config/validation_schema.yaml`:

```yaml
error_handling:
  on_validation_error: "quarantine"
  error_output_path: "/app/data/validation/errors"
  error_log_format: "json"
```

## Quality Metrics

The framework tracks these quality dimensions:

1. **Completeness**: Required fields present
2. **Validity**: Values in valid ranges and formats
3. **Consistency**: Cross-field rules satisfied
4. **Uniqueness**: Primary keys unique, duplicates controlled

Thresholds are configurable per metric.

## Testing

Run validation tests:

```bash
# Unit tests
pytest tests/test_validation.py

# Integration tests with sample data
python validation/csv_validator.py data/raw/transactions_test.csv
```

## Best Practices

1. **Run validation at ingestion**: Catch data quality issues early
2. **Set appropriate thresholds**: Balance strictness with data reality
3. **Review warnings regularly**: Address systemic data quality issues
4. **Archive validation reports**: Track data quality over time
5. **Update schema as needed**: Evolve validation rules with data requirements
