#!/usr/bin/env python3
"""
CSV to PostgreSQL Staging Ingestion Job
Reads CSV files from GCS/local, validates schema, and loads to PostgreSQL staging table

Usage:
    spark-submit spark_jobs/ingestion/csv_to_staging.py \
        --source-file /app/data/raw/transactions_2026-02-09.csv \
        --postgres-host postgres \
        --postgres-db pipeline \
        --batch-id batch_20260209_001

Or with GCS:
    spark-submit spark_jobs/ingestion/csv_to_staging.py \
        --source-file gs://PROJECT_ID-raw-data/transactions/2026/02/09/transactions_2026-02-09.csv \
        --batch-id batch_20260209_001
"""

import os
import sys
import uuid
import argparse
import json
from datetime import datetime
from pathlib import Path

# Add parent directory to path for local imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType,
    TimestampType, DoubleType
)


# Expected CSV schema
CSV_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("amount", DecimalType(18, 2), False),
    StructField("currency", StringType(), True),
    StructField("transaction_timestamp", TimestampType(), False),
    StructField("merchant_id", StringType(), True),
    StructField("merchant_name", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("transaction_status", StringType(), True),
    StructField("country_code", StringType(), True),
    StructField("balance_before", DecimalType(18, 2), True),
    StructField("balance_after", DecimalType(18, 2), True),
])

# Required fields for validation
REQUIRED_FIELDS = ["transaction_id", "user_id", "amount", "transaction_timestamp"]

# Valid enumerated values
VALID_CURRENCIES = ["USD", "EUR", "GBP", "JPY", "CAD", "AUD", "CHF", "CNY"]
VALID_STATUSES = ["completed", "pending", "failed", "cancelled"]
VALID_TYPES = ["purchase", "refund", "transfer", "withdrawal", "deposit", "payment"]
VALID_CATEGORIES = ["retail", "dining", "travel", "entertainment", "healthcare", "utilities", "financial", "other"]


def get_spark_session(app_name: str = "csv-to-staging") -> SparkSession:
    """Create Spark session for ingestion"""
    master = os.getenv('SPARK_MASTER', 'local[*]')

    spark = SparkSession.builder \
        .appName(app_name) \
        .master(master) \
        .config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0') \
        .getOrCreate()

    spark.sparkContext.setLogLevel(os.getenv('LOG_LEVEL', 'WARN'))
    return spark


def read_csv_file(spark: SparkSession, source_file: str) -> DataFrame:
    """
    Read CSV file with explicit schema

    Args:
        spark: SparkSession instance
        source_file: Path to CSV file (local or GCS)

    Returns:
        DataFrame with CSV data
    """
    print(f"Reading CSV file: {source_file}")

    df = spark.read \
        .format("csv") \
        .option("header", "true") \
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss") \
        .option("mode", "PERMISSIVE") \
        .option("columnNameOfCorruptRecord", "_corrupt_record") \
        .schema(CSV_SCHEMA) \
        .load(source_file)

    count = df.count()
    print(f"Read {count} rows from {source_file}")

    return df


def validate_data(df: DataFrame, batch_id: str) -> tuple:
    """
    Validate DataFrame against schema and business rules

    Args:
        df: Input DataFrame
        batch_id: Processing batch identifier

    Returns:
        Tuple of (valid_df, invalid_df, validation_stats)
    """
    print("Validating data...")
    total_count = df.count()

    # Track validation errors per record
    df_with_validation = df.withColumn("_validation_errors", F.array())

    # Check required fields
    for field in REQUIRED_FIELDS:
        null_check = F.when(
            F.col(field).isNull(),
            F.array(F.lit(f"NULL_{field.upper()}"))
        ).otherwise(F.array())

        df_with_validation = df_with_validation.withColumn(
            "_validation_errors",
            F.array_union(F.col("_validation_errors"), null_check)
        )

    # Check amount range
    amount_check = F.when(
        F.col("amount").isNotNull() & (
            (F.col("amount") < -1000000) | (F.col("amount") > 1000000)
        ),
        F.array(F.lit("AMOUNT_OUT_OF_RANGE"))
    ).otherwise(F.array())

    df_with_validation = df_with_validation.withColumn(
        "_validation_errors",
        F.array_union(F.col("_validation_errors"), amount_check)
    )

    # Check currency values (warning only)
    currency_check = F.when(
        F.col("currency").isNotNull() & ~F.col("currency").isin(VALID_CURRENCIES),
        F.array(F.lit("INVALID_CURRENCY"))
    ).otherwise(F.array())

    df_with_validation = df_with_validation.withColumn(
        "_validation_errors",
        F.array_union(F.col("_validation_errors"), currency_check)
    )

    # Split into valid and invalid
    valid_df = df_with_validation.filter(F.size(F.col("_validation_errors")) == 0)
    invalid_df = df_with_validation.filter(F.size(F.col("_validation_errors")) > 0)

    valid_count = valid_df.count()
    invalid_count = invalid_df.count()

    # Calculate validation stats
    validation_stats = {
        "total_records": total_count,
        "valid_records": valid_count,
        "invalid_records": invalid_count,
        "validation_rate": valid_count / total_count if total_count > 0 else 0.0
    }

    print(f"Validation results:")
    print(f"  Total:   {total_count:,}")
    print(f"  Valid:   {valid_count:,} ({validation_stats['validation_rate']:.1%})")
    print(f"  Invalid: {invalid_count:,}")

    # Check error threshold (5% tolerance)
    error_rate = invalid_count / total_count if total_count > 0 else 0.0
    if error_rate > 0.05:
        print(f"WARNING: Error rate {error_rate:.1%} exceeds 5% threshold")

    # Clean up validation column from valid records
    valid_df = valid_df.drop("_validation_errors")

    return valid_df, invalid_df, validation_stats


def write_to_postgres(
    df: DataFrame,
    host: str,
    port: str,
    database: str,
    user: str,
    password: str,
    table: str,
    source_file: str,
    batch_id: str
) -> int:
    """
    Write DataFrame to PostgreSQL table with additional metadata columns

    Args:
        df: DataFrame to write
        host, port, database, user, password: PostgreSQL connection details
        table: Target table name
        source_file: Source file path for metadata
        batch_id: Processing batch identifier

    Returns:
        Number of rows written
    """
    print(f"Writing to PostgreSQL: {host}/{database}.{table}")

    # Add metadata columns
    df_with_metadata = df \
        .withColumn("source_file", F.lit(source_file)) \
        .withColumn("load_timestamp", F.current_timestamp())

    record_count = df_with_metadata.count()

    # JDBC URL for PostgreSQL
    jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"

    # Connection properties
    connection_props = {
        "user": user,
        "password": password,
        "driver": "org.postgresql.Driver",
    }

    # Write to PostgreSQL
    df_with_metadata.write \
        .jdbc(
            url=jdbc_url,
            table=table,
            mode="append",
            properties=connection_props
        )

    print(f"Successfully wrote {record_count:,} rows to {table}")
    return record_count


def write_error_report(
    invalid_df: DataFrame,
    output_path: str,
    batch_id: str
) -> None:
    """
    Write validation errors to JSON error report

    Args:
        invalid_df: DataFrame with invalid records
        output_path: Path to write error report
        batch_id: Processing batch identifier
    """
    if invalid_df.count() == 0:
        return

    print(f"Writing error report to {output_path}")

    # Write error records as JSON
    error_df = invalid_df.select(
        F.col("transaction_id"),
        F.col("user_id"),
        F.col("_validation_errors").alias("errors"),
    )

    error_path = f"{output_path}/validation_errors_{batch_id}"
    error_df.coalesce(1).write.mode("overwrite").json(error_path)

    print(f"Error report written to {error_path}")


def update_ingestion_metadata(
    spark: SparkSession,
    batch_id: str,
    source_file: str,
    records_loaded: int,
    records_failed: int,
    start_time: datetime,
    end_time: datetime,
    status: str,
    error_message: str,
    host: str,
    port: str,
    database: str,
    user: str,
    password: str
) -> None:
    """
    Update ingestion metadata table with batch processing results
    """
    print(f"Updating ingestion metadata for batch: {batch_id}")

    # Create metadata record
    metadata = [(
        batch_id,
        source_file,
        records_loaded,
        records_failed,
        start_time,
        end_time,
        status,
        error_message
    )]

    metadata_df = spark.createDataFrame(
        metadata,
        ["batch_id", "source_file", "records_loaded", "records_failed",
         "load_start_timestamp", "load_end_timestamp", "status", "error_message"]
    )

    jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"
    connection_props = {
        "user": user,
        "password": password,
        "driver": "org.postgresql.Driver",
    }

    # Use overwrite with WHERE condition instead (simpler for staging)
    # In production, this should use UPSERT logic
    metadata_df.write \
        .jdbc(
            url=jdbc_url,
            table="ingestion_metadata",
            mode="append",
            properties=connection_props
        )

    print(f"Ingestion metadata updated: {status}")


def is_file_already_processed(
    source_file: str,
    host: str,
    port: str,
    database: str,
    user: str,
    password: str,
) -> bool:
    """
    Check whether source_file has already been successfully ingested.
    Queries the ingestion_metadata table; returns True if a 'completed'
    record exists for this file, allowing the caller to skip re-processing.

    T128: Skip already-processed files to support idempotent incremental runs.
    """
    import psycopg2
    try:
        conn = psycopg2.connect(
            host=host, port=int(port), dbname=database,
            user=user, password=password,
            connect_timeout=5,
        )
        cur = conn.cursor()
        cur.execute(
            "SELECT COUNT(*) FROM ingestion_metadata "
            "WHERE source_file = %s AND status = 'completed'",
            (source_file,),
        )
        count = cur.fetchone()[0]
        cur.close()
        conn.close()
        return count > 0
    except Exception as exc:
        # If the metadata table doesn't exist yet or connection fails,
        # treat as not-yet-processed so the file is ingested normally.
        print(f"Warning: could not check ingestion_metadata ({exc}); proceeding with ingestion")
        return False


def main():
    """Main entry point for CSV to staging ingestion job"""
    parser = argparse.ArgumentParser(
        description="Ingest CSV transactions to PostgreSQL staging"
    )
    parser.add_argument(
        "--source-file",
        required=True,
        help="Path to CSV file (local or gs://bucket/path)"
    )
    parser.add_argument(
        "--postgres-host",
        default=os.getenv("POSTGRES_HOST", "postgres"),
        help="PostgreSQL host"
    )
    parser.add_argument(
        "--postgres-port",
        default=os.getenv("POSTGRES_PORT", "5432"),
        help="PostgreSQL port"
    )
    parser.add_argument(
        "--postgres-db",
        default=os.getenv("POSTGRES_DB", "pipeline"),
        help="PostgreSQL database name"
    )
    parser.add_argument(
        "--postgres-user",
        default=os.getenv("POSTGRES_USER", "pipeline"),
        help="PostgreSQL user"
    )
    parser.add_argument(
        "--postgres-password",
        default=os.getenv("POSTGRES_PASSWORD", "pipeline_dev_password"),
        help="PostgreSQL password"
    )
    parser.add_argument(
        "--batch-id",
        default=f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{str(uuid.uuid4())[:8]}",
        help="Processing batch identifier"
    )
    parser.add_argument(
        "--error-output",
        default="/app/data/validation/errors",
        help="Path for error report output"
    )
    parser.add_argument(
        "--staging-table",
        default="raw_transactions_staging",
        help="Target PostgreSQL staging table"
    )
    parser.add_argument(
        "--skip-if-processed",
        action="store_true",
        default=False,
        help="Skip file if it was already successfully ingested (checks ingestion_metadata table)"
    )

    args = parser.parse_args()

    start_time = datetime.now()
    print(f"\n{'=' * 60}")
    print(f"CSV to Staging Ingestion Job")
    print(f"{'=' * 60}")
    print(f"Batch ID: {args.batch_id}")
    print(f"Source File: {args.source_file}")
    print(f"Target: {args.postgres_host}/{args.postgres_db}.{args.staging_table}")
    print(f"Start Time: {start_time.isoformat()}")
    print(f"{'=' * 60}\n")

    # T128: Skip already-processed files for idempotent incremental runs
    if args.skip_if_processed:
        if is_file_already_processed(
            source_file=args.source_file,
            host=args.postgres_host,
            port=args.postgres_port,
            database=args.postgres_db,
            user=args.postgres_user,
            password=args.postgres_password,
        ):
            print(f"SKIP: '{args.source_file}' was already successfully ingested. Exiting.")
            return

    spark = None
    records_loaded = 0
    records_failed = 0
    status = "started"
    error_message = None

    try:
        # Initialize Spark
        spark = get_spark_session(f"csv-to-staging-{args.batch_id}")

        # Read CSV file
        df = read_csv_file(spark, args.source_file)

        # Validate data
        valid_df, invalid_df, validation_stats = validate_data(df, args.batch_id)

        records_failed = validation_stats["invalid_records"]

        # Write valid records to PostgreSQL
        if valid_df.count() > 0:
            records_loaded = write_to_postgres(
                df=valid_df,
                host=args.postgres_host,
                port=args.postgres_port,
                database=args.postgres_db,
                user=args.postgres_user,
                password=args.postgres_password,
                table=args.staging_table,
                source_file=args.source_file,
                batch_id=args.batch_id
            )
        else:
            print("No valid records to write")

        # Write error report if there are invalid records
        if records_failed > 0:
            write_error_report(invalid_df, args.error_output, args.batch_id)

        # Check error threshold
        error_rate = records_failed / validation_stats["total_records"] if validation_stats["total_records"] > 0 else 0
        if error_rate > 0.05:
            print(f"WARNING: Error rate {error_rate:.1%} exceeds 5% threshold")

        status = "completed"

    except Exception as e:
        status = "failed"
        error_message = str(e)
        print(f"\nERROR: {error_message}")
        raise

    finally:
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()

        print(f"\n{'=' * 60}")
        print(f"Ingestion Job Summary")
        print(f"{'=' * 60}")
        print(f"Status:          {status}")
        print(f"Records Loaded:  {records_loaded:,}")
        print(f"Records Failed:  {records_failed:,}")
        print(f"Duration:        {duration:.2f} seconds")
        print(f"End Time:        {end_time.isoformat()}")
        print(f"{'=' * 60}\n")

        # Update metadata table
        if spark:
            try:
                update_ingestion_metadata(
                    spark=spark,
                    batch_id=args.batch_id,
                    source_file=args.source_file,
                    records_loaded=records_loaded,
                    records_failed=records_failed,
                    start_time=start_time,
                    end_time=end_time,
                    status=status,
                    error_message=error_message,
                    host=args.postgres_host,
                    port=args.postgres_port,
                    database=args.postgres_db,
                    user=args.postgres_user,
                    password=args.postgres_password
                )
            except Exception as e:
                print(f"Warning: Failed to update metadata: {e}")

            spark.stop()

    if status == "failed":
        sys.exit(1)


if __name__ == "__main__":
    main()
