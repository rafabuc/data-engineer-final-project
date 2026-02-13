#!/usr/bin/env python3
"""
Data Cleaning Job: Bronze to Silver Layer
Reads raw transactions from BigQuery bronze layer, cleans, enriches, and writes to silver layer

Transformations applied:
- Deduplication using window functions
- Null handling with intelligent defaults
- Data type casting and validation
- String normalization (trim, uppercase country codes)
- Temporal enrichment (date, hour, day-of-week extraction)
- Currency conversion to USD
- Balance consistency calculation
- Data quality score computation

Usage:
    spark-submit \
        --jars /opt/spark/jars/spark-bigquery-with-dependencies_2.12-0.35.1.jar \
        spark_jobs/processing/data_cleaning.py \
        --source-table PROJECT.raw_layer.raw_transactions \
        --target-table PROJECT.clean_layer.clean_transactions \
        --project-id PROJECT \
        --processing-batch-id batch_20260209_001
"""

import os
import sys
import uuid
import argparse
from datetime import datetime
from decimal import Decimal
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType,
    TimestampType, DateType, IntegerType, BooleanType, DoubleType
)


# Currency exchange rates (fixed rates for MVP)
# In production, this should come from a real-time forex API
CURRENCY_RATES_TO_USD = {
    "USD": 1.0,
    "EUR": 1.10,
    "GBP": 1.30,
    "JPY": 0.0067,
    "CAD": 0.75,
    "AUD": 0.66,
    "CHF": 1.12,
    "CNY": 0.14,
    "MXN": 0.05,
    "BRL": 0.20,
}

# Default values for null handling
DEFAULT_CURRENCY = "USD"
DEFAULT_TRANSACTION_TYPE = "purchase"
DEFAULT_TRANSACTION_STATUS = "completed"
DEFAULT_COUNTRY_CODE = "US"
DEFAULT_MERCHANT_CATEGORY = "other"


def get_spark_session(app_name: str = "data-cleaning") -> SparkSession:
    """Create Spark session with BigQuery connector"""
    master = os.getenv('SPARK_MASTER', 'local[*]')
    gcp_project = os.getenv('GCP_PROJECT_ID', 'your-project-id')
    gcs_bucket = os.getenv('GCS_RAW_BUCKET', f'{gcp_project}-raw-data')

    spark = SparkSession.builder \
        .appName(app_name) \
        .master(master) \
        .config('temporaryGcsBucket', gcs_bucket) \
        .config('gcpProject', gcp_project) \
        .getOrCreate()

    spark.sparkContext.setLogLevel(os.getenv('LOG_LEVEL', 'WARN'))
    return spark


def read_bronze_data(
    spark: SparkSession,
    source_table: str,
    processing_date: str = None
) -> DataFrame:
    """
    Read data from BigQuery bronze layer

    Args:
        spark: SparkSession instance
        source_table: Fully qualified BigQuery table (project.dataset.table)
        processing_date: Optional date filter (YYYY-MM-DD) for incremental processing

    Returns:
        DataFrame with bronze data
    """
    print(f"Reading bronze data from: {source_table}")

    if processing_date:
        query = f"""
            SELECT *
            FROM `{source_table}`
            WHERE DATE(transaction_timestamp) = '{processing_date}'
        """
        df = spark.read \
            .format("bigquery") \
            .option("query", query) \
            .load()
    else:
        df = spark.read \
            .format("bigquery") \
            .option("table", source_table) \
            .load()

    count = df.count()
    print(f"Read {count:,} records from bronze layer")
    return df


def deduplicate_transactions(df: DataFrame) -> tuple:
    """
    Remove duplicate transactions using window functions

    Deduplication strategy:
    - Keep first occurrence by ingestion_timestamp
    - Partition by transaction_id

    Args:
        df: Input DataFrame

    Returns:
        Tuple of (deduplicated_df, duplicate_count)
    """
    print("Deduplicating transactions...")
    original_count = df.count()

    # Use window function to rank duplicates
    window = Window.partitionBy("transaction_id").orderBy(F.col("ingestion_timestamp").asc())

    deduped_df = df \
        .withColumn("_row_rank", F.row_number().over(window)) \
        .filter(F.col("_row_rank") == 1) \
        .drop("_row_rank")

    deduped_count = deduped_df.count()
    duplicate_count = original_count - deduped_count

    if duplicate_count > 0:
        print(f"Removed {duplicate_count:,} duplicate transactions")
    else:
        print("No duplicates found")

    return deduped_df, duplicate_count


def handle_nulls(df: DataFrame) -> DataFrame:
    """
    Apply intelligent null handling with sensible defaults

    Strategy:
    - Remove records with null critical fields (transaction_id, user_id, amount, timestamp)
    - Apply defaults for optional fields

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with nulls handled
    """
    print("Handling null values...")

    # Remove records with null critical fields
    critical_fields = ["transaction_id", "user_id", "amount", "transaction_timestamp"]

    # Build null filter
    null_filter = F.lit(False)
    for field in critical_fields:
        null_filter = null_filter | F.col(field).isNull()

    # Count records that will be removed
    removed_count = df.filter(null_filter).count()
    if removed_count > 0:
        print(f"Removing {removed_count:,} records with null critical fields")

    df_no_critical_nulls = df.filter(~null_filter)

    # Apply defaults for optional fields
    df_with_defaults = df_no_critical_nulls \
        .withColumn("currency",
                    F.coalesce(F.col("currency"), F.lit(DEFAULT_CURRENCY))) \
        .withColumn("transaction_type",
                    F.coalesce(F.col("transaction_type"), F.lit(DEFAULT_TRANSACTION_TYPE))) \
        .withColumn("transaction_status",
                    F.coalesce(F.col("transaction_status"), F.lit(DEFAULT_TRANSACTION_STATUS))) \
        .withColumn("country_code",
                    F.coalesce(F.col("country_code"), F.lit(DEFAULT_COUNTRY_CODE))) \
        .withColumn("merchant_category",
                    F.coalesce(F.col("merchant_category"), F.lit(DEFAULT_MERCHANT_CATEGORY)))

    final_count = df_with_defaults.count()
    print(f"Records after null handling: {final_count:,} (removed: {removed_count:,})")

    return df_with_defaults


def cast_and_normalize(df: DataFrame) -> DataFrame:
    """
    Cast data types and normalize string values

    Transformations:
    - amount to DECIMAL(18,2)
    - Trim whitespace from string fields
    - Uppercase country_code
    - Lowercase categorical fields
    - Cast timestamps properly

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with normalized data
    """
    print("Casting and normalizing data types...")

    return df \
        .withColumn("amount",
                    F.col("amount").cast(DecimalType(18, 2))) \
        .withColumn("balance_before",
                    F.when(F.col("balance_before").isNotNull(),
                           F.col("balance_before").cast(DecimalType(18, 2)))) \
        .withColumn("balance_after",
                    F.when(F.col("balance_after").isNotNull(),
                           F.col("balance_after").cast(DecimalType(18, 2)))) \
        .withColumn("transaction_id",
                    F.trim(F.col("transaction_id"))) \
        .withColumn("user_id",
                    F.trim(F.col("user_id"))) \
        .withColumn("merchant_id",
                    F.when(F.col("merchant_id").isNotNull(),
                           F.trim(F.col("merchant_id")))) \
        .withColumn("merchant_name",
                    F.when(F.col("merchant_name").isNotNull(),
                           F.trim(F.col("merchant_name")))) \
        .withColumn("country_code",
                    F.upper(F.col("country_code"))) \
        .withColumn("currency",
                    F.upper(F.col("currency"))) \
        .withColumn("transaction_type",
                    F.lower(F.col("transaction_type"))) \
        .withColumn("transaction_status",
                    F.lower(F.col("transaction_status"))) \
        .withColumn("merchant_category",
                    F.lower(F.col("merchant_category")))


def enrich_temporal_fields(df: DataFrame) -> DataFrame:
    """
    Enrich DataFrame with temporal features extracted from transaction_timestamp

    New fields added:
    - transaction_date: DATE portion
    - transaction_hour: Hour (0-23)
    - transaction_day_of_week: Day of week (1=Sunday, 7=Saturday in Spark)
    - is_weekend: Boolean flag
    - is_business_day: Boolean flag (Mon-Fri)

    Args:
        df: Input DataFrame with transaction_timestamp column

    Returns:
        DataFrame with temporal enrichment fields
    """
    print("Enriching temporal fields...")

    return df \
        .withColumn("transaction_date",
                    F.to_date(F.col("transaction_timestamp"))) \
        .withColumn("transaction_hour",
                    F.hour(F.col("transaction_timestamp"))) \
        .withColumn("transaction_day_of_week",
                    F.dayofweek(F.col("transaction_timestamp"))) \
        .withColumn("is_weekend",
                    # dayofweek: 1=Sunday, 7=Saturday
                    F.col("transaction_day_of_week").isin([1, 7]).cast(BooleanType())) \
        .withColumn("is_business_day",
                    # Business days: Monday (2) through Friday (6)
                    (~F.col("transaction_day_of_week").isin([1, 7])).cast(BooleanType()))


def calculate_balance_fields(df: DataFrame) -> DataFrame:
    """
    Calculate balance-related derived fields

    New fields:
    - balance_change: balance_after - balance_before
    - is_balance_consistent: Flag if balance_before + amount ≈ balance_after (within 1% tolerance)

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with balance fields
    """
    print("Calculating balance fields...")

    tolerance = 0.01  # 1% tolerance

    return df \
        .withColumn("balance_change",
                    F.when(
                        F.col("balance_before").isNotNull() & F.col("balance_after").isNotNull(),
                        F.col("balance_after") - F.col("balance_before")
                    ).otherwise(F.lit(None).cast(DecimalType(18, 2)))) \
        .withColumn("is_balance_consistent",
                    F.when(
                        F.col("balance_before").isNotNull() &
                        F.col("balance_after").isNotNull() &
                        F.col("amount").isNotNull(),
                        # Check if |expected - actual| / |expected| <= tolerance
                        F.abs(
                            F.col("balance_before") + F.col("amount") - F.col("balance_after")
                        ) <= F.abs(F.col("amount")) * tolerance
                    ).otherwise(F.lit(None).cast(BooleanType())))


def convert_currency_to_usd(df: DataFrame) -> DataFrame:
    """
    Convert transaction amounts to USD using fixed exchange rates

    New field: amount_usd - Amount in USD equivalent

    Args:
        df: Input DataFrame with amount and currency columns

    Returns:
        DataFrame with amount_usd column
    """
    print("Converting currencies to USD...")

    # Build currency conversion expression using CASE WHEN
    currency_expr = F.when(
        F.col("currency") == "USD", F.col("amount")
    ).when(
        F.col("currency") == "EUR", F.col("amount") * F.lit(CURRENCY_RATES_TO_USD["EUR"])
    ).when(
        F.col("currency") == "GBP", F.col("amount") * F.lit(CURRENCY_RATES_TO_USD["GBP"])
    ).when(
        F.col("currency") == "JPY", F.col("amount") * F.lit(CURRENCY_RATES_TO_USD["JPY"])
    ).when(
        F.col("currency") == "CAD", F.col("amount") * F.lit(CURRENCY_RATES_TO_USD["CAD"])
    ).when(
        F.col("currency") == "AUD", F.col("amount") * F.lit(CURRENCY_RATES_TO_USD["AUD"])
    ).when(
        F.col("currency") == "CHF", F.col("amount") * F.lit(CURRENCY_RATES_TO_USD["CHF"])
    ).when(
        F.col("currency") == "CNY", F.col("amount") * F.lit(CURRENCY_RATES_TO_USD["CNY"])
    ).when(
        F.col("currency") == "MXN", F.col("amount") * F.lit(CURRENCY_RATES_TO_USD["MXN"])
    ).otherwise(
        # Default: treat as USD
        F.col("amount")
    )

    return df.withColumn("amount_usd", currency_expr.cast(DecimalType(18, 2)))


def calculate_data_quality_score(df: DataFrame) -> DataFrame:
    """
    Calculate data quality score for each record

    Score based on field completeness (0.0 to 1.0):
    - 1.0: All optional fields present
    - Scaled down for missing optional fields

    Optional fields considered: merchant_id, merchant_name, merchant_category,
    transaction_type, transaction_status, country_code, balance_before, balance_after

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with data_quality_score column
    """
    print("Calculating data quality scores...")

    optional_fields = [
        "merchant_id", "merchant_name", "merchant_category",
        "transaction_type", "transaction_status", "country_code",
        "balance_before", "balance_after"
    ]

    # Build score expression: sum(1 for each non-null field) / total_optional_fields
    score_expr = F.lit(0)
    for field in optional_fields:
        score_expr = score_expr + F.when(F.col(field).isNotNull(), F.lit(1)).otherwise(F.lit(0))

    total_optional = len(optional_fields)
    quality_score = (score_expr / F.lit(total_optional)).cast(DoubleType())

    return df.withColumn("data_quality_score", quality_score)


def add_processing_metadata(df: DataFrame, batch_id: str) -> DataFrame:
    """
    Add processing metadata for lineage tracking

    New fields:
    - processing_batch_id: Current batch identifier
    - processing_timestamp: When this record was processed
    - processing_version: Pipeline version for lineage

    Args:
        df: Input DataFrame
        batch_id: Processing batch identifier

    Returns:
        DataFrame with processing metadata
    """
    return df \
        .withColumn("processing_batch_id", F.lit(batch_id)) \
        .withColumn("processing_timestamp", F.current_timestamp()) \
        .withColumn("processing_version", F.lit("1.0.0"))


def write_to_silver_layer(
    df: DataFrame,
    project_id: str,
    dataset: str = "clean_layer",
    table: str = "clean_transactions",
    gcs_bucket: str = None,
    mode: str = "append"
) -> int:
    """
    Write cleaned DataFrame to BigQuery silver layer (clean_layer)

    Args:
        df: Cleaned DataFrame to write
        project_id: GCP project ID
        dataset: BigQuery dataset
        table: BigQuery table
        gcs_bucket: Temporary GCS bucket
        mode: Write mode

    Returns:
        Number of records written
    """
    full_table = f"{project_id}.{dataset}.{table}"
    print(f"Writing to BigQuery silver layer: {full_table}")

    if gcs_bucket is None:
        gcs_bucket = os.getenv('GCS_SILVER_BUCKET', f'{project_id}-silver-data')

    record_count = df.count()

    try:
        df.write \
            .format("bigquery") \
            .option("table", full_table) \
            .option("temporaryGcsBucket", gcs_bucket) \
            .option("partitionField", "transaction_date") \
            .option("partitionType", "DAY") \
            .option("clusteredFields", "user_id,merchant_category,transaction_type") \
            .option("writeMethod", "direct") \
            .mode(mode) \
            .save()

        print(f"Successfully wrote {record_count:,} rows to {full_table}")

    except Exception as e:
        print(f"BigQuery write failed: {str(e)}")
        print("Note: BigQuery write requires valid GCP credentials and project setup")
        raise

    return record_count


def generate_cleaning_report(
    original_count: int,
    duplicate_count: int,
    null_removed_count: int,
    final_count: int,
    avg_quality_score: float = None
) -> dict:
    """
    Generate cleaning statistics report

    Args:
        original_count: Input record count
        duplicate_count: Number of duplicates removed
        null_removed_count: Number of null records removed
        final_count: Output record count
        avg_quality_score: Average data quality score

    Returns:
        Dictionary with cleaning statistics
    """
    total_removed = original_count - final_count
    retention_rate = final_count / original_count if original_count > 0 else 0.0

    report = {
        "input_records": original_count,
        "output_records": final_count,
        "duplicates_removed": duplicate_count,
        "nulls_removed": null_removed_count,
        "total_removed": total_removed,
        "retention_rate": retention_rate,
    }

    if avg_quality_score is not None:
        report["avg_quality_score"] = avg_quality_score

    return report


def main():
    """Main entry point for data cleaning job"""
    parser = argparse.ArgumentParser(
        description="Clean and enrich bronze transactions to silver layer"
    )
    parser.add_argument(
        "--source-table",
        default=None,
        help="Source BigQuery table (project.dataset.table)"
    )
    parser.add_argument(
        "--target-table",
        default=None,
        help="Target BigQuery table (project.dataset.table)"
    )
    parser.add_argument(
        "--project-id",
        default=os.getenv("GCP_PROJECT_ID", "your-project-id"),
        help="GCP project ID"
    )
    parser.add_argument(
        "--processing-batch-id",
        default=f"clean_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{str(uuid.uuid4())[:8]}",
        help="Processing batch identifier"
    )
    parser.add_argument(
        "--processing-date",
        default=None,
        help="Optional date filter (YYYY-MM-DD) for incremental processing"
    )
    parser.add_argument(
        "--write-mode",
        default="append",
        choices=["append", "overwrite"],
        help="BigQuery write mode"
    )
    parser.add_argument(
        "--incremental",
        action="store_true",
        default=False,
        help=(
            "Incremental mode (T129): filter bronze data to only partitions ingested "
            "since the last successful cleaning run. When combined with --processing-date "
            "it limits to that specific date only."
        ),
    )

    args = parser.parse_args()

    # Set default table names if not provided
    if args.source_table is None:
        raw_dataset = os.getenv("BIGQUERY_RAW_DATASET", "raw_layer")
        args.source_table = f"{args.project_id}.{raw_dataset}.raw_transactions"

    if args.target_table is None:
        clean_dataset = os.getenv("BIGQUERY_CLEAN_DATASET", "clean_layer")
        args.target_table = f"{args.project_id}.{clean_dataset}.clean_transactions"

    start_time = datetime.now()
    print(f"\n{'=' * 60}")
    print(f"Data Cleaning Job: Bronze to Silver")
    print(f"{'=' * 60}")
    print(f"Batch ID:    {args.processing_batch_id}")
    print(f"Source:      {args.source_table}")
    print(f"Target:      {args.target_table}")
    print(f"Date Filter: {args.processing_date or 'None (full load)'}")
    print(f"Incremental: {args.incremental}")
    print(f"Start Time:  {start_time.isoformat()}")
    print(f"{'=' * 60}\n")

    spark = None
    records_written = 0
    status = "started"
    error_message = None

    try:
        # Initialize Spark
        spark = get_spark_session(f"data-cleaning-{args.processing_batch_id}")

        # T129: incremental mode – default date filter to today when --incremental
        # is set but --processing-date was not explicitly provided
        effective_date = args.processing_date
        if args.incremental and effective_date is None:
            from datetime import date
            effective_date = date.today().isoformat()
            print(f"Incremental mode: defaulting date filter to {effective_date}")

        # Read bronze data
        raw_df = read_bronze_data(
            spark=spark,
            source_table=args.source_table,
            processing_date=effective_date
        )

        original_count = raw_df.count()

        # 1. Deduplicate
        clean_df, duplicate_count = deduplicate_transactions(raw_df)

        # 2. Handle nulls
        pre_null_count = clean_df.count()
        clean_df = handle_nulls(clean_df)
        null_removed_count = pre_null_count - clean_df.count()

        # 3. Cast and normalize
        clean_df = cast_and_normalize(clean_df)

        # 4. Enrich temporal fields
        clean_df = enrich_temporal_fields(clean_df)

        # 5. Calculate balance fields
        clean_df = calculate_balance_fields(clean_df)

        # 6. Convert currency to USD
        clean_df = convert_currency_to_usd(clean_df)

        # 7. Calculate data quality score
        clean_df = calculate_data_quality_score(clean_df)

        # 8. Add processing metadata
        clean_df = add_processing_metadata(clean_df, args.processing_batch_id)

        final_count = clean_df.count()

        # Calculate average quality score
        avg_quality = clean_df.agg(
            F.avg("data_quality_score").alias("avg_quality")
        ).collect()[0]["avg_quality"]

        # Show sample of cleaned data
        print("\nSample cleaned transactions:")
        clean_df.select(
            "transaction_id", "user_id", "amount", "amount_usd", "currency",
            "transaction_date", "transaction_hour", "is_weekend",
            "is_balance_consistent", "data_quality_score"
        ).show(5, truncate=False)

        # Generate cleaning report
        report = generate_cleaning_report(
            original_count=original_count,
            duplicate_count=duplicate_count,
            null_removed_count=null_removed_count,
            final_count=final_count,
            avg_quality_score=avg_quality
        )

        print(f"\nCleaning Report:")
        for k, v in report.items():
            if isinstance(v, float):
                print(f"  {k}: {v:.4f}")
            else:
                print(f"  {k}: {v:,}")

        # Write to silver layer
        records_written = write_to_silver_layer(
            df=clean_df,
            project_id=args.project_id,
            mode=args.write_mode
        )

        # Row count comparison (T061)
        print(f"\nRow Count Summary:")
        print(f"  Bronze (input):  {original_count:,}")
        print(f"  Silver (output): {records_written:,}")
        print(f"  Retention rate:  {records_written / original_count:.1%}")
        print(f"  Dropped records: {original_count - records_written:,}")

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
        print(f"Cleaning Job Summary")
        print(f"{'=' * 60}")
        print(f"Status:           {status}")
        print(f"Records Written:  {records_written:,}")
        print(f"Duration:         {duration:.2f} seconds")
        print(f"End Time:         {end_time.isoformat()}")
        print(f"{'=' * 60}\n")

        if spark:
            spark.stop()

    if status == "failed":
        sys.exit(1)


if __name__ == "__main__":
    main()
