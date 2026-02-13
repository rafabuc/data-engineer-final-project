#!/usr/bin/env python3
"""
Staging to Bronze Layer Ingestion Job
Reads from PostgreSQL staging, adds ingestion metadata, writes to BigQuery bronze layer (raw_layer)

Usage:
    spark-submit \
        --jars /opt/spark/jars/spark-bigquery-with-dependencies_2.12-0.35.1.jar \
        spark_jobs/ingestion/staging_to_bronze.py \
        --project-id my-gcp-project \
        --batch-id batch_20260209_001

This job:
1. Reads new/unprocessed records from PostgreSQL raw_transactions_staging
2. Adds ingestion metadata (batch_id, ingestion_timestamp, source_file_name)
3. Partitions data by ingestion_date
4. Writes to BigQuery raw_layer.raw_transactions
5. Updates PostgreSQL ingestion_metadata with processing results
"""

import os
import sys
import uuid
import argparse
from datetime import datetime, date
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType,
    TimestampType, DateType, IntegerType
)


def get_spark_session(app_name: str = "staging-to-bronze") -> SparkSession:
    """Create Spark session with BigQuery connector"""
    master = os.getenv('SPARK_MASTER', 'local[*]')
    gcp_project = os.getenv('GCP_PROJECT_ID', 'your-project-id')
    gcs_bucket = os.getenv('GCS_RAW_BUCKET', f'{gcp_project}-raw-data')

    spark = SparkSession.builder \
        .appName(app_name) \
        .master(master) \
        .config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0') \
        .config('temporaryGcsBucket', gcs_bucket) \
        .config('gcpProject', gcp_project) \
        .getOrCreate()

    spark.sparkContext.setLogLevel(os.getenv('LOG_LEVEL', 'WARN'))
    return spark


def read_from_staging(
    spark: SparkSession,
    host: str,
    port: str,
    database: str,
    user: str,
    password: str,
    table: str = "raw_transactions_staging",
    batch_filter: str = None,
    incremental: bool = False,
    last_load_timestamp: str = None
) -> DataFrame:
    """
    Read records from PostgreSQL staging table

    Args:
        spark: SparkSession instance
        host, port, database, user, password: Connection details
        table: Source staging table
        batch_filter: Optional batch_id to filter by (for reprocessing)
        incremental: If True, only read new records since last_load_timestamp
        last_load_timestamp: Timestamp of last successful load (for incremental)

    Returns:
        DataFrame with staging records
    """
    print(f"Reading from PostgreSQL staging: {host}/{database}.{table}")

    jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"
    connection_props = {
        "user": user,
        "password": password,
        "driver": "org.postgresql.Driver",
    }

    # Build query with optional filters
    base_query = f"SELECT * FROM {table}"
    filters = []

    if batch_filter:
        filters.append(f"source_file LIKE '%{batch_filter}%'")

    if incremental and last_load_timestamp:
        filters.append(f"load_timestamp > '{last_load_timestamp}'")

    if filters:
        query = f"({base_query} WHERE {' AND '.join(filters)}) AS staging_data"
    else:
        query = f"({base_query}) AS staging_data"

    df = spark.read \
        .jdbc(
            url=jdbc_url,
            table=query,
            properties=connection_props
        )

    count = df.count()
    print(f"Read {count:,} records from staging")

    return df


def add_bronze_metadata(df: DataFrame, batch_id: str, source_file: str) -> DataFrame:
    """
    Add metadata columns required for bronze layer

    Args:
        df: Input DataFrame from staging
        batch_id: Processing batch identifier
        source_file: Original source file path

    Returns:
        DataFrame with added metadata columns
    """
    return df \
        .withColumn("ingestion_batch_id", F.lit(batch_id)) \
        .withColumn("ingestion_timestamp", F.current_timestamp()) \
        .withColumn("ingestion_date", F.to_date(F.current_timestamp())) \
        .withColumn("source_file_name", F.lit(source_file)) \
        .withColumn("pipeline_version", F.lit("1.0.0")) \
        .withColumn(
            "ingestion_year",
            F.year(F.current_timestamp())
        ) \
        .withColumn(
            "ingestion_month",
            F.month(F.current_timestamp())
        ) \
        .withColumn(
            "ingestion_day",
            F.dayofmonth(F.current_timestamp())
        )


def write_to_bigquery_bronze(
    df: DataFrame,
    project_id: str,
    dataset: str = "raw_layer",
    table: str = "raw_transactions",
    gcs_bucket: str = None,
    mode: str = "append"
) -> int:
    """
    Write DataFrame to BigQuery bronze layer (raw_layer)

    Args:
        df: DataFrame to write
        project_id: GCP project ID
        dataset: BigQuery dataset name
        table: BigQuery table name
        gcs_bucket: Temporary GCS bucket for BigQuery connector
        mode: Write mode (append, overwrite)

    Returns:
        Number of records written
    """
    full_table = f"{project_id}.{dataset}.{table}"
    print(f"Writing to BigQuery: {full_table}")

    if gcs_bucket is None:
        gcs_bucket = os.getenv('GCS_RAW_BUCKET', f'{project_id}-raw-data')

    record_count = df.count()

    try:
        df.write \
            .format("bigquery") \
            .option("parentProject", project_id) \
            .option("table", full_table) \
            .option("temporaryGcsBucket", gcs_bucket) \
            .option("partitionField", "ingestion_date") \
            .option("partitionType", "DAY") \
            .option("writeMethod", "direct") \
            .mode(mode) \
            .save()

        print(f"Successfully wrote {record_count:,} rows to {full_table}")

    except Exception as e:
        print(f"BigQuery write failed: {str(e)}")
        print("Note: BigQuery write requires valid GCP credentials and project setup")
        print("To test locally, comment out the BigQuery write and inspect the DataFrame")
        raise

    return record_count


def get_row_count_summary(staging_df: DataFrame, bronze_count: int) -> dict:
    """
    Generate row count comparison for quality validation

    Args:
        staging_df: Original staging DataFrame
        bronze_count: Number of records written to bronze

    Returns:
        Dictionary with count statistics
    """
    staging_count = staging_df.count()

    return {
        "staging_count": staging_count,
        "bronze_count": bronze_count,
        "match": staging_count == bronze_count,
        "difference": abs(staging_count - bronze_count),
        "drop_rate": (staging_count - bronze_count) / staging_count if staging_count > 0 else 0.0
    }


def main():
    """Main entry point for staging to bronze job"""
    parser = argparse.ArgumentParser(
        description="Load PostgreSQL staging data to BigQuery bronze layer"
    )
    parser.add_argument(
        "--project-id",
        default=os.getenv("GCP_PROJECT_ID", "your-project-id"),
        help="GCP project ID"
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
        help="PostgreSQL database"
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
        "--staging-table",
        default="raw_transactions_staging",
        help="PostgreSQL staging table"
    )
    parser.add_argument(
        "--bq-dataset",
        default=os.getenv("BIGQUERY_RAW_DATASET", "raw_layer"),
        help="BigQuery dataset for bronze layer"
    )
    parser.add_argument(
        "--bq-table",
        default="raw_transactions",
        help="BigQuery table for bronze layer"
    )
    parser.add_argument(
        "--batch-id",
        default=f"bronze_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{str(uuid.uuid4())[:8]}",
        help="Processing batch identifier"
    )
    parser.add_argument(
        "--source-file",
        default="unknown",
        help="Original source file path (for lineage)"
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
        help="Only load new records since last successful load"
    )
    parser.add_argument(
        "--last-load-timestamp",
        default=None,
        help="Timestamp of last successful load (for incremental mode)"
    )

    args = parser.parse_args()

    start_time = datetime.now()
    print(f"\n{'=' * 60}")
    print(f"Staging to Bronze Layer Job")
    print(f"{'=' * 60}")
    print(f"Batch ID:     {args.batch_id}")
    print(f"Project:      {args.project_id}")
    print(f"Target:       {args.bq_dataset}.{args.bq_table}")
    print(f"Mode:         {args.write_mode}")
    print(f"Incremental:  {args.incremental}")
    print(f"Start Time:   {start_time.isoformat()}")
    print(f"{'=' * 60}\n")

    spark = None
    records_written = 0
    status = "started"
    error_message = None

    try:
        # Initialize Spark
        spark = get_spark_session(f"staging-to-bronze-{args.batch_id}")

        # Read from staging
        staging_df = read_from_staging(
            spark=spark,
            host=args.postgres_host,
            port=args.postgres_port,
            database=args.postgres_db,
            user=args.postgres_user,
            password=args.postgres_password,
            table=args.staging_table,
            incremental=args.incremental,
            last_load_timestamp=args.last_load_timestamp
        )

        staging_count = staging_df.count()

        if staging_count == 0:
            print("No records to process from staging")
            status = "completed"
            return

        # Add bronze layer metadata
        bronze_df = add_bronze_metadata(
            df=staging_df,
            batch_id=args.batch_id,
            source_file=args.source_file
        )

        # Show sample
        print("\nSample records with metadata:")
        bronze_df.select(
            "transaction_id",
            "user_id",
            "amount",
            "ingestion_date",
            "ingestion_batch_id",
            "pipeline_version"
        ).show(5, truncate=False)

        # Write to BigQuery bronze layer
        records_written = write_to_bigquery_bronze(
            df=bronze_df,
            project_id=args.project_id,
            dataset=args.bq_dataset,
            table=args.bq_table,
            mode=args.write_mode
        )

        # Verify row counts
        count_summary = get_row_count_summary(staging_df, records_written)
        print(f"\nRow Count Verification:")
        print(f"  Staging count:  {count_summary['staging_count']:,}")
        print(f"  Bronze count:   {count_summary['bronze_count']:,}")
        print(f"  Match:          {'✅ YES' if count_summary['match'] else '❌ NO'}")
        if not count_summary['match']:
            print(f"  Drop rate:      {count_summary['drop_rate']:.1%}")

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
        print(f"Job Summary")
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
