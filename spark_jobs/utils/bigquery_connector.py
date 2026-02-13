#!/usr/bin/env python3
"""
BigQuery Connector Utility for Spark
Provides helper functions for reading from and writing to BigQuery
"""

import os
from pyspark.sql import SparkSession, DataFrame
from typing import Optional, Dict, Any


def write_to_bigquery(
    df: DataFrame,
    table: str,
    mode: str = "append",
    partition_field: Optional[str] = None,
    cluster_fields: Optional[list] = None,
    temporary_gcs_bucket: Optional[str] = None
) -> None:
    """
    Write Spark DataFrame to BigQuery table

    Args:
        df: Spark DataFrame to write
        table: Fully qualified table name (project.dataset.table)
        mode: Write mode ('append', 'overwrite', 'errorifexists', 'ignore')
        partition_field: Field name for table partitioning (DATE or TIMESTAMP)
        cluster_fields: List of field names for table clustering
        temporary_gcs_bucket: GCS bucket for temporary files

    Example:
        >>> write_to_bigquery(
        ...     df,
        ...     "my-project.raw_layer.raw_transactions",
        ...     mode="append",
        ...     partition_field="ingestion_date",
        ...     cluster_fields=["user_id", "transaction_type"]
        ... )
    """
    # Get GCP project and temp bucket from environment if not provided
    if temporary_gcs_bucket is None:
        gcp_project = os.getenv('GCP_PROJECT_ID', 'your-project-id')
        temporary_gcs_bucket = os.getenv('GCS_RAW_BUCKET', f'{gcp_project}-raw-data')

    print(f"Writing {df.count()} rows to BigQuery table: {table}")
    print(f"Mode: {mode}")
    if partition_field:
        print(f"Partition field: {partition_field}")
    if cluster_fields:
        print(f"Cluster fields: {', '.join(cluster_fields)}")

    # Build write options
    write_options = {
        "table": table,
        "temporaryGcsBucket": temporary_gcs_bucket,
        "writeMethod": "direct",  # Use direct write for better performance
    }

    # Add partitioning configuration
    if partition_field:
        write_options["partitionField"] = partition_field
        write_options["partitionType"] = "DAY"  # Default to daily partitioning

    # Add clustering configuration
    if cluster_fields:
        write_options["clusteredFields"] = ",".join(cluster_fields)

    # Write to BigQuery
    try:
        df.write \
            .format("bigquery") \
            .mode(mode) \
            .options(**write_options) \
            .save()

        print(f"Successfully wrote data to {table}")

    except Exception as e:
        print(f"Error writing to BigQuery: {str(e)}")
        raise


def read_from_bigquery(
    spark: SparkSession,
    table: Optional[str] = None,
    query: Optional[str] = None,
    filter_clause: Optional[str] = None,
    selected_fields: Optional[list] = None
) -> DataFrame:
    """
    Read data from BigQuery table or query

    Args:
        spark: SparkSession instance
        table: Fully qualified table name (project.dataset.table)
        query: SQL query to execute (alternative to table)
        filter_clause: WHERE clause to filter data (only with table)
        selected_fields: List of fields to select (only with table)

    Returns:
        Spark DataFrame with data from BigQuery

    Example:
        # Read entire table
        >>> df = read_from_bigquery(spark, table="project.dataset.table")

        # Read with filter
        >>> df = read_from_bigquery(
        ...     spark,
        ...     table="project.dataset.table",
        ...     filter_clause="transaction_date = '2026-02-09'"
        ... )

        # Read with query
        >>> df = read_from_bigquery(
        ...     spark,
        ...     query="SELECT * FROM `project.dataset.table` WHERE amount > 1000"
        ... )
    """
    if table is None and query is None:
        raise ValueError("Either 'table' or 'query' must be provided")

    if table and query:
        raise ValueError("Provide either 'table' or 'query', not both")

    # Build read options
    read_options = {}

    if table:
        print(f"Reading from BigQuery table: {table}")

        # Build query if filter or selected fields provided
        if filter_clause or selected_fields:
            fields = ", ".join(selected_fields) if selected_fields else "*"
            where = f"WHERE {filter_clause}" if filter_clause else ""
            query = f"SELECT {fields} FROM `{table}` {where}"
            print(f"Query: {query}")
            read_options["query"] = query
        else:
            read_options["table"] = table

    elif query:
        print(f"Executing BigQuery query: {query[:100]}...")
        read_options["query"] = query

    # Read from BigQuery
    try:
        df = spark.read \
            .format("bigquery") \
            .options(**read_options) \
            .load()

        row_count = df.count()
        print(f"Successfully read {row_count} rows from BigQuery")

        return df

    except Exception as e:
        print(f"Error reading from BigQuery: {str(e)}")
        raise


def create_bigquery_table_if_not_exists(
    spark: SparkSession,
    table: str,
    schema_df: DataFrame,
    partition_field: Optional[str] = None,
    cluster_fields: Optional[list] = None
) -> None:
    """
    Create BigQuery table with schema from DataFrame if it doesn't exist

    Args:
        spark: SparkSession instance
        table: Fully qualified table name
        schema_df: DataFrame with schema definition (can be empty)
        partition_field: Field for partitioning
        cluster_fields: Fields for clustering
    """
    from google.cloud import bigquery
    import os

    # Get credentials
    credentials_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS')
    if not credentials_path or not os.path.exists(credentials_path):
        print("Warning: Service account credentials not found, skipping table creation check")
        return

    # Parse table name
    parts = table.split('.')
    if len(parts) != 3:
        raise ValueError(f"Table must be in format 'project.dataset.table', got: {table}")

    project_id, dataset_id, table_id = parts

    # Initialize BigQuery client
    client = bigquery.Client(project=project_id)
    table_ref = f"{project_id}.{dataset_id}.{table_id}"

    # Check if table exists
    try:
        client.get_table(table_ref)
        print(f"Table {table_ref} already exists")
        return
    except Exception:
        print(f"Table {table_ref} does not exist, creating...")

    # Convert Spark schema to BigQuery schema
    bq_schema = []
    for field in schema_df.schema.fields:
        bq_type = _spark_type_to_bigquery_type(field.dataType)
        mode = "NULLABLE" if field.nullable else "REQUIRED"
        bq_schema.append(bigquery.SchemaField(field.name, bq_type, mode=mode))

    # Create table
    table_obj = bigquery.Table(table_ref, schema=bq_schema)

    # Add partitioning
    if partition_field:
        table_obj.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field=partition_field
        )

    # Add clustering
    if cluster_fields:
        table_obj.clustering_fields = cluster_fields

    # Create the table
    table_obj = client.create_table(table_obj)
    print(f"Created table {table_ref}")


def _spark_type_to_bigquery_type(spark_type) -> str:
    """Convert Spark data type to BigQuery data type"""
    from pyspark.sql.types import (
        StringType, IntegerType, LongType, DoubleType,
        FloatType, BooleanType, DateType, TimestampType,
        DecimalType
    )

    type_mapping = {
        StringType: "STRING",
        IntegerType: "INT64",
        LongType: "INT64",
        DoubleType: "FLOAT64",
        FloatType: "FLOAT64",
        BooleanType: "BOOL",
        DateType: "DATE",
        TimestampType: "TIMESTAMP",
        DecimalType: "NUMERIC",
    }

    for spark_t, bq_t in type_mapping.items():
        if isinstance(spark_type, spark_t):
            return bq_t

    # Default to STRING
    return "STRING"


if __name__ == "__main__":
    # Test BigQuery connector
    from spark_session import get_spark_session, stop_spark_session

    print("Testing BigQuery connector...")

    spark = get_spark_session("test-bigquery")

    # Create test DataFrame
    data = [
        ("TXN001", "USER001", 100.00, "2026-02-09"),
        ("TXN002", "USER002", 200.00, "2026-02-09"),
    ]
    columns = ["transaction_id", "user_id", "amount", "transaction_date"]

    test_df = spark.createDataFrame(data, columns)
    test_df.show()

    print("\nTest DataFrame created with schema:")
    test_df.printSchema()

    # Note: Actual read/write requires valid GCP credentials and BigQuery setup
    print("\nBigQuery connector ready for use")

    stop_spark_session(spark)
