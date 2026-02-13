#!/usr/bin/env python3
"""
Spark Session Management Utility
Provides configured SparkSession with BigQuery connector and GCS access
"""

import os
import yaml
from pathlib import Path
from pyspark.sql import SparkSession
from typing import Optional, Dict, Any


def load_spark_config(config_path: str = "/app/config/spark_config.yaml") -> Dict[str, Any]:
    """
    Load Spark configuration from YAML file

    Args:
        config_path: Path to spark configuration file

    Returns:
        Dictionary with Spark configuration
    """
    if not os.path.exists(config_path):
        print(f"Warning: Config file not found at {config_path}, using defaults")
        return {}

    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)

    return config.get('spark', {})


def get_spark_session(
    app_name: str = "transaction-pipeline",
    master: Optional[str] = None,
    config_overrides: Optional[Dict[str, str]] = None
) -> SparkSession:
    """
    Create and configure Spark session with BigQuery connector and GCS access

    Args:
        app_name: Name of the Spark application
        master: Spark master URL (defaults to config or local[*])
        config_overrides: Additional Spark configuration overrides

    Returns:
        Configured SparkSession instance

    Example:
        >>> spark = get_spark_session("csv-ingestion")
        >>> df = spark.read.csv("gs://bucket/data.csv", header=True)
    """
    # Load configuration
    spark_config = load_spark_config()
    config_dict = spark_config.get('config', {})

    # Get master from parameter, config, or env
    if master is None:
        master = spark_config.get('master', os.getenv('SPARK_MASTER', 'local[*]'))

    # Get GCP project from environment
    gcp_project = os.getenv('GCP_PROJECT_ID', 'your-project-id')
    gcs_bucket = os.getenv('GCS_RAW_BUCKET', f'{gcp_project}-raw-data')

    # Build Spark session
    builder = SparkSession.builder \
        .appName(app_name) \
        .master(master)

    # Apply configuration from YAML
    for key, value in config_dict.items():
        builder = builder.config(key, value)

    # BigQuery connector configuration (if not already in config)
    if 'spark.sql.catalog.bigquery' not in config_dict:
        builder = builder.config(
            'spark.sql.catalog.bigquery',
            'com.google.cloud.spark.bigquery.v2.Spark32BigQueryTableProvider'
        )

    # GCP credentials
    credentials_path = os.getenv(
        'GOOGLE_APPLICATION_CREDENTIALS',
        '/app/service-account-key.json'
    )
    if os.path.exists(credentials_path):
        builder = builder.config(
            'google.cloud.auth.service.account.json.keyfile',
            credentials_path
        )

    # GCS temporary bucket for BigQuery connector
    builder = builder.config('temporaryGcsBucket', gcs_bucket)

    # Project ID for BigQuery
    builder = builder.config('gcpProject', gcp_project)
    builder = builder.config('project', gcp_project)

    # Apply any override configurations
    if config_overrides:
        for key, value in config_overrides.items():
            builder = builder.config(key, value)

    # Create session
    spark = builder.getOrCreate()

    # Set log level
    log_level = os.getenv('LOG_LEVEL', 'INFO')
    spark.sparkContext.setLogLevel(log_level)

    # Log configuration
    print(f"Spark session created: {app_name}")
    print(f"Master: {master}")
    print(f"GCP Project: {gcp_project}")
    print(f"Temp GCS Bucket: {gcs_bucket}")

    return spark


def stop_spark_session(spark: SparkSession):
    """
    Safely stop Spark session

    Args:
        spark: SparkSession instance to stop
    """
    if spark:
        print("Stopping Spark session...")
        spark.stop()
        print("Spark session stopped")


def get_spark_config_value(key: str, default: Any = None) -> Any:
    """
    Get a specific value from Spark configuration

    Args:
        key: Configuration key (e.g., 'data_quality.max_amount')
        default: Default value if key not found

    Returns:
        Configuration value or default
    """
    config = load_spark_config()

    # Navigate nested dictionary
    keys = key.split('.')
    value = config

    for k in keys:
        if isinstance(value, dict) and k in value:
            value = value[k]
        else:
            return default

    return value


if __name__ == "__main__":
    # Test Spark session creation
    print("Testing Spark session creation...")

    spark = get_spark_session("test-session")

    # Print Spark version
    print(f"Spark version: {spark.version}")

    # Print configuration
    print(f"\nSpark configuration:")
    for conf in spark.sparkContext.getConf().getAll():
        if 'gcp' in conf[0].lower() or 'bigquery' in conf[0].lower():
            print(f"  {conf[0]}: {conf[1]}")

    # Test data quality config
    max_amount = get_spark_config_value('data_quality.max_amount', 1000000)
    print(f"\nMax amount from config: {max_amount}")

    # Stop session
    stop_spark_session(spark)
