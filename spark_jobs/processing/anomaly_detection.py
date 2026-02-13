#!/usr/bin/env python3
"""
Anomaly Detection Job: Silver Layer Analysis
Applies business rule-based anomaly detection on clean_layer.clean_transactions
and writes results to clean_layer.detected_anomalies

Detection Rules:
  1. High Amount: transaction amount_usd > configurable threshold (default 10,000)
  2. High Frequency: > N transactions per user in 1h or 24h sliding windows
  3. Balance Inconsistency: is_balance_consistent == False
  4. Zero/Negative Amounts: purchase or withdrawal with amount <= 0

Usage:
    spark-submit \\
        --jars /opt/spark/jars/spark-bigquery-with-dependencies_2.12-0.35.1.jar \\
        spark_jobs/processing/anomaly_detection.py \\
        --project-id YOUR_PROJECT \\
        --processing-batch-id batch_20260209_001
"""

import os
import sys
import uuid
import json
import argparse
import yaml
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType,
    TimestampType, DateType, BooleanType, DoubleType
)


# ─────────────────────────────────────────────
# Default thresholds (override via config YAML)
# ─────────────────────────────────────────────
DEFAULT_HIGH_AMOUNT_THRESHOLD     = 10_000.0   # USD
DEFAULT_CRITICAL_AMOUNT_THRESHOLD = 50_000.0   # USD
DEFAULT_HIGH_FREQ_1H              = 10          # transactions per user per hour
DEFAULT_HIGH_FREQ_24H             = 50          # transactions per user per 24 h


def load_anomaly_config(config_path: str = "/app/config/pipeline_config.yaml") -> dict:
    """Load anomaly detection thresholds from YAML config."""
    if not os.path.exists(config_path):
        print(f"Config not found at {config_path}, using defaults")
        return {}
    with open(config_path) as f:
        cfg = yaml.safe_load(f) or {}
    return cfg.get("anomaly_detection", {}).get("rules", {})


def get_spark_session(app_name: str = "anomaly-detection") -> SparkSession:
    """Create Spark session with BigQuery connector."""
    master      = os.getenv("SPARK_MASTER", "local[*]")
    gcp_project = os.getenv("GCP_PROJECT_ID", "your-project-id")
    gcs_bucket  = os.getenv("GCS_RAW_BUCKET", f"{gcp_project}-raw-data")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("temporaryGcsBucket", gcs_bucket)
        .config("gcpProject", gcp_project)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(os.getenv("LOG_LEVEL", "WARN"))
    return spark


# ═══════════════════════════════════════════════
# Rule 1 – High Amount  (T063)
# ═══════════════════════════════════════════════
def detect_high_amount_anomalies(
    df: DataFrame,
    high_threshold: float = DEFAULT_HIGH_AMOUNT_THRESHOLD,
    critical_threshold: float = DEFAULT_CRITICAL_AMOUNT_THRESHOLD,
) -> DataFrame:
    """
    Flag transactions whose USD amount exceeds a configurable threshold.

    Severity:
      - critical  : amount_usd > critical_threshold  (default $50 000)
      - high      : amount_usd > high_threshold       (default $10 000)

    Returns a DataFrame with one row per anomalous transaction containing the
    common anomaly schema (see _build_anomaly_row).
    """
    flagged = df.filter(
        F.col("amount_usd").isNotNull() &
        (F.col("amount_usd") > high_threshold)
    )

    return flagged.select(
        F.expr("uuid()").alias("anomaly_id"),
        F.col("transaction_id"),
        F.col("user_id"),
        F.lit("high_amount").alias("anomaly_type"),
        F.lit("AMOUNT_EXCEEDS_THRESHOLD").alias("anomaly_rule"),
        # Severity: critical if above the higher bar
        F.when(
            F.col("amount_usd") > critical_threshold, F.lit("critical")
        ).otherwise(F.lit("high")).alias("severity"),
        F.current_timestamp().alias("detection_timestamp"),
        F.lit(high_threshold).cast(DoubleType()).alias("rule_threshold"),
        F.col("amount_usd").cast(DoubleType()).alias("actual_value"),
        F.to_json(
            F.struct(
                F.lit(high_threshold).alias("high_threshold"),
                F.lit(critical_threshold).alias("critical_threshold"),
            )
        ).alias("rule_parameters"),
        # Context fields
        F.col("amount"),
        F.col("currency"),
        F.col("transaction_date"),
        F.col("transaction_timestamp"),
        F.col("merchant_name"),
        F.col("country_code"),
    )


# ═══════════════════════════════════════════════
# Rule 2 – High Frequency  (T064)
# ═══════════════════════════════════════════════
def detect_high_frequency_anomalies(
    df: DataFrame,
    freq_1h_threshold: int = DEFAULT_HIGH_FREQ_1H,
    freq_24h_threshold: int = DEFAULT_HIGH_FREQ_24H,
) -> DataFrame:
    """
    Flag users who exceed a transaction-count threshold within a rolling 1-h or
    24-h window.  Uses Spark window functions over the transaction_timestamp.

    Returns one row per (user, transaction) that participates in a high-frequency
    pattern.
    """
    # Convert timestamp to unix seconds for range windows
    df_ts = df.withColumn("_ts_secs", F.unix_timestamp("transaction_timestamp"))

    # 1-hour rolling window per user
    window_1h = (
        Window
        .partitionBy("user_id")
        .orderBy("_ts_secs")
        .rangeBetween(-3600, 0)          # 3 600 seconds = 1 hour
    )
    # 24-hour rolling window per user
    window_24h = (
        Window
        .partitionBy("user_id")
        .orderBy("_ts_secs")
        .rangeBetween(-86400, 0)         # 86 400 seconds = 24 hours
    )

    df_counts = (
        df_ts
        .withColumn("_count_1h",  F.count("transaction_id").over(window_1h))
        .withColumn("_count_24h", F.count("transaction_id").over(window_24h))
    )

    flagged = df_counts.filter(
        (F.col("_count_1h")  > freq_1h_threshold) |
        (F.col("_count_24h") > freq_24h_threshold)
    )

    # Determine which window was triggered and pick the relevant count
    return flagged.select(
        F.expr("uuid()").alias("anomaly_id"),
        F.col("transaction_id"),
        F.col("user_id"),
        F.lit("high_frequency").alias("anomaly_type"),
        F.when(
            F.col("_count_1h") > freq_1h_threshold,
            F.lit("HIGH_FREQUENCY_1H")
        ).otherwise(F.lit("HIGH_FREQUENCY_24H")).alias("anomaly_rule"),
        F.lit("high").alias("severity"),
        F.current_timestamp().alias("detection_timestamp"),
        F.when(
            F.col("_count_1h") > freq_1h_threshold,
            F.lit(freq_1h_threshold).cast(DoubleType())
        ).otherwise(
            F.lit(freq_24h_threshold).cast(DoubleType())
        ).alias("rule_threshold"),
        F.when(
            F.col("_count_1h") > freq_1h_threshold,
            F.col("_count_1h").cast(DoubleType())
        ).otherwise(
            F.col("_count_24h").cast(DoubleType())
        ).alias("actual_value"),
        F.to_json(
            F.struct(
                F.col("_count_1h").alias("count_1h"),
                F.col("_count_24h").alias("count_24h"),
                F.lit(freq_1h_threshold).alias("threshold_1h"),
                F.lit(freq_24h_threshold).alias("threshold_24h"),
            )
        ).alias("rule_parameters"),
        # Context fields
        F.col("amount"),
        F.col("currency"),
        F.col("transaction_date"),
        F.col("transaction_timestamp"),
        F.col("merchant_name"),
        F.col("country_code"),
    )


# ═══════════════════════════════════════════════
# Rule 3 – Balance Inconsistency  (T065)
# ═══════════════════════════════════════════════
def detect_balance_inconsistencies(df: DataFrame) -> DataFrame:
    """
    Flag transactions where is_balance_consistent == False (set by data_cleaning.py).
    Only considers records where balance fields are present.
    """
    flagged = df.filter(
        F.col("is_balance_consistent").isNotNull() &
        (F.col("is_balance_consistent") == False)   # noqa: E712
    )

    return flagged.select(
        F.expr("uuid()").alias("anomaly_id"),
        F.col("transaction_id"),
        F.col("user_id"),
        F.lit("balance_inconsistency").alias("anomaly_type"),
        F.lit("BALANCE_MISMATCH").alias("anomaly_rule"),
        F.lit("high").alias("severity"),
        F.current_timestamp().alias("detection_timestamp"),
        F.lit(0.01).cast(DoubleType()).alias("rule_threshold"),   # 1 % tolerance
        F.when(
            F.col("balance_before").isNotNull() & F.col("balance_after").isNotNull(),
            F.abs(
                F.col("balance_before") + F.col("amount") - F.col("balance_after")
            ).cast(DoubleType())
        ).otherwise(F.lit(None).cast(DoubleType())).alias("actual_value"),
        F.to_json(
            F.struct(
                F.col("balance_before").alias("balance_before"),
                F.col("balance_after").alias("balance_after"),
                F.col("amount").alias("amount"),
            )
        ).alias("rule_parameters"),
        # Context fields
        F.col("amount"),
        F.col("currency"),
        F.col("transaction_date"),
        F.col("transaction_timestamp"),
        F.col("merchant_name"),
        F.col("country_code"),
    )


# ═══════════════════════════════════════════════
# Rule 4 – Zero / Negative Amounts  (T066)
# ═══════════════════════════════════════════════
def detect_zero_negative_amounts(df: DataFrame) -> DataFrame:
    """
    Flag purchase or withdrawal transactions where amount <= 0.
    These are suspicious (refunds are legitimate negatives but use type='refund').
    """
    flagged = df.filter(
        F.col("transaction_type").isin(["purchase", "withdrawal"]) &
        F.col("amount").isNotNull() &
        (F.col("amount") <= 0)
    )

    return flagged.select(
        F.expr("uuid()").alias("anomaly_id"),
        F.col("transaction_id"),
        F.col("user_id"),
        F.lit("zero_negative_amount").alias("anomaly_type"),
        F.lit("ZERO_OR_NEGATIVE_PURCHASE").alias("anomaly_rule"),
        F.lit("medium").alias("severity"),
        F.current_timestamp().alias("detection_timestamp"),
        F.lit(0.0).cast(DoubleType()).alias("rule_threshold"),
        F.col("amount").cast(DoubleType()).alias("actual_value"),
        F.to_json(
            F.struct(
                F.col("transaction_type").alias("transaction_type"),
                F.col("amount").alias("amount"),
            )
        ).alias("rule_parameters"),
        # Context fields
        F.col("amount"),
        F.col("currency"),
        F.col("transaction_date"),
        F.col("transaction_timestamp"),
        F.col("merchant_name"),
        F.col("country_code"),
    )


# ═══════════════════════════════════════════════
# Severity refinement  (T068)
# ═══════════════════════════════════════════════
def refine_severity(df: DataFrame) -> DataFrame:
    """
    Post-process severity using a unified business logic:
      critical → amount > 50k (already set by detect_high_amount)
      high     → amount > 10k OR balance_inconsistency OR high_frequency
      medium   → zero/negative amounts
      low      → anything else

    The detection functions already assign reasonable severities; this function
    can override if additional context is needed (e.g., high-frequency on
    a very large amount should be critical).
    """
    return df.withColumn(
        "severity",
        F.when(
            (F.col("anomaly_type") == "high_amount") &
            (F.col("actual_value") > DEFAULT_CRITICAL_AMOUNT_THRESHOLD),
            F.lit("critical")
        ).when(
            F.col("anomaly_type").isin(
                ["high_amount", "balance_inconsistency", "high_frequency"]
            ),
            F.lit("high")
        ).when(
            F.col("anomaly_type") == "zero_negative_amount",
            F.lit("medium")
        ).otherwise(
            F.lit("low")
        )
    )


# ═══════════════════════════════════════════════
# Investigation fields  (T070)
# ═══════════════════════════════════════════════
def add_investigation_fields(df: DataFrame) -> DataFrame:
    """Add workflow fields for the fraud-investigation process."""
    return (
        df
        .withColumn("investigation_status",  F.lit("new"))
        .withColumn("investigation_notes",   F.lit(None).cast(StringType()))
        .withColumn("resolved_by",           F.lit(None).cast(StringType()))
        .withColumn("resolved_timestamp",    F.lit(None).cast(TimestampType()))
    )


# ═══════════════════════════════════════════════
# Lineage record  (T080)
# ═══════════════════════════════════════════════
def build_lineage_record(
    spark: SparkSession,
    batch_id: str,
    source_table: str,
    target_table: str,
    input_records: int,
    output_records: int,
    processing_timestamp: datetime,
) -> DataFrame:
    """
    Create a single-row DataFrame representing this job's lineage entry.
    Written to clean_layer.data_lineage_metadata.
    """
    row = [(
        str(uuid.uuid4()),
        "anomaly_detection",
        source_table,
        target_table,
        batch_id,
        input_records,
        output_records,
        processing_timestamp,
        "1.0.0",
        json.dumps({
            "rules": [
                "high_amount",
                "high_frequency",
                "balance_inconsistency",
                "zero_negative_amount",
            ],
            "high_amount_threshold": DEFAULT_HIGH_AMOUNT_THRESHOLD,
            "freq_1h_threshold": DEFAULT_HIGH_FREQ_1H,
            "freq_24h_threshold": DEFAULT_HIGH_FREQ_24H,
        }),
    )]

    schema = StructType([
        StructField("lineage_id",             StringType(),    False),
        StructField("process_name",           StringType(),    False),
        StructField("source_table",           StringType(),    False),
        StructField("target_table",           StringType(),    False),
        StructField("batch_id",               StringType(),    False),
        StructField("input_record_count",     StringType(),    True),
        StructField("output_record_count",    StringType(),    True),
        StructField("processing_timestamp",   TimestampType(), True),
        StructField("pipeline_version",       StringType(),    True),
        StructField("process_parameters",     StringType(),    True),
    ])

    return spark.createDataFrame(
        [(r[0], r[1], r[2], r[3], r[4],
          str(r[5]), str(r[6]),
          r[7], r[8], r[9])
         for r in row],
        schema,
    )


# ═══════════════════════════════════════════════
# Write helpers
# ═══════════════════════════════════════════════
def write_anomalies_to_bigquery(
    df: DataFrame,
    project_id: str,
    dataset: str = "clean_layer",
    table: str = "detected_anomalies",
    gcs_bucket: str = None,
    mode: str = "append",
) -> int:
    """Write anomaly DataFrame to BigQuery (T071)."""
    full_table = f"{project_id}.{dataset}.{table}"
    print(f"Writing anomalies to BigQuery: {full_table}")

    if gcs_bucket is None:
        gcs_bucket = os.getenv("GCS_SILVER_BUCKET", f"{project_id}-silver-data")

    count = df.count()

    try:
        (
            df.write
            .format("bigquery")
            .option("table", full_table)
            .option("temporaryGcsBucket", gcs_bucket)
            .option("partitionField",   "detection_timestamp")
            .option("partitionType",    "DAY")
            .option("clusteredFields",  "anomaly_type,severity,investigation_status")
            .option("writeMethod",      "direct")
            .mode(mode)
            .save()
        )
        print(f"Wrote {count:,} anomaly records to {full_table}")
    except Exception as e:
        print(f"BigQuery write failed: {e}")
        print("Requires valid GCP credentials and infrastructure.")
        raise

    return count


def write_lineage_to_bigquery(
    df: DataFrame,
    project_id: str,
    dataset: str = "clean_layer",
    table: str = "data_lineage_metadata",
    gcs_bucket: str = None,
) -> None:
    """Write lineage record to BigQuery."""
    full_table = f"{project_id}.{dataset}.{table}"
    if gcs_bucket is None:
        gcs_bucket = os.getenv("GCS_SILVER_BUCKET", f"{project_id}-silver-data")
    try:
        (
            df.write
            .format("bigquery")
            .option("table", full_table)
            .option("temporaryGcsBucket", gcs_bucket)
            .option("writeMethod", "direct")
            .mode("append")
            .save()
        )
        print(f"Lineage record written to {full_table}")
    except Exception as e:
        print(f"Lineage write failed (non-fatal): {e}")


# ═══════════════════════════════════════════════
# Validation report  (T081)
# ═══════════════════════════════════════════════
def print_anomaly_report(
    input_count: int,
    anomaly_counts: dict,
    duration_secs: float,
) -> None:
    """Print a formatted anomaly detection report."""
    total_anomalies = sum(anomaly_counts.values())
    anomaly_rate    = total_anomalies / input_count if input_count > 0 else 0.0

    print(f"\n{'=' * 60}")
    print("Anomaly Detection Report")
    print(f"{'=' * 60}")
    print(f"Total transactions processed : {input_count:>10,}")
    print(f"Total anomalies detected     : {total_anomalies:>10,}")
    print(f"Overall anomaly rate         : {anomaly_rate:>9.2%}")
    print(f"Processing time              : {duration_secs:>9.1f}s")
    print()
    print(f"{'Rule':<35} {'Count':>8}")
    print("-" * 45)
    for rule, cnt in sorted(anomaly_counts.items(), key=lambda x: -x[1]):
        print(f"  {rule:<33} {cnt:>8,}")
    print(f"{'=' * 60}\n")


# ═══════════════════════════════════════════════
# Main
# ═══════════════════════════════════════════════
def main() -> None:
    parser = argparse.ArgumentParser(
        description="Business rule-based anomaly detection on silver transactions"
    )
    parser.add_argument(
        "--project-id",
        default=os.getenv("GCP_PROJECT_ID", "your-project-id"),
    )
    parser.add_argument(
        "--source-table",
        default=None,
        help="BigQuery table (project.dataset.table). Defaults to PROJECT.clean_layer.clean_transactions",
    )
    parser.add_argument(
        "--anomaly-table",
        default=None,
        help="Target BigQuery table for anomalies. Defaults to PROJECT.clean_layer.detected_anomalies",
    )
    parser.add_argument(
        "--config-file",
        default="/app/config/pipeline_config.yaml",
        help="Path to pipeline YAML config",
    )
    parser.add_argument(
        "--processing-batch-id",
        default=f"anomaly_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}",
    )
    parser.add_argument(
        "--processing-date",
        default=None,
        help="Optional date filter YYYY-MM-DD for incremental runs",
    )
    parser.add_argument(
        "--write-mode",
        default="append",
        choices=["append", "overwrite"],
    )

    args = parser.parse_args()

    # Defaults
    clean_dataset = os.getenv("BIGQUERY_CLEAN_DATASET", "clean_layer")
    if args.source_table is None:
        args.source_table = f"{args.project_id}.{clean_dataset}.clean_transactions"
    if args.anomaly_table is None:
        args.anomaly_table = f"{args.project_id}.{clean_dataset}.detected_anomalies"

    # Load thresholds from config
    rules_cfg   = load_anomaly_config(args.config_file)
    ha_cfg      = rules_cfg.get("high_amount",  {})
    hf_cfg      = rules_cfg.get("high_frequency", {})

    high_amount_threshold     = float(ha_cfg.get("threshold",       DEFAULT_HIGH_AMOUNT_THRESHOLD))
    critical_amount_threshold = float(ha_cfg.get("critical_threshold", DEFAULT_CRITICAL_AMOUNT_THRESHOLD))
    freq_1h_threshold         = int(hf_cfg.get("count_threshold",   DEFAULT_HIGH_FREQ_1H))
    freq_24h_threshold        = int(hf_cfg.get("count_24h",         DEFAULT_HIGH_FREQ_24H))

    start_time = datetime.now()
    print(f"\n{'=' * 60}")
    print("Anomaly Detection Job")
    print(f"{'=' * 60}")
    print(f"Batch ID:     {args.processing_batch_id}")
    print(f"Source:       {args.source_table}")
    print(f"Target:       {args.anomaly_table}")
    print(f"Date filter:  {args.processing_date or 'None (full)'}")
    print(f"Thresholds:   high_amount=${high_amount_threshold:,.0f}, "
          f"freq_1h>{freq_1h_threshold}, freq_24h>{freq_24h_threshold}")
    print(f"Start:        {start_time.isoformat()}")
    print(f"{'=' * 60}\n")

    spark = None
    status = "started"

    try:
        spark = get_spark_session(f"anomaly-detection-{args.processing_batch_id}")

        # ── Read silver data ────────────────────────────────────
        print("Reading clean transactions from silver layer...")
        if args.processing_date:
            query = (
                f"SELECT * FROM `{args.source_table}` "
                f"WHERE transaction_date = '{args.processing_date}'"
            )
            silver_df = (
                spark.read.format("bigquery")
                .option("query", query)
                .load()
            )
        else:
            silver_df = (
                spark.read.format("bigquery")
                .option("table", args.source_table)
                .load()
            )

        silver_df.cache()
        input_count = silver_df.count()
        print(f"Loaded {input_count:,} records from silver layer")

        # ── Run detection rules (T063-T066) ─────────────────────
        print("\nRunning anomaly detection rules...")

        ha_df   = detect_high_amount_anomalies(silver_df, high_amount_threshold, critical_amount_threshold)
        hf_df   = detect_high_frequency_anomalies(silver_df, freq_1h_threshold, freq_24h_threshold)
        bi_df   = detect_balance_inconsistencies(silver_df)
        zn_df   = detect_zero_negative_amounts(silver_df)

        ha_count = ha_df.count()
        hf_count = hf_df.count()
        bi_count = bi_df.count()
        zn_count = zn_df.count()

        print(f"  High amount anomalies:        {ha_count:,}")
        print(f"  High frequency anomalies:     {hf_count:,}")
        print(f"  Balance inconsistencies:      {bi_count:,}")
        print(f"  Zero/negative amounts:        {zn_count:,}")

        # ── Union all anomalies (T067) ───────────────────────────
        all_anomalies = ha_df.unionByName(hf_df, allowMissingColumns=True) \
                             .unionByName(bi_df, allowMissingColumns=True) \
                             .unionByName(zn_df, allowMissingColumns=True)

        # ── Refine severity (T068) ───────────────────────────────
        all_anomalies = refine_severity(all_anomalies)

        # ── Add processing metadata ─────────────────────────────
        all_anomalies = all_anomalies \
            .withColumn("processing_batch_id", F.lit(args.processing_batch_id)) \
            .withColumn("detection_date", F.to_date(F.col("detection_timestamp")))

        # ── Add investigation fields (T070) ─────────────────────
        all_anomalies = add_investigation_fields(all_anomalies)

        total_anomaly_count = all_anomalies.count()

        # ── Show sample ─────────────────────────────────────────
        print("\nSample anomalies:")
        all_anomalies.select(
            "transaction_id", "user_id", "anomaly_type",
            "anomaly_rule", "severity", "actual_value"
        ).show(10, truncate=False)

        # ── Write to BigQuery (T071) ─────────────────────────────
        records_written = write_anomalies_to_bigquery(
            df=all_anomalies,
            project_id=args.project_id,
            mode=args.write_mode,
        )

        # ── Lineage record (T080) ────────────────────────────────
        lineage_df = build_lineage_record(
            spark=spark,
            batch_id=args.processing_batch_id,
            source_table=args.source_table,
            target_table=args.anomaly_table,
            input_records=input_count,
            output_records=records_written,
            processing_timestamp=start_time,
        )
        write_lineage_to_bigquery(lineage_df, project_id=args.project_id)

        # ── Report (T081) ────────────────────────────────────────
        end_time = datetime.now()
        print_anomaly_report(
            input_count=input_count,
            anomaly_counts={
                "high_amount":          ha_count,
                "high_frequency":       hf_count,
                "balance_inconsistency": bi_count,
                "zero_negative_amount": zn_count,
            },
            duration_secs=(end_time - start_time).total_seconds(),
        )

        status = "completed"

    except Exception as exc:
        status = "failed"
        print(f"\nERROR: {exc}")
        raise

    finally:
        end_time = datetime.now()
        print(f"Job status: {status} | duration: {(end_time - start_time).total_seconds():.1f}s")
        if spark:
            spark.stop()

    if status == "failed":
        sys.exit(1)


if __name__ == "__main__":
    main()
