-- PostgreSQL Initialization Script
-- Creates staging database and tables for transaction pipeline

-- Create staging database (if not exists)
-- This script runs as postgres user, database is created by Docker

-- Create staging table for raw transactions
CREATE TABLE IF NOT EXISTS raw_transactions_staging (
    transaction_id VARCHAR(100) PRIMARY KEY,
    user_id VARCHAR(100) NOT NULL,
    amount DECIMAL(18,2) NOT NULL,
    currency VARCHAR(10),
    transaction_timestamp TIMESTAMP NOT NULL,
    merchant_id VARCHAR(100),
    merchant_name VARCHAR(255),
    merchant_category VARCHAR(50),
    transaction_type VARCHAR(50),
    transaction_status VARCHAR(50),
    country_code VARCHAR(2),
    balance_before DECIMAL(18,2),
    balance_after DECIMAL(18,2),
    source_file VARCHAR(500) NOT NULL,
    load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create index on timestamp for efficient querying
CREATE INDEX IF NOT EXISTS idx_transaction_timestamp
    ON raw_transactions_staging(transaction_timestamp);

-- Create index on user_id for user-based queries
CREATE INDEX IF NOT EXISTS idx_user_id
    ON raw_transactions_staging(user_id);

-- Create index on load_timestamp for incremental processing
CREATE INDEX IF NOT EXISTS idx_load_timestamp
    ON raw_transactions_staging(load_timestamp);

-- Create metadata table for tracking processed files
CREATE TABLE IF NOT EXISTS ingestion_metadata (
    batch_id VARCHAR(100) PRIMARY KEY,
    source_file VARCHAR(500) NOT NULL,
    records_loaded INTEGER NOT NULL,
    records_failed INTEGER DEFAULT 0,
    load_start_timestamp TIMESTAMP NOT NULL,
    load_end_timestamp TIMESTAMP,
    status VARCHAR(50) NOT NULL CHECK (status IN ('started', 'completed', 'failed')),
    error_message TEXT
);

-- Grant permissions (pipeline user will be created by Docker)
-- Note: In production, use more restrictive permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO pipeline;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO pipeline;

-- Insert initial test record
INSERT INTO ingestion_metadata (batch_id, source_file, records_loaded, load_start_timestamp, load_end_timestamp, status)
VALUES ('init-test', 'init.sql', 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 'completed')
ON CONFLICT (batch_id) DO NOTHING;

-- Display table info
\dt
\d raw_transactions_staging
