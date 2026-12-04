-- =============================================================================
-- PostgreSQL Schema for Real-Time E-Commerce Data Streaming Platform (Part 2)
-- =============================================================================
-- Creates the four core tables:
--   1. transactions           - Valid, deduplicated transactions
--   2. rejected_transactions  - Invalid records quarantined with rejection reason
--   3. pipeline_logs          - Micro-batch execution metrics and errors
--   4. sales_summary          - Aggregated daily sales by category and city
-- =============================================================================

-- 1. Validated & Deduplicated Transactions
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(64) NOT NULL,
    product_id VARCHAR(64) NOT NULL,
    product_category VARCHAR(100) NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    amount NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
    city VARCHAR(100) NOT NULL,
    payment_method VARCHAR(50) NOT NULL,
    transaction_timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 2. Quarantined / Rejected Invalid Transactions
CREATE TABLE IF NOT EXISTS rejected_transactions (
    rejected_id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(128),
    customer_id VARCHAR(128),
    product_id VARCHAR(128),
    product_category VARCHAR(128),
    quantity INTEGER,
    amount NUMERIC(12, 2),
    city VARCHAR(128),
    payment_method VARCHAR(128),
    transaction_timestamp VARCHAR(128),
    rejection_reason VARCHAR(255) NOT NULL,
    raw_payload TEXT,
    rejected_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 3. Pipeline Execution & Data Quality Logs
CREATE TABLE IF NOT EXISTS pipeline_logs (
    log_id SERIAL PRIMARY KEY,
    execution_timestamp TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    batch_id BIGINT,
    records_received INTEGER NOT NULL DEFAULT 0 CHECK (records_received >= 0),
    valid_records INTEGER NOT NULL DEFAULT 0 CHECK (valid_records >= 0),
    invalid_records INTEGER NOT NULL DEFAULT 0 CHECK (invalid_records >= 0),
    duplicate_records INTEGER NOT NULL DEFAULT 0 CHECK (duplicate_records >= 0),
    processing_status VARCHAR(30) NOT NULL CHECK (processing_status IN ('SUCCESS', 'FAILED')),
    error_message TEXT
);

-- 4. Aggregated Sales Summary (Updated incrementally per micro-batch)
CREATE TABLE IF NOT EXISTS sales_summary (
    summary_date DATE NOT NULL,
    product_category VARCHAR(100) NOT NULL,
    city VARCHAR(100) NOT NULL,
    total_transactions INTEGER NOT NULL DEFAULT 0 CHECK (total_transactions >= 0),
    total_quantity INTEGER NOT NULL DEFAULT 0 CHECK (total_quantity >= 0),
    total_revenue NUMERIC(14, 2) NOT NULL DEFAULT 0 CHECK (total_revenue >= 0),
    last_updated TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (summary_date, product_category, city)
);
