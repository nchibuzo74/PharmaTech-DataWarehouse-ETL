-- ============================================================================
-- Bronze Layer Setup Script for PostgreSQL
-- Database: Pilot
-- Schema: bronze
-- Table: bronze_invoice
-- ============================================================================

-- Step 1: Create Database (if needed - run this separately if needed)
-- ============================================================================
-- Note: This must be run from the 'postgres' database or outside a transaction
-- CREATE DATABASE "Pilot";

-- Connect to the database
--\c Pilot

-- Step 2: Create Bronze Schema
-- ============================================================================
CREATE SCHEMA IF NOT EXISTS bronze;

-- Step 3: Create Bronze Invoice Table (optional - will be auto-created by Python)
-- ============================================================================
-- Uncomment if you want to pre-create the table with specific data types

/*
DROP TABLE IF EXISTS bronze.bronze_invoice CASCADE;

CREATE TABLE bronze.bronze_invoice (
    -- Your invoice-specific columns will be here
    -- Example columns based on typical invoice data:
    -- invoice_id VARCHAR(100),
    -- invoice_number VARCHAR(100),
    -- invoice_date DATE,
    -- customer_name VARCHAR(255),
    -- total_amount NUMERIC(18, 2),
    
    -- Bronze layer metadata columns (automatically added by Python)
    _extract_timestamp TIMESTAMP,
    _source VARCHAR(100),
    _batch_id VARCHAR(50),
    _record_id INTEGER
);

CREATE INDEX idx_bronze_invoice_batch_id ON bronze.bronze_invoice(_batch_id);
CREATE INDEX idx_bronze_invoice_timestamp ON bronze.bronze_invoice(_extract_timestamp);
*/

-- Step 4: Create ETL Audit Log Table
-- ============================================================================
DROP TABLE IF EXISTS bronze.etl_audit_log CASCADE;

CREATE TABLE bronze.etl_audit_log (
    log_id SERIAL PRIMARY KEY,
    batch_id VARCHAR(50),
    pipeline_name VARCHAR(100),
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    status VARCHAR(20), -- SUCCESS, FAILED, RUNNING
    records_extracted INTEGER,
    records_loaded INTEGER,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Step 5: Create Data Quality Checks Table
-- ============================================================================
DROP TABLE IF EXISTS bronze.data_quality_checks CASCADE;

CREATE TABLE bronze.data_quality_checks (
    check_id SERIAL PRIMARY KEY,
    batch_id VARCHAR(50),
    table_name VARCHAR(100),
    check_type VARCHAR(50), -- NULL_CHECK, DUPLICATE_CHECK, SCHEMA_CHECK
    check_description TEXT,
    records_affected INTEGER,
    severity VARCHAR(20), -- HIGH, MEDIUM, LOW
    check_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Step 6: Create Views for Bronze Layer
-- ============================================================================

-- View: Latest batch data
CREATE OR REPLACE VIEW bronze.vw_latest_invoice AS
SELECT *
FROM bronze.bronze_invoice
WHERE _batch_id = (
    SELECT MAX(_batch_id) 
    FROM bronze.bronze_invoice
);

-- View: ETL Statistics
CREATE OR REPLACE VIEW bronze.vw_etl_statistics AS
SELECT 
    _batch_id,
    _source,
    MIN(_extract_timestamp) as batch_start_time,
    MAX(_extract_timestamp) as batch_end_time,
    COUNT(*) as record_count,
    COUNT(DISTINCT _record_id) as unique_records
FROM bronze.bronze_invoice
GROUP BY _batch_id, _source
ORDER BY batch_start_time DESC;

-- Step 7: Create Functions
-- ============================================================================

-- Function: Log ETL Run
CREATE OR REPLACE FUNCTION bronze.log_etl_run(
    p_batch_id VARCHAR,
    p_pipeline_name VARCHAR,
    p_start_time TIMESTAMP,
    p_end_time TIMESTAMP,
    p_status VARCHAR,
    p_records_extracted INTEGER,
    p_records_loaded INTEGER,
    p_error_message TEXT DEFAULT NULL
)
RETURNS VOID AS $$
BEGIN
    INSERT INTO bronze.etl_audit_log (
        batch_id, pipeline_name, start_time, end_time,
        status, records_extracted, records_loaded, error_message
    )
    VALUES (
        p_batch_id, p_pipeline_name, p_start_time, p_end_time,
        p_status, p_records_extracted, p_records_loaded, p_error_message
    );
END;
$$ LANGUAGE plpgsql;

-- Function: Get Latest Batch
CREATE OR REPLACE FUNCTION bronze.get_latest_batch()
RETURNS TABLE (
    batch_id VARCHAR,
    extract_timestamp TIMESTAMP,
    record_count BIGINT
) AS $$
BEGIN
    RETURN QUERY
    SELECT 
        _batch_id,
        MAX(_extract_timestamp) as extract_timestamp,
        COUNT(*) as record_count
    FROM bronze.bronze_invoice
    GROUP BY _batch_id
    ORDER BY MAX(_extract_timestamp) DESC
    LIMIT 1;
END;
$$ LANGUAGE plpgsql;

-- Function: Data Quality Check - Nulls
CREATE OR REPLACE FUNCTION bronze.check_nulls(p_batch_id VARCHAR)
RETURNS INTEGER AS $$
DECLARE
    null_count INTEGER;
BEGIN
    -- This is a template - adjust based on your actual columns
    SELECT COUNT(*)
    INTO null_count
    FROM bronze.bronze_invoice
    WHERE _batch_id = p_batch_id
    AND (
        -- Add your critical columns here
        -- Example: invoice_id IS NULL OR customer_name IS NULL
        FALSE -- Placeholder
    );
    
    IF null_count > 0 THEN
        INSERT INTO bronze.data_quality_checks (
            batch_id, table_name, check_type,
            check_description, records_affected, severity
        )
        VALUES (
            p_batch_id, 'bronze_invoice', 'NULL_CHECK',
            'Found NULL values in critical columns', null_count, 'HIGH'
        );
    END IF;
    
    RETURN null_count;
END;
$$ LANGUAGE plpgsql;

-- Step 8: Create Indexes for Performance (when table exists)
-- ============================================================================
-- These will be created automatically when the table is created by Python
-- Or uncomment after first data load:

/*
CREATE INDEX IF NOT EXISTS idx_bronze_invoice_batch_id 
ON bronze.bronze_invoice(_batch_id);

CREATE INDEX IF NOT EXISTS idx_bronze_invoice_timestamp 
ON bronze.bronze_invoice(_extract_timestamp);

CREATE INDEX IF NOT EXISTS idx_bronze_invoice_source 
ON bronze.bronze_invoice(_source);
*/

-- Step 9: Grant Permissions (adjust as needed)
-- ============================================================================
-- Uncomment and modify based on your security requirements

/*
-- Create role for ETL processes
CREATE ROLE etl_user WITH LOGIN PASSWORD 'your_password';

-- Grant schema usage
GRANT USAGE ON SCHEMA bronze TO etl_user;

-- Grant table permissions
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA bronze TO etl_user;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA bronze TO etl_user;

-- Grant future permissions
ALTER DEFAULT PRIVILEGES IN SCHEMA bronze
GRANT SELECT, INSERT, UPDATE ON TABLES TO etl_user;

ALTER DEFAULT PRIVILEGES IN SCHEMA bronze
GRANT USAGE, SELECT ON SEQUENCES TO etl_user;
*/

-- ============================================================================
-- Verification Queries
-- ============================================================================

-- Check if schema exists
SELECT schema_name 
FROM information_schema.schemata 
WHERE schema_name = 'bronze';

-- List all tables in bronze schema
SELECT table_name 
FROM information_schema.tables 
WHERE table_schema = 'bronze'
ORDER BY table_name;

-- List all views in bronze schema
SELECT table_name 
FROM information_schema.views 
WHERE table_schema = 'bronze'
ORDER BY table_name;

-- List all functions in bronze schema
SELECT routine_name, routine_type
FROM information_schema.routines
WHERE routine_schema = 'bronze'
ORDER BY routine_name;

-- ============================================================================
-- Summary
-- ============================================================================
-- Created objects:
--   - Schema: bronze
--   - Tables: etl_audit_log, data_quality_checks
--   - Views: vw_latest_invoice, vw_etl_statistics
--   - Functions: log_etl_run, get_latest_batch, check_nulls
--
-- Next steps:
--   1. Run the Python ETL pipeline: python bronze_layer_postgresql.py
--   2. Monitor logs in: bronze.etl_audit_log
--   3. Check data quality: bronze.data_quality_checks
--   4. Query data: SELECT * FROM bronze.bronze_invoice;
-- ============================================================================

-- Display success message
DO $$
BEGIN
    RAISE NOTICE '';
    RAISE NOTICE '============================================================================';
    RAISE NOTICE 'Bronze Layer Setup Complete!';
    RAISE NOTICE '============================================================================';
    RAISE NOTICE 'Schema: bronze';
    RAISE NOTICE 'Ready for ETL pipeline execution';
    RAISE NOTICE '============================================================================';
END $$;