-- ============================================================================
-- SILVER LAYER COMPLETE SETUP - FINAL VERSION
-- Database: Drugstoc_Pilot_DataWarehouse
-- Purpose: Transform bronze raw data into clean, business-ready data
-- Includes: Duplicate handling, proper data types, complete validation
-- ============================================================================

--\c Drugstoc_Pilot_DataWarehouse

-- ============================================================================
-- PART 1: DROP EXISTING OBJECTS (Clean slate)
-- ============================================================================

-- Drop existing functions
DROP FUNCTION IF EXISTS silver.sp_transform_bronze_to_silver(VARCHAR) CASCADE;
DROP FUNCTION IF EXISTS silver.sp_validate_data_quality(VARCHAR) CASCADE;
DROP FUNCTION IF EXISTS silver.sp_get_transformation_stats(INTEGER) CASCADE;

-- Drop existing views
DROP VIEW IF EXISTS silver.vw_current_invoices CASCADE;
DROP VIEW IF EXISTS silver.vw_invoice_summary_by_status CASCADE;
DROP VIEW IF EXISTS silver.vw_invoice_summary_by_salesperson CASCADE;
DROP VIEW IF EXISTS silver.vw_data_quality_dashboard CASCADE;

-- Drop existing tables
DROP TABLE IF EXISTS silver.silver_invoice CASCADE;
DROP TABLE IF EXISTS silver.transformation_audit CASCADE;
DROP TABLE IF EXISTS silver.data_quality_issues CASCADE;
DROP TABLE IF EXISTS silver.rejected_records CASCADE;

-- Create schema if not exists
CREATE SCHEMA IF NOT EXISTS silver;

COMMENT ON SCHEMA silver IS 'Silver layer: cleaned, standardized, and validated data from bronze layer';

-- ============================================================================
-- PART 2: CREATE SILVER TABLES
-- ============================================================================

-- Silver Invoice Table (Main cleaned data)
CREATE TABLE silver.silver_invoice (
    -- Surrogate key
    invoice_key SERIAL PRIMARY KEY,
    
    -- Business keys (cleaned from bronze)
    invoice_number VARCHAR(100),  -- Display name (can have duplicates)
    invoice_id VARCHAR(100),      -- Unique identifier (batch_id-record_id)
    
    -- Invoice details (standardized)
    partner_name VARCHAR(255),
    partner_id VARCHAR(100),
    
    salesperson_name VARCHAR(255),
    salesperson_id VARCHAR(100),
    
    payment_status VARCHAR(50),
    invoice_status VARCHAR(50),
    
    -- Financial columns (cleaned and validated)
    amount_due NUMERIC(18, 2),
    amount_total NUMERIC(18, 2),
    currency VARCHAR(10) DEFAULT 'NGN',
    
    -- Dates (parsed and standardized)
    invoice_date DATE,
    created_date TIMESTAMP,
    due_date DATE,
    
    -- Additional fields
    invoice_origin VARCHAR(255),
    notes TEXT,
    
    -- Data quality flags
    is_valid BOOLEAN DEFAULT TRUE,
    validation_errors TEXT[],
    data_quality_score INTEGER DEFAULT 100, -- 0-100
    
    -- Silver layer metadata
    _source_batch_id VARCHAR(50),
    _bronze_record_id INTEGER,
    _transformed_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _transformation_version VARCHAR(20) DEFAULT '1.0',
    
    -- SCD Type 2 columns
    _is_current BOOLEAN DEFAULT TRUE,
    _valid_from TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _valid_to TIMESTAMP DEFAULT '9999-12-31'::TIMESTAMP,
    _change_type VARCHAR(10), -- INSERT, UPDATE, DELETE
    
    -- Unique constraint on invoice_id + batch + current flag
    CONSTRAINT uk_silver_invoice_id_batch UNIQUE (invoice_id, _source_batch_id, _is_current)
);

COMMENT ON TABLE silver.silver_invoice IS 'Cleaned and validated invoice data from bronze layer';
COMMENT ON COLUMN silver.silver_invoice.invoice_number IS 'Display invoice number (can have duplicates)';
COMMENT ON COLUMN silver.silver_invoice.invoice_id IS 'Unique identifier (batch_id-record_id)';
COMMENT ON COLUMN silver.silver_invoice.data_quality_score IS 'Score 0-100, higher is better';

-- Indexes for performance
CREATE INDEX idx_silver_invoice_number ON silver.silver_invoice(invoice_number) WHERE _is_current = TRUE;
CREATE INDEX idx_silver_invoice_partner ON silver.silver_invoice(partner_id) WHERE _is_current = TRUE;
CREATE INDEX idx_silver_invoice_salesperson ON silver.silver_invoice(salesperson_id) WHERE _is_current = TRUE;
CREATE INDEX idx_silver_invoice_status ON silver.silver_invoice(invoice_status) WHERE _is_current = TRUE;
CREATE INDEX idx_silver_invoice_date ON silver.silver_invoice(invoice_date) WHERE _is_current = TRUE;
CREATE INDEX idx_silver_invoice_is_current ON silver.silver_invoice(_is_current);
CREATE INDEX idx_silver_invoice_batch ON silver.silver_invoice(_source_batch_id);

-- ============================================================================
-- PART 3: SILVER AUDIT AND CONTROL TABLES
-- ============================================================================

-- Transformation audit log
CREATE TABLE silver.transformation_audit (
    audit_id SERIAL PRIMARY KEY,
    batch_id VARCHAR(50),
    transformation_name VARCHAR(100),
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    status VARCHAR(20), -- SUCCESS, FAILED, RUNNING
    records_input INTEGER,
    records_output INTEGER,
    records_rejected INTEGER,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_transformation_audit_batch ON silver.transformation_audit(batch_id);
CREATE INDEX idx_transformation_audit_status ON silver.transformation_audit(status);

-- Data quality issues log
CREATE TABLE silver.data_quality_issues (
    issue_id SERIAL PRIMARY KEY,
    batch_id VARCHAR(50),
    record_identifier VARCHAR(100),
    issue_type VARCHAR(50), -- MISSING_DATA, INVALID_FORMAT, OUT_OF_RANGE, DUPLICATE
    issue_description TEXT,
    field_name VARCHAR(100),
    invalid_value TEXT,
    severity VARCHAR(20), -- HIGH, MEDIUM, LOW
    detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_data_quality_batch ON silver.data_quality_issues(batch_id);
CREATE INDEX idx_data_quality_severity ON silver.data_quality_issues(severity);

-- Rejected records table
CREATE TABLE silver.rejected_records (
    reject_id SERIAL PRIMARY KEY,
    batch_id VARCHAR(50),
    source_record JSONB,
    rejection_reason TEXT,
    rejection_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_rejected_records_batch ON silver.rejected_records(batch_id);

-- ============================================================================
-- PART 4: SILVER LAYER VIEWS
-- ============================================================================

-- View: Current active invoices
CREATE OR REPLACE VIEW silver.vw_current_invoices AS
SELECT 
    invoice_key,
    invoice_number,
    invoice_id,
    partner_name,
    salesperson_name,
    payment_status,
    invoice_status,
    amount_due,
    amount_total,
    invoice_date,
    created_date,
    is_valid,
    data_quality_score,
    _source_batch_id,
    _transformed_timestamp
FROM silver.silver_invoice
WHERE _is_current = TRUE
AND is_valid = TRUE
ORDER BY created_date DESC;

-- View: Invoice summary by status
CREATE OR REPLACE VIEW silver.vw_invoice_summary_by_status AS
SELECT 
    invoice_status,
    payment_status,
    COUNT(*) as invoice_count,
    SUM(amount_total) as total_amount,
    SUM(amount_due) as total_due,
    AVG(data_quality_score) as avg_quality_score,
    MIN(invoice_date) as earliest_date,
    MAX(invoice_date) as latest_date
FROM silver.silver_invoice
WHERE _is_current = TRUE
GROUP BY invoice_status, payment_status
ORDER BY total_amount DESC;

-- View: Invoice summary by salesperson
CREATE OR REPLACE VIEW silver.vw_invoice_summary_by_salesperson AS
SELECT 
    salesperson_name,
    salesperson_id,
    COUNT(*) as invoice_count,
    SUM(amount_total) as total_sales,
    SUM(amount_due) as total_outstanding,
    AVG(data_quality_score) as avg_quality_score,
    COUNT(CASE WHEN is_valid = TRUE THEN 1 END) as valid_invoices,
    COUNT(CASE WHEN is_valid = FALSE THEN 1 END) as invalid_invoices
FROM silver.silver_invoice
WHERE _is_current = TRUE
GROUP BY salesperson_name, salesperson_id
ORDER BY total_sales DESC;

-- View: Data quality dashboard
CREATE OR REPLACE VIEW silver.vw_data_quality_dashboard AS
SELECT 
    _source_batch_id,
    COUNT(*) as total_records,
    SUM(CASE WHEN is_valid = TRUE THEN 1 ELSE 0 END) as valid_records,
    SUM(CASE WHEN is_valid = FALSE THEN 1 ELSE 0 END) as invalid_records,
    ROUND(AVG(data_quality_score), 2) as avg_quality_score,
    MIN(data_quality_score) as min_quality_score,
    MAX(data_quality_score) as max_quality_score,
    MIN(_transformed_timestamp) as batch_start,
    MAX(_transformed_timestamp) as batch_end
FROM silver.silver_invoice
WHERE _is_current = TRUE
GROUP BY _source_batch_id
ORDER BY batch_start DESC;

-- ============================================================================
-- PART 5: STORED PROCEDURE - MAIN TRANSFORMATION
-- ============================================================================

CREATE OR REPLACE FUNCTION silver.sp_transform_bronze_to_silver(
    p_batch_id VARCHAR DEFAULT NULL
)
RETURNS TABLE (
    records_processed INTEGER,
    records_inserted INTEGER,
    records_updated INTEGER,
    records_rejected INTEGER
) AS $$
DECLARE
    v_audit_id INTEGER;
    v_processed INTEGER := 0;
    v_inserted INTEGER := 0;
    v_updated INTEGER := 0;
    v_rejected INTEGER := 0;
    v_start_time TIMESTAMP;
BEGIN
    v_start_time := CURRENT_TIMESTAMP;
    
    -- Log transformation start
    INSERT INTO silver.transformation_audit (
        batch_id, transformation_name, start_time, status
    )
    VALUES (
        p_batch_id, 'bronze_to_silver', v_start_time, 'RUNNING'
    )
    RETURNING audit_id INTO v_audit_id;
    
    -- Create temp table for cleaned data
    CREATE TEMP TABLE temp_silver_data AS
    SELECT 
        -- Clean and standardize invoice number (handle nulls/empty)
        COALESCE(
            NULLIF(TRIM("Number(name)"), ''),
            NULLIF(TRIM("Number(name)"), '/'),
            'INV-' || CAST(_record_id AS VARCHAR)
        ) as invoice_number,
        
        -- Generate unique invoice_id from batch + record
        _batch_id || '-' || CAST(_record_id AS VARCHAR) as invoice_id,
        
        -- Clean partner data
        TRIM(COALESCE(NULLIF(TRIM("Partner(partner_id)"), ''), 'Unknown')) as partner_name,
        COALESCE(
            NULLIF(TRIM("Partner(partner_id)"), ''), 
            'PARTNER-' || CAST(_record_id AS VARCHAR)
        ) as partner_id,
        
        -- Clean salesperson data
        TRIM(COALESCE(NULLIF(TRIM("Salesperson(invoice_user_id)"), ''), 'Unassigned')) as salesperson_name,
        COALESCE(
            NULLIF(TRIM("Salesperson(invoice_user_id)"), ''), 
            'N/A'
        ) as salesperson_id,
        
        -- Standardize status fields
        UPPER(TRIM(COALESCE(NULLIF(TRIM("Payment Status(payment_state)"), ''), 'UNKNOWN'))) as payment_status,
        UPPER(TRIM(COALESCE(NULLIF(TRIM("Status(state)"), ''), 'UNKNOWN'))) as invoice_status,
        
        -- Clean financial data (already numeric, handle nulls and negatives)
        COALESCE("Amount Due(amount_residual)", 0) as amount_due,
        COALESCE("Total(amount_total)", 0) as amount_total,
        
        -- Parse dates
        CAST("Created on(create_date)" AS TIMESTAMP) as created_date,
        CAST("Created on(create_date)" AS DATE) as invoice_date,
        
        -- Origin
        TRIM(COALESCE(NULLIF(TRIM("Origin(invoice_origin)"), ''), '')) as invoice_origin,
        
        -- Metadata
        _batch_id as source_batch_id,
        _record_id as bronze_record_id,
        
        -- Data validation
        CASE 
            WHEN "Total(amount_total)" IS NULL THEN FALSE
            WHEN COALESCE("Total(amount_total)", 0) < 0 THEN FALSE
            WHEN "Created on(create_date)" IS NULL THEN FALSE
            ELSE TRUE
        END as is_valid,
        
        -- Validation errors array
        ARRAY_REMOVE(ARRAY[
            CASE WHEN "Total(amount_total)" IS NULL THEN 'Missing total amount' END,
            CASE WHEN COALESCE("Total(amount_total)", 0) < 0 THEN 'Negative amount' END,
            CASE WHEN NULLIF(TRIM("Number(name)"), '') IS NULL THEN 'Missing/empty invoice number' END,
            CASE WHEN NULLIF(TRIM("Number(name)"), '/') IS NULL THEN 'Invalid invoice number (/)' END,
            CASE WHEN "Created on(create_date)" IS NULL THEN 'Missing created date' END
        ], NULL) as validation_errors,
        
        -- Data quality score (100 - penalties)
        100 - (
            (CASE WHEN NULLIF(TRIM("Number(name)"), '') IS NULL THEN 10 ELSE 0 END) +
            (CASE WHEN NULLIF(TRIM("Number(name)"), '/') IS NULL THEN 5 ELSE 0 END) +
            (CASE WHEN NULLIF(TRIM("Partner(partner_id)"), '') IS NULL THEN 10 ELSE 0 END) +
            (CASE WHEN "Total(amount_total)" IS NULL THEN 15 ELSE 0 END) +
            (CASE WHEN NULLIF(TRIM("Salesperson(invoice_user_id)"), '') IS NULL THEN 5 ELSE 0 END) +
            (CASE WHEN COALESCE("Total(amount_total)", 0) < 0 THEN 20 ELSE 0 END) +
            (CASE WHEN COALESCE("Total(amount_total)", 0) = 0 THEN 5 ELSE 0 END) +
            (CASE WHEN "Created on(create_date)" IS NULL THEN 10 ELSE 0 END)
        ) as data_quality_score
        
    FROM bronze.invoice_staging
    WHERE (p_batch_id IS NULL OR _batch_id = p_batch_id);
    
    GET DIAGNOSTICS v_processed = ROW_COUNT;
    
    -- Insert new records (check by invoice_id which is guaranteed unique)
    INSERT INTO silver.silver_invoice (
        invoice_number, invoice_id,
        partner_name, partner_id,
        salesperson_name, salesperson_id,
        payment_status, invoice_status,
        amount_due, amount_total,
        invoice_date, created_date,
        invoice_origin,
        is_valid, validation_errors, data_quality_score,
        _source_batch_id, _bronze_record_id,
        _is_current, _valid_from, _change_type
    )
    SELECT 
        invoice_number, invoice_id,
        partner_name, partner_id,
        salesperson_name, salesperson_id,
        payment_status, invoice_status,
        amount_due, amount_total,
        invoice_date, created_date,
        invoice_origin,
        is_valid, validation_errors, data_quality_score,
        source_batch_id, bronze_record_id,
        TRUE, CURRENT_TIMESTAMP, 'INSERT'
    FROM temp_silver_data
    WHERE NOT EXISTS (
        SELECT 1 
        FROM silver.silver_invoice si
        WHERE si.invoice_id = temp_silver_data.invoice_id
        AND si._is_current = TRUE
    );
    
    GET DIAGNOSTICS v_inserted = ROW_COUNT;
    
    -- Handle updates (SCD Type 2) - based on invoice_id
    -- Expire old records that have changed
    UPDATE silver.silver_invoice si
    SET 
        _is_current = FALSE,
        _valid_to = CURRENT_TIMESTAMP
    FROM temp_silver_data td
    WHERE si.invoice_id = td.invoice_id
    AND si._is_current = TRUE
    AND (
        si.amount_total != td.amount_total OR
        si.invoice_status != td.invoice_status OR
        si.payment_status != td.payment_status OR
        si.partner_name != td.partner_name
    );
    
    -- Insert new versions of updated records
    INSERT INTO silver.silver_invoice (
        invoice_number, invoice_id,
        partner_name, partner_id,
        salesperson_name, salesperson_id,
        payment_status, invoice_status,
        amount_due, amount_total,
        invoice_date, created_date,
        invoice_origin,
        is_valid, validation_errors, data_quality_score,
        _source_batch_id, _bronze_record_id,
        _is_current, _valid_from, _change_type
    )
    SELECT 
        td.invoice_number, td.invoice_id,
        td.partner_name, td.partner_id,
        td.salesperson_name, td.salesperson_id,
        td.payment_status, td.invoice_status,
        td.amount_due, td.amount_total,
        td.invoice_date, td.created_date,
        td.invoice_origin,
        td.is_valid, td.validation_errors, td.data_quality_score,
        td.source_batch_id, td.bronze_record_id,
        TRUE, CURRENT_TIMESTAMP, 'UPDATE'
    FROM temp_silver_data td
    INNER JOIN silver.silver_invoice si 
        ON si.invoice_id = td.invoice_id
        AND si._is_current = FALSE
        AND si._valid_to = CURRENT_TIMESTAMP;
    
    GET DIAGNOSTICS v_updated = ROW_COUNT;
    
    -- Log rejected records
    INSERT INTO silver.rejected_records (batch_id, source_record, rejection_reason)
    SELECT 
        source_batch_id,
        row_to_json(temp_silver_data.*)::JSONB,
        array_to_string(validation_errors, '; ')
    FROM temp_silver_data
    WHERE is_valid = FALSE;
    
    GET DIAGNOSTICS v_rejected = ROW_COUNT;
    
    -- Log data quality issues
    INSERT INTO silver.data_quality_issues (
        batch_id, record_identifier, issue_type, 
        issue_description, severity
    )
    SELECT 
        source_batch_id,
        invoice_number,
        'VALIDATION_FAILED',
        array_to_string(validation_errors, '; '),
        CASE 
            WHEN data_quality_score < 50 THEN 'HIGH'
            WHEN data_quality_score < 80 THEN 'MEDIUM'
            ELSE 'LOW'
        END
    FROM temp_silver_data
    WHERE is_valid = FALSE;
    
    -- Update audit log
    UPDATE silver.transformation_audit
    SET 
        end_time = CURRENT_TIMESTAMP,
        status = 'SUCCESS',
        records_input = v_processed,
        records_output = v_inserted + v_updated,
        records_rejected = v_rejected
    WHERE audit_id = v_audit_id;
    
    -- Cleanup
    DROP TABLE temp_silver_data;
    
    RETURN QUERY SELECT v_processed, v_inserted, v_updated, v_rejected;
    
EXCEPTION WHEN OTHERS THEN
    -- Log error
    UPDATE silver.transformation_audit
    SET 
        end_time = CURRENT_TIMESTAMP,
        status = 'FAILED',
        error_message = SQLERRM
    WHERE audit_id = v_audit_id;
    
    RAISE;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION silver.sp_transform_bronze_to_silver IS 'Transform bronze data to silver layer with validation and deduplication';

-- ============================================================================
-- PART 6: STORED PROCEDURE - DATA QUALITY VALIDATION
-- ============================================================================

CREATE OR REPLACE FUNCTION silver.sp_validate_data_quality(
    p_batch_id VARCHAR DEFAULT NULL
)
RETURNS TABLE (
    quality_check VARCHAR,
    records_affected INTEGER,
    severity VARCHAR
) AS $$
BEGIN
    RETURN QUERY
    
    -- Check 1: Low quality scores
    SELECT 
        'Low quality score (<70)'::VARCHAR as quality_check,
        COUNT(*)::INTEGER as records_affected,
        'MEDIUM'::VARCHAR as severity
    FROM silver.silver_invoice
    WHERE _is_current = TRUE
    AND data_quality_score < 70
    AND (p_batch_id IS NULL OR _source_batch_id = p_batch_id)
    HAVING COUNT(*) > 0
    
    UNION ALL
    
    -- Check 2: Invalid records
    SELECT 
        'Invalid records'::VARCHAR,
        COUNT(*)::INTEGER,
        'HIGH'::VARCHAR
    FROM silver.silver_invoice
    WHERE _is_current = TRUE
    AND is_valid = FALSE
    AND (p_batch_id IS NULL OR _source_batch_id = p_batch_id)
    HAVING COUNT(*) > 0
    
    UNION ALL
    
    -- Check 3: Negative amounts
    SELECT 
        'Negative amounts'::VARCHAR,
        COUNT(*)::INTEGER,
        'HIGH'::VARCHAR
    FROM silver.silver_invoice
    WHERE _is_current = TRUE
    AND (amount_total < 0 OR amount_due < 0)
    AND (p_batch_id IS NULL OR _source_batch_id = p_batch_id)
    HAVING COUNT(*) > 0
    
    UNION ALL
    
    -- Check 4: Zero amounts
    SELECT 
        'Zero total amounts'::VARCHAR,
        COUNT(*)::INTEGER,
        'LOW'::VARCHAR
    FROM silver.silver_invoice
    WHERE _is_current = TRUE
    AND amount_total = 0
    AND (p_batch_id IS NULL OR _source_batch_id = p_batch_id)
    HAVING COUNT(*) > 0
    
    UNION ALL
    
    -- Check 5: Missing dates
    SELECT 
        'Missing invoice dates'::VARCHAR,
        COUNT(*)::INTEGER,
        'MEDIUM'::VARCHAR
    FROM silver.silver_invoice
    WHERE _is_current = TRUE
    AND invoice_date IS NULL
    AND (p_batch_id IS NULL OR _source_batch_id = p_batch_id)
    HAVING COUNT(*) > 0;
    
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION silver.sp_validate_data_quality IS 'Run data quality checks on silver layer';

-- ============================================================================
-- PART 7: STORED PROCEDURE - TRANSFORMATION STATISTICS
-- ============================================================================

CREATE OR REPLACE FUNCTION silver.sp_get_transformation_stats(
    p_days INTEGER DEFAULT 7
)
RETURNS TABLE (
    batch_id VARCHAR,
    transformation_date TIMESTAMP,
    records_input INTEGER,
    records_output INTEGER,
    records_rejected INTEGER,
    success_rate NUMERIC,
    duration INTERVAL
) AS $$
BEGIN
    RETURN QUERY
    SELECT 
        ta.batch_id,
        ta.start_time,
        ta.records_input,
        ta.records_output,
        ta.records_rejected,
        CASE 
            WHEN ta.records_input > 0 THEN 
                ROUND((ta.records_output::NUMERIC / ta.records_input * 100), 2)
            ELSE 0
        END as success_rate,
        (ta.end_time - ta.start_time) as duration
    FROM silver.transformation_audit ta
    WHERE ta.start_time >= CURRENT_TIMESTAMP - (p_days || ' days')::INTERVAL
    AND ta.status = 'SUCCESS'
    ORDER BY ta.start_time DESC;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION silver.sp_get_transformation_stats IS 'Get transformation performance statistics';

-- ============================================================================
-- VERIFICATION QUERIES
-- ============================================================================

-- List all silver schema objects
SELECT 
    'Table' as object_type,
    table_name as object_name
FROM information_schema.tables
WHERE table_schema = 'silver'

UNION ALL

SELECT 
    'View' as object_type,
    table_name
FROM information_schema.views
WHERE table_schema = 'silver'

UNION ALL

SELECT 
    'Function' as object_type,
    routine_name
FROM information_schema.routines
WHERE routine_schema = 'silver'
ORDER BY object_type, object_name;

-- ============================================================================
-- SUMMARY AND NEXT STEPS
-- ============================================================================

DO $$
BEGIN
    RAISE NOTICE '';
    RAISE NOTICE '============================================================================';
    RAISE NOTICE 'SILVER LAYER SETUP COMPLETE - FINAL VERSION';
    RAISE NOTICE '============================================================================';
    RAISE NOTICE '';
    RAISE NOTICE 'Created Objects:';
    RAISE NOTICE '  Schema: silver';
    RAISE NOTICE '';
    RAISE NOTICE '  Tables:';
    RAISE NOTICE '    - silver_invoice (main data with SCD Type 2)';
    RAISE NOTICE '    - transformation_audit (ETL logs)';
    RAISE NOTICE '    - data_quality_issues (quality problems)';
    RAISE NOTICE '    - rejected_records (invalid data)';
    RAISE NOTICE '';
    RAISE NOTICE '  Views:';
    RAISE NOTICE '    - vw_current_invoices';
    RAISE NOTICE '    - vw_invoice_summary_by_status';
    RAISE NOTICE '    - vw_invoice_summary_by_salesperson';
    RAISE NOTICE '    - vw_data_quality_dashboard';
    RAISE NOTICE '';
    RAISE NOTICE '  Functions:';
    RAISE NOTICE '    - sp_transform_bronze_to_silver()';
    RAISE NOTICE '    - sp_validate_data_quality()';
    RAISE NOTICE '    - sp_get_transformation_stats()';
    RAISE NOTICE '';
    RAISE NOTICE 'Key Features:';
    RAISE NOTICE '  ✓ Handles duplicate invoice numbers';
    RAISE NOTICE '  ✓ Generates unique invoice_id (batch_id-record_id)';
    RAISE NOTICE '  ✓ Handles empty/null values with defaults';
    RAISE NOTICE '  ✓ Data quality scoring (0-100)';
    RAISE NOTICE '  ✓ SCD Type 2 for change tracking';
    RAISE NOTICE '  ✓ Comprehensive validation';
    RAISE NOTICE '';
    RAISE NOTICE 'Next Steps:';
    RAISE NOTICE '  1. Run Python ETL: python silver_layer_etl_fixed.py';
    RAISE NOTICE '  2. View data: SELECT * FROM silver.vw_current_invoices;';
    RAISE NOTICE '  3. Check quality: SELECT * FROM silver.sp_validate_data_quality();';
    RAISE NOTICE '  4. View stats: SELECT * FROM silver.sp_get_transformation_stats(7);';
    RAISE NOTICE '';
    RAISE NOTICE '============================================================================';
END $$;