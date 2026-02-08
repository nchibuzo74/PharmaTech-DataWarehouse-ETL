-- ============================================================================
-- ESSENTIAL STORED PROCEDURES FOR BRONZE LAYER
-- After data is loaded, these procedures help process and move data forward
-- ============================================================================

-- Connect to database
---\c Pilot

-- ============================================================================
-- 1. DEDUPLICATION PROCEDURE
-- Removes duplicate records based on business keys
-- ============================================================================

CREATE OR REPLACE FUNCTION bronze.sp_deduplicate_sales(
    p_batch_id VARCHAR DEFAULT NULL
)
RETURNS TABLE (
    duplicates_found INTEGER,
    duplicates_removed INTEGER
) AS $$
DECLARE
    v_duplicates_found_sales INTEGER;
    v_duplicates_removed_sales INTEGER;
BEGIN
    -- Create temp table with duplicates
    CREATE TEMP TABLE temp_duplicates_sales AS
    SELECT 
        -- Adjust these columns based on your actual business keys
        -- invoice_id, invoice_number, etc.
        _record_id,
        ROW_NUMBER() OVER (
            PARTITION BY 
                -- Add your business key columns here
                -- Example: invoice_number, invoice_date
                _batch_id  -- placeholder
            ORDER BY _extract_timestamp DESC
        ) as row_num
    FROM bronze.bronze_sales
    WHERE (p_batch_id IS NULL OR _batch_id = p_batch_id);
    
    -- Count duplicates
    SELECT COUNT(*) INTO v_duplicates_found_sales
    FROM temp_duplicates_sales
    WHERE row_num > 1;
    
    -- Remove duplicates (keep the latest)
    DELETE FROM bronze.bronze_sales
    WHERE _record_id IN (
        SELECT _record_id 
        FROM temp_duplicates_sales 
        WHERE row_num > 1
    );
    
    GET DIAGNOSTICS v_duplicates_removed_sales = ROW_COUNT;
    
    -- Log the action
    INSERT INTO bronze.data_quality_checks_sales (
        batch_id, table_name, check_type,
        check_description, records_affected, severity
    )
    VALUES (
        p_batch_id, 'bronze_sales', 'DEDUPLICATION',
        'Removed duplicate records', v_duplicates_removed_sales, 'MEDIUM'
    );
    
    DROP TABLE temp_duplicates_sales;
    
    RETURN QUERY SELECT v_duplicates_found_sales, v_duplicates_removed_sales;
END;
$$ LANGUAGE plpgsql;

-- Usage: SELECT * FROM bronze.sp_deduplicate_sales('20260106123000');

-- ============================================================================
-- 2. DATA QUALITY VALIDATION PROCEDURE
-- Validates data quality and logs issues
-- ============================================================================

CREATE OR REPLACE FUNCTION bronze.sp_validate_data_quality_sales(
    p_batch_id VARCHAR
)
RETURNS TABLE (
    check_type VARCHAR,
    issues_found INTEGER,
    severity VARCHAR
) AS $$
DECLARE
    v_null_count INTEGER;
    v_duplicate_count INTEGER;
    v_invalid_count INTEGER;
BEGIN
    -- Check 1: Null values in critical fields
    SELECT COUNT(*) INTO v_null_count
    FROM bronze.bronze_sales
    WHERE _batch_id = p_batch_id
    AND (
        -- Add your critical columns here
        -- Example: invoice_id IS NULL OR customer_name IS NULL
        _source IS NULL OR _batch_id IS NULL
    );
    
    IF v_null_count > 0 THEN
        INSERT INTO bronze.data_quality_checks_sales (
            batch_id, table_name, check_type,
            check_description, records_affected, severity
        )
        VALUES (
            p_batch_id, 'bronze_sales', 'NULL_CHECK',
            'Found NULL values in critical columns', v_null_count, 'HIGH'
        );
    END IF;
    
    -- Check 2: Duplicate records
    SELECT COUNT(*) INTO v_duplicate_count
    FROM (
        SELECT 
            COUNT(*) as cnt
        FROM bronze.bronze_sales
        WHERE _batch_id = p_batch_id
        GROUP BY 
            -- Add your business key columns
            _record_id  -- placeholder
        HAVING COUNT(*) > 1
    ) t;
    
    IF v_duplicate_count > 0 THEN
        INSERT INTO bronze.data_quality_checks_sales (
            batch_id, table_name, check_type,
            check_description, records_affected, severity
        )
        VALUES (
            p_batch_id, 'bronze_sales', 'DUPLICATE_CHECK',
            'Found duplicate records', v_duplicate_count_sales, 'MEDIUM'
        );
    END IF;
    
    -- Check 3: Invalid data formats (customize based on your fields)
    -- Example: Invalid dates, negative amounts, etc.
    v_invalid_count := 0;
    
    -- Return results
    RETURN QUERY
    SELECT 
        dqc.check_type::VARCHAR,
        dqc.records_affected,
        dqc.severity::VARCHAR
    FROM bronze.data_quality_checks_sales dqc
    WHERE dqc.batch_id = p_batch_id
    ORDER BY dqc.check_timestamp DESC;
END;
$$ LANGUAGE plpgsql;

-- Usage: SELECT * FROM bronze.sp_validate_data_quality_sales('20260106123000');

-- ============================================================================
-- 3. PROMOTE TO SILVER LAYER PROCEDURE
-- Moves clean data from bronze to silver layer
-- ============================================================================

-- First, create silver schema and table
CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.silver_sales (
    -- Business columns (customize based on your data)
    order_id VARCHAR(100) PRIMARY KEY,
    -- Add your other business columns here
    
    -- Silver layer metadata
    _source_batch_id VARCHAR(50),
    _promoted_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _is_current BOOLEAN DEFAULT TRUE,
    _valid_from TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _valid_to TIMESTAMP DEFAULT '9999-12-31'::TIMESTAMP
);

-- Promotion procedure
CREATE OR REPLACE FUNCTION bronze.sp_promote_to_silver_sales(
    p_batch_id VARCHAR
)
RETURNS TABLE (
    records_promoted INTEGER,
    records_rejected INTEGER
) AS $$
DECLARE
    v_promoted INTEGER := 0;
    v_rejected INTEGER := 0;
BEGIN
    -- Insert clean records into silver layer
    -- Customize the SELECT based on your actual columns
    INSERT INTO silver.silver_invoice (
        order_id,
        -- Add your columns here
        _source_batch_id
    )
    SELECT 
        -- Map your bronze columns to silver columns here
        -- Perform any transformations needed
        -- CAST(bronze_column AS TYPE) as silver_column,
        _batch_id::VARCHAR as order_id,  -- placeholder
        _batch_id
    FROM bronze.bronze_sales
    WHERE _batch_id = p_batch_id
    -- Add quality filters
    AND _source IS NOT NULL
    AND _batch_id IS NOT NULL
    ON CONFLICT (order_id) DO UPDATE
    SET 
        -- Update existing records if needed
        _source_batch_id = EXCLUDED._source_batch_id,
        _promoted_timestamp = CURRENT_TIMESTAMP;
    
    GET DIAGNOSTICS v_promoted = ROW_COUNT;
    
    -- Count rejected records
    SELECT COUNT(*) INTO v_rejected
    FROM bronze.bronze_sales
    WHERE _batch_id = p_batch_id
    AND (_source IS NULL OR _batch_id IS NULL);
    
    -- Log promotion
    INSERT INTO bronze.etl_audit_log_sales (
        batch_id, pipeline_name, start_time, end_time,
        status, records_extracted, records_loaded
    )
    VALUES (
        p_batch_id, 'bronze_to_silver_sales', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
        'SUCCESS', v_promoted + v_rejected, v_promoted
    );
    
    RETURN QUERY SELECT v_promoted, v_rejected;
END;
$$ LANGUAGE plpgsql;

-- Usage: SELECT * FROM bronze.sp_promote_to_silver_sales('20260106123000');

-- ============================================================================
-- 4. ARCHIVE OLD DATA PROCEDURE
-- Archives or deletes old bronze data after successful promotion
-- ============================================================================

CREATE TABLE IF NOT EXISTS bronze.bronze_sales_archive (
    LIKE bronze.bronze_sales INCLUDING ALL,
    _archived_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE OR REPLACE FUNCTION bronze.sp_archive_old_batches(
    p_days_to_keep INTEGER DEFAULT 30
)
RETURNS TABLE (
    batches_archived INTEGER,
    records_archived INTEGER
) AS $$
DECLARE
    v_batches INTEGER;
    v_records INTEGER;
    v_cutoff_date TIMESTAMP;
BEGIN
    v_cutoff_date := CURRENT_TIMESTAMP - (p_days_to_keep || ' days')::INTERVAL;
    
    -- Archive old data
    INSERT INTO bronze.bronze_sales_archive
    SELECT *, CURRENT_TIMESTAMP
    FROM bronze.bronze_sales
    WHERE _extract_timestamp < v_cutoff_date;
    
    GET DIAGNOSTICS v_records = ROW_COUNT;
    
    -- Count batches archived
    SELECT COUNT(DISTINCT _batch_id) INTO v_batches
    FROM bronze.bronze_sales_archive
    WHERE _archived_timestamp >= CURRENT_TIMESTAMP - INTERVAL '1 minute';
    
    -- Delete archived records from bronze
    DELETE FROM bronze.bronze_sales
    WHERE _extract_timestamp < v_cutoff_date;
    
    RETURN QUERY SELECT v_batches, v_records;
END;
$$ LANGUAGE plpgsql;

-- Usage: SELECT * FROM bronze.sp_archive_old_batches(30);

-- ============================================================================
-- 5. GET BATCH STATISTICS PROCEDURE
-- Returns comprehensive statistics about a batch
-- ============================================================================

CREATE OR REPLACE FUNCTION bronze.sp_get_batch_statistics_sales(
    p_batch_id VARCHAR DEFAULT NULL
)
RETURNS TABLE (
    batch_id VARCHAR,
    record_count BIGINT,
    first_record_time TIMESTAMP,
    last_record_time TIMESTAMP,
    source VARCHAR,
    quality_issues BIGINT,
    is_promoted BOOLEAN
) AS $$
BEGIN
    RETURN QUERY
    SELECT 
        bi._batch_id,
        COUNT(*) as record_count,
        MIN(bi._extract_timestamp) as first_record_time,
        MAX(bi._extract_timestamp) as last_record_time,
        bi._source,
        COALESCE(dq.issue_count, 0) as quality_issues,
        EXISTS(
            SELECT 1 
            FROM bronze.etl_audit_log_sales eal 
            WHERE eal.batch_id = bi._batch_id 
            AND eal.pipeline_name = 'bronze_to_silver_sales'
            AND eal.status = 'SUCCESS'
        ) as is_promoted
    FROM bronze.bronze_sales bi
    LEFT JOIN (
        SELECT 
            batch_id,
            COUNT(*) as issue_count
        FROM bronze.data_quality_checks_sales
        GROUP BY batch_id
    ) dq ON dq.batch_id = bi._batch_id
    WHERE (p_batch_id IS NULL OR bi._batch_id = p_batch_id)
    GROUP BY bi._batch_id, bi._source, dq.issue_count
    ORDER BY first_record_time DESC;
END;
$$ LANGUAGE plpgsql;

-- Usage: 
-- SELECT * FROM bronze.sp_get_batch_statistics_sales(); -- All batches
-- SELECT * FROM bronze.sp_get_batch_statistics_sales('20260106123000'); -- Specific batch

-- ============================================================================
-- 6. REPROCESS FAILED BATCH PROCEDURE
-- Reprocesses a batch that failed quality checks
-- ============================================================================

CREATE OR REPLACE FUNCTION bronze.sp_reprocess_batch_sales(
    p_batch_id VARCHAR
)
RETURNS TEXT AS $$
DECLARE
    v_result TEXT;
    v_quality_result RECORD;
    v_promotion_result RECORD;
BEGIN
    -- Step 1: Re-validate data quality
    v_result := 'Starting reprocess for batch ' || p_batch_id || E'\n';
    
    -- Step 2: Run quality checks
    v_result := v_result || 'Running quality checks...' || E'\n';
    FOR v_quality_result IN 
        SELECT * FROM bronze.sp_validate_data_quality_sales(p_batch_id)
    LOOP
        v_result := v_result || '  ' || v_quality_result.check_type || 
                   ': ' || v_quality_result.issues_found || ' issues' || E'\n';
    END LOOP;
    
    -- Step 3: Deduplicate
    v_result := v_result || 'Running deduplication...' || E'\n';
    SELECT * INTO v_quality_result
    FROM bronze.sp_deduplicate_invoices_sales(p_batch_id);
    v_result := v_result || '  Removed ' || 
               COALESCE(v_quality_result.duplicates_removed, 0) || ' duplicates' || E'\n';
    
    -- Step 4: Promote to silver
    v_result := v_result || 'Promoting to silver layer...' || E'\n';
    SELECT * INTO v_promotion_result 
    FROM bronze.sp_promote_to_silver_sales(p_batch_id);
    v_result := v_result || '  Promoted: ' || v_promotion_result.records_promoted || E'\n';
    v_result := v_result || '  Rejected: ' || v_promotion_result.records_rejected || E'\n';
    
    v_result := v_result || 'Reprocess completed successfully!';
    
    RETURN v_result;
END;
$$ LANGUAGE plpgsql;

-- Usage: SELECT bronze.sp_reprocess_batch('20260106123000');

-- ============================================================================
-- VERIFICATION QUERIES
-- ============================================================================

-- List all procedures
SELECT routine_name, routine_type
FROM information_schema.routines
WHERE routine_schema = 'bronze'
AND routine_type = 'FUNCTION'
ORDER BY routine_name;

-- Test procedures (examples)
-- SELECT * FROM bronze.sp_get_batch_statistics_sales();
-- SELECT * FROM bronze.sp_validate_data_quality_sales('20260106123000');

-- ============================================================================
-- SUMMARY
-- ============================================================================
-- Created procedures:
--   1. sp_deduplicate_invoices      - Remove duplicate records
--   2. sp_validate_data_quality     - Check data quality
--   3. sp_promote_to_silver         - Move data to silver layer
--   4. sp_archive_old_batches       - Archive old data
--   5. sp_get_batch_statistics      - Get batch stats
--   6. sp_reprocess_batch           - Reprocess failed batches
--
-- Typical workflow:
--   1. Load data to bronze (Python ETL)
--   2. Validate: SELECT * FROM bronze.sp_validate_data_quality('batch_id');
--   3. Deduplicate: SELECT * FROM bronze.sp_deduplicate_invoices('batch_id');
--   4. Promote: SELECT * FROM bronze.sp_promote_to_silver('batch_id');
--   5. Archive: SELECT * FROM bronze.sp_archive_old_batches(30);
-- ============================================================================