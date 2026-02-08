-- ============================================================================
-- INCREMENTAL DATA LOAD STRATEGY WITH STAGING
-- Implements CDC (Change Data Capture) pattern for efficient data loading
-- ============================================================================

---\c Drugstoc_Pilot_DataWarehouse

-- ============================================================================
-- PART 1: CREATE STAGING TABLE
-- ============================================================================

-- Staging table (temporary landing zone for new data)
CREATE TABLE IF NOT EXISTS bronze.sales_staging (
    -- Same structure as bronze, but temporary
	
    -- Add all your invoice columns here based on webhook structure
	"Order Reference(name)" VARCHAR(100),
    "Customer(partner_id)" VARCHAR(255),
    "Creation Date(create_date)" VARCHAR(50),
    "Last Updated on(write_date)" VARCHAR(50),
    "Order Date(date_order)" VARCHAR(50),
    "Total(amount_total)" VARCHAR(50),
    "Salesperson(user_id)" VARCHAR(100),
    
    -- Staging metadata
    _stg_load_id VARCHAR(50),
    _stg_load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _stg_source VARCHAR(100),
    _stg_hash VARCHAR(64),  -- MD5 hash for change detection
    _stg_status VARCHAR(20) DEFAULT 'NEW',  -- NEW, PROCESSED, FAILED
    
    -- Original metadata from source
    _extract_timestamp TIMESTAMP,
    _source VARCHAR(100),
    _batch_id VARCHAR(50),
    _record_id INTEGER
);

-- Control table to track incremental loads
CREATE TABLE IF NOT EXISTS bronze.load_control_staging_sales (
    load_id SERIAL PRIMARY KEY,
    load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_name VARCHAR(100),
    last_extract_timestamp TIMESTAMP,
    last_batch_id VARCHAR(50),
    records_staged INTEGER,
    records_inserted INTEGER,
    records_updated INTEGER,
    records_deleted INTEGER,
    status VARCHAR(20), -- RUNNING, SUCCESS, FAILED
    error_message TEXT
);

-- ============================================================================
-- PART 2: MODIFY BRONZE TABLE FOR INCREMENTAL LOAD
-- ============================================================================

-- Add SCD Type 2 columns to bronze table (if not exists)
DO $$
BEGIN
    -- Add hash column for change detection
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns 
        WHERE table_schema = 'bronze' 
        AND table_name = 'bronze_sales' 
        AND column_name = '_row_hash'
    ) THEN
        ALTER TABLE bronze.bronze_sales 
        ADD COLUMN _row_hash VARCHAR(64);
    END IF;
    
    -- Add SCD columns
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns 
        WHERE table_schema = 'bronze' 
        AND table_name = 'bronze_sales' 
        AND column_name = '_is_current'
    ) THEN
        ALTER TABLE bronze.bronze_sales 
        ADD COLUMN _is_current BOOLEAN DEFAULT TRUE,
        ADD COLUMN _valid_from TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        ADD COLUMN _valid_to TIMESTAMP DEFAULT '9999-12-31'::TIMESTAMP,
        ADD COLUMN _change_type VARCHAR(10);  -- INSERT, UPDATE, DELETE
    END IF;
END $$;

-- ============================================================================
-- PART 3: HELPER FUNCTION - CALCULATE ROW HASH
-- ============================================================================

CREATE OR REPLACE FUNCTION bronze.calculate_row_hash_staging_sales(
    -- Add parameters for your business columns
    p_record_data JSONB
)
RETURNS VARCHAR AS $$
BEGIN
    -- Calculate MD5 hash of business columns (exclude metadata)
    RETURN MD5(p_record_data::TEXT);
END;
$$ LANGUAGE plpgsql IMMUTABLE;

-- ============================================================================
-- PART 4: INCREMENTAL LOAD PROCEDURE (MAIN)
-- ============================================================================

CREATE OR REPLACE FUNCTION bronze.sp_incremental_load_staging_sales(
    p_batch_id VARCHAR
)
RETURNS TABLE (
    inserts INTEGER,
    updates INTEGER,
    deletes INTEGER,
    unchanged INTEGER
) AS $$
DECLARE
    v_load_id INTEGER;
    v_last_load_timestamp TIMESTAMP;
    v_inserts INTEGER := 0;
    v_updates INTEGER := 0;
    v_deletes INTEGER := 0;
    v_unchanged INTEGER := 0;
BEGIN
    -- Initialize load control
    INSERT INTO bronze.load_control_staging_sales (
        source_name, last_batch_id, status
    )
    VALUES (
        'webhook_samuel_sales', p_batch_id, 'RUNNING'
    )
    RETURNING load_id INTO v_load_id;
    
    -- Get last successful load timestamp
    SELECT MAX(last_extract_timestamp) INTO v_last_load_timestamp
    FROM bronze.load_control_staging_sales
    WHERE status = 'SUCCESS' 
    AND source_name = 'webhook_samuel_sales';
    
    IF v_last_load_timestamp IS NULL THEN
        v_last_load_timestamp := '1900-01-01'::TIMESTAMP;
    END IF;
    
    -- ========================================================================
    -- STEP 1: IDENTIFY NEW RECORDS (Inserts)
    -- ========================================================================
    
    INSERT INTO bronze.bronze_sales (
        -- Add your column mappings here
        _extract_timestamp,
        _source,
        _batch_id,
        _record_id,
        _row_hash,
        _is_current,
        _valid_from,
        _change_type
    )
    SELECT 
        s._extract_timestamp,
        s._source,
        s._batch_id,
        s._record_id,
        s._stg_hash,
        TRUE,
        CURRENT_TIMESTAMP,
        'INSERT'
    FROM bronze.sales_staging as s
    WHERE NOT EXISTS (
        SELECT 1 
        FROM bronze.bronze_sales as b
        WHERE b._batch_id = s._batch_id
        AND b._record_id = s._record_id
        AND b._is_current = TRUE
    );
    
    GET DIAGNOSTICS v_inserts = ROW_COUNT;
    
    -- ========================================================================
    -- STEP 2: IDENTIFY CHANGED RECORDS (Updates - SCD Type 2)
    -- ========================================================================
    
    -- Expire old records
    UPDATE bronze.bronze_sales as b
    SET 
        _is_current = FALSE,
        _valid_to = CURRENT_TIMESTAMP
    FROM bronze.sales_staging as s
    WHERE b._record_id = s._record_id
    AND b._is_current = TRUE
    AND b._row_hash != s._stg_hash;  -- Data has changed
    
    -- Insert new versions
    INSERT INTO bronze.bronze_sales (
        _extract_timestamp,
        _source,
        _batch_id,
        _record_id,
        _row_hash,
        _is_current,
        _valid_from,
        _change_type
    )
    SELECT 
        s._extract_timestamp,
        s._source,
        s._batch_id,
        s._record_id,
        s._stg_hash,
        TRUE,
        CURRENT_TIMESTAMP,
        'UPDATE'
    FROM bronze.sales_staging as s
    INNER JOIN bronze.bronze_sales as b 
        ON b._record_id = s._record_id
        AND b._is_current = FALSE  -- Just expired
        AND b._valid_to = CURRENT_TIMESTAMP
    WHERE s._stg_hash != b._row_hash;
    
    GET DIAGNOSTICS v_updates = ROW_COUNT;
    
    -- ========================================================================
    -- STEP 3: IDENTIFY DELETED RECORDS (Soft Delete)
    -- ========================================================================
    
    UPDATE bronze.bronze_sales b
    SET 
        _is_current = FALSE,
        _valid_to = CURRENT_TIMESTAMP,
        _change_type = 'DELETE'
    WHERE _is_current = TRUE
    AND NOT EXISTS (
        SELECT 1 
        FROM bronze.sales_staging as s
        WHERE s._record_id = b._record_id
    )
    AND _batch_id = p_batch_id;
    
    GET DIAGNOSTICS v_deletes = ROW_COUNT;
    
    -- Count unchanged records
    SELECT COUNT(*) INTO v_unchanged
    FROM bronze.sales_staging as s
    INNER JOIN bronze.bronze_sales b 
        ON b._record_id = s._record_id
        AND b._is_current = TRUE
    WHERE s._stg_hash = b._row_hash;
    
    -- Update load control
    UPDATE bronze.load_control_staging_sales
    SET 
        last_extract_timestamp = (SELECT MAX(_extract_timestamp) FROM bronze.sales_staging),
        records_inserted = v_inserts,
        records_updated = v_updates,
        records_deleted = v_deletes,
        records_staged = (SELECT COUNT(*) FROM bronze.sales_staging),
        status = 'SUCCESS'
    WHERE load_id = v_load_id;
    
    -- Clear staging table
    DELETE FROM bronze.sales_staging;
    
    RETURN QUERY SELECT v_inserts, v_updates, v_deletes, v_unchanged;
    
EXCEPTION WHEN OTHERS THEN
    -- Log error
    UPDATE bronze.load_control_staging_sales
    SET 
        status = 'FAILED',
        error_message = SQLERRM
    WHERE load_id = v_load_id;
    
    RAISE;
END;
$$ LANGUAGE plpgsql;

-- ============================================================================
-- PART 5: LOAD DATA TO STAGING (Called from Python)
-- ============================================================================

CREATE OR REPLACE FUNCTION bronze.sp_load_to_staging_sales(
    p_batch_id VARCHAR
)
RETURNS INTEGER AS $$
DECLARE
    v_records_loaded INTEGER;
BEGIN
    -- Clear staging
    DELETE FROM bronze.sales_staging;
    
    -- This would typically be called from Python after extracting from webhook
    -- Python loads the DataFrame directly to bronze.sales_staging
    -- This procedure just counts the records
    
    SELECT COUNT(*) INTO v_records_loaded
    FROM bronze.sales_staging;
    
    RETURN v_records_loaded;
END;
$$ LANGUAGE plpgsql;

-- ============================================================================
-- PART 6: GET INCREMENTAL LOAD HISTORY
-- ============================================================================

CREATE OR REPLACE FUNCTION bronze.sp_get_load_history_staging_sales(
    p_days INTEGER DEFAULT 30
)
RETURNS TABLE (
    load_id INTEGER,
    load_timestamp TIMESTAMP,
    source_name VARCHAR,
    records_staged INTEGER,
    records_inserted INTEGER,
    records_updated INTEGER,
    records_deleted INTEGER,
    status VARCHAR,
    duration INTERVAL
) AS $$
BEGIN
    RETURN QUERY
    SELECT 
        lc.load_id,
        lc.load_timestamp,
        lc.source_name,
        lc.records_staged,
        lc.records_inserted,
        lc.records_updated,
        lc.records_deleted,
        lc.status,
        CASE 
            WHEN lc.status = 'SUCCESS' THEN 
                lc.load_timestamp - LAG(lc.load_timestamp) OVER (ORDER BY lc.load_timestamp)
            ELSE NULL
        END as duration
    FROM bronze.load_control_staging_sales as lc
    WHERE lc.load_timestamp >= CURRENT_TIMESTAMP - (p_days || ' days')::INTERVAL
    ORDER BY lc.load_timestamp DESC;
END;
$$ LANGUAGE plpgsql;

-- ============================================================================
-- PART 7: VIEW CURRENT STATE
-- ============================================================================

CREATE OR REPLACE VIEW bronze.vw_current_sales AS
SELECT *
FROM bronze.bronze_sales
WHERE _is_current = TRUE;

-- View showing change history
CREATE OR REPLACE VIEW bronze.vw_sales_history AS
SELECT 
    _record_id,
    _change_type,
    _valid_from,
    _valid_to,
    _batch_id,
    CASE 
        WHEN _valid_to = '9999-12-31'::TIMESTAMP THEN 'CURRENT'
        ELSE 'HISTORICAL'
    END as record_status
FROM bronze.bronze_sales
ORDER BY _record_id, _valid_from DESC;

-- ============================================================================
-- USAGE EXAMPLES
-- ============================================================================

/*
-- Example workflow from Python:

1. Extract data from webhook
2. Calculate hash for each row
3. Load to staging:
   df.to_sql('sales_staging', engine, schema='bronze', if_exists='append')
   
4. Run incremental load:
   SELECT * FROM bronze.sp_incremental_load_staging_sales('20260106123000');
   
5. Check results:
   SELECT * FROM bronze.sp_get_load_history_staging_sales(7);
   
6. View current state:
   SELECT * FROM bronze.vw_current_sales;
   
7. View history for a specific record:
   SELECT * FROM bronze.vw_sales_history WHERE _record_id = 123;
*/

-- ============================================================================
-- VERIFICATION QUERIES
-- ============================================================================

-- Check staging setup
SELECT table_name 
FROM information_schema.tables 
WHERE table_schema = 'bronze'
ORDER BY table_name;

-- Check procedures
SELECT routine_name 
FROM information_schema.routines
WHERE routine_schema = 'bronze'
AND routine_type = 'FUNCTION'
ORDER BY routine_name;

-- ============================================================================
-- SUMMARY
-- ============================================================================

DO $$
BEGIN
    RAISE NOTICE '';
    RAISE NOTICE '============================================================================';
    RAISE NOTICE 'INCREMENTAL LOAD SETUP COMPLETE!';
    RAISE NOTICE '============================================================================';
    RAISE NOTICE 'Created:';
    RAISE NOTICE '  - bronze schema';
    RAISE NOTICE '  - bronze.sales_staging (staging table)';
    RAISE NOTICE '  - bronze.load_control_staging_sales (tracking table)';
    RAISE NOTICE '  - bronze.sp_incremental_load_staging_sales() (main procedure)';
    RAISE NOTICE '  - bronze.sp_get_load_history_staging_sales() (history viewer)';
    RAISE NOTICE '  - bronze.vw_current_sales (current data view)';
    RAISE NOTICE '  - bronze.vw_sales_history (change history view)';
    RAISE NOTICE '';
    RAISE NOTICE 'Workflow:';
    RAISE NOTICE '  1. Load data to bronze.sales_staging (from Python)';
    RAISE NOTICE '  2. Run: SELECT * FROM bronze.sp_incremental_load_staging_sales(batch_id);';
    RAISE NOTICE '  3. Check: SELECT * FROM bronze.vw_current_sales;';
    RAISE NOTICE '============================================================================';
END $$;