-- ============================================================================
-- INCREMENTAL DATA LOAD STRATEGY WITH STAGING - SALES
-- Implements CDC (Change Data Capture) pattern for efficient data loading
-- ============================================================================

-- ============================================================================
-- PART 1: CREATE STAGING TABLE
-- ============================================================================

CREATE TABLE IF NOT EXISTS bronze.sales_staging (
    "Order Reference(name)" VARCHAR(100),
    "Customer(partner_id)" VARCHAR(255),
    "Creation Date(create_date)" VARCHAR(50),
    "Last Updated on(write_date)" VARCHAR(50),
    "Order Date(date_order)" VARCHAR(50),
    "Total(amount_total)" VARCHAR(50),
    "Salesperson(user_id)" VARCHAR(100),

    _stg_load_id VARCHAR(50),
    _stg_load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _stg_source VARCHAR(100),
    _stg_hash VARCHAR(64),
    _stg_status VARCHAR(20) DEFAULT 'NEW',

    _extract_timestamp TIMESTAMP,
    _source VARCHAR(100),
    _batch_id VARCHAR(50),
    _record_id INTEGER
);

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
    status VARCHAR(20),
    error_message TEXT
);

-- ============================================================================
-- PART 2: MODIFY BRONZE TABLE FOR INCREMENTAL LOAD
-- ============================================================================

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'bronze'
        AND table_name = 'bronze_sales'
        AND column_name = '_row_hash'
    ) THEN
        ALTER TABLE bronze.bronze_sales
        ADD COLUMN _row_hash VARCHAR(64);
    END IF;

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
        ADD COLUMN _change_type VARCHAR(10);
    END IF;
END $$;

-- ============================================================================
-- PART 3: HELPER FUNCTION - CALCULATE ROW HASH
-- ============================================================================

CREATE OR REPLACE FUNCTION bronze.calculate_row_hash_staging_sales(
    p_record_data JSONB
)
RETURNS VARCHAR AS $$
BEGIN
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
    INSERT INTO bronze.load_control_staging_sales (
        source_name, last_batch_id, status
    )
    VALUES (
        'webhook_sales', p_batch_id, 'RUNNING'
    )
    RETURNING load_id INTO v_load_id;

    SELECT MAX(last_extract_timestamp) INTO v_last_load_timestamp
    FROM bronze.load_control_staging_sales
    WHERE status = 'SUCCESS'
    AND source_name = 'webhook_sales';

    IF v_last_load_timestamp IS NULL THEN
        v_last_load_timestamp := '1900-01-01'::TIMESTAMP;
    END IF;

    -- STEP 1: NEW RECORDS
    INSERT INTO bronze.bronze_sales (
        _extract_timestamp, _source, _batch_id, _record_id,
        _row_hash, _is_current, _valid_from, _change_type
    )
    SELECT
        s._extract_timestamp, s._source, s._batch_id, s._record_id,
        s._stg_hash, TRUE, CURRENT_TIMESTAMP, 'INSERT'
    FROM bronze.sales_staging as s
    WHERE NOT EXISTS (
        SELECT 1
        FROM bronze.bronze_sales as b
        WHERE b._batch_id = s._batch_id
        AND b._record_id = s._record_id
        AND b._is_current = TRUE
    );

    GET DIAGNOSTICS v_inserts = ROW_COUNT;

    -- STEP 2: UPDATES (SCD Type 2)
    UPDATE bronze.bronze_sales as b
    SET
        _is_current = FALSE,
        _valid_to = CURRENT_TIMESTAMP
    FROM bronze.sales_staging as s
    WHERE b._record_id = s._record_id
    AND b._is_current = TRUE
    AND b._row_hash != s._stg_hash;

    INSERT INTO bronze.bronze_sales (
        _extract_timestamp, _source, _batch_id, _record_id,
        _row_hash, _is_current, _valid_from, _change_type
    )
    SELECT
        s._extract_timestamp, s._source, s._batch_id, s._record_id,
        s._stg_hash, TRUE, CURRENT_TIMESTAMP, 'UPDATE'
    FROM bronze.sales_staging as s
    INNER JOIN bronze.bronze_sales as b
        ON b._record_id = s._record_id
        AND b._is_current = FALSE
        AND b._valid_to = CURRENT_TIMESTAMP
    WHERE s._stg_hash != b._row_hash;

    GET DIAGNOSTICS v_updates = ROW_COUNT;

    -- STEP 3: DELETES (Soft)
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

    SELECT COUNT(*) INTO v_unchanged
    FROM bronze.sales_staging as s
    INNER JOIN bronze.bronze_sales b
        ON b._record_id = s._record_id
        AND b._is_current = TRUE
    WHERE s._stg_hash = b._row_hash;

    UPDATE bronze.load_control_staging_sales
    SET
        last_extract_timestamp = (SELECT MAX(_extract_timestamp) FROM bronze.sales_staging),
        records_inserted = v_inserts,
        records_updated = v_updates,
        records_deleted = v_deletes,
        records_staged = (SELECT COUNT(*) FROM bronze.sales_staging),
        status = 'SUCCESS'
    WHERE load_id = v_load_id;

    DELETE FROM bronze.sales_staging;

    RETURN QUERY SELECT v_inserts, v_updates, v_deletes, v_unchanged;

EXCEPTION WHEN OTHERS THEN
    UPDATE bronze.load_control_staging_sales
    SET
        status = 'FAILED',
        error_message = SQLERRM
    WHERE load_id = v_load_id;

    RAISE;
END;
$$ LANGUAGE plpgsql;

-- ============================================================================
-- PART 5: LOAD DATA TO STAGING
-- ============================================================================

CREATE OR REPLACE FUNCTION bronze.sp_load_to_staging_sales(
    p_batch_id VARCHAR
)
RETURNS INTEGER AS $$
DECLARE
    v_records_loaded INTEGER;
BEGIN
    DELETE FROM bronze.sales_staging;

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
-- SUMMARY
-- ============================================================================

DO $$
BEGIN
    RAISE NOTICE '';
    RAISE NOTICE '============================================================================';
    RAISE NOTICE 'INCREMENTAL LOAD SETUP COMPLETE - SALES';
    RAISE NOTICE '============================================================================';
    RAISE NOTICE 'Created:';
    RAISE NOTICE '  - bronze.sales_staging (staging table)';
    RAISE NOTICE '  - bronze.load_control_staging_sales (tracking table)';
    RAISE NOTICE '  - bronze.sp_incremental_load_staging_sales() (main procedure)';
    RAISE NOTICE '  - bronze.sp_get_load_history_staging_sales() (history viewer)';
    RAISE NOTICE '  - bronze.vw_current_sales (current data view)';
    RAISE NOTICE '  - bronze.vw_sales_history (change history view)';
    RAISE NOTICE '============================================================================';
END $$;
