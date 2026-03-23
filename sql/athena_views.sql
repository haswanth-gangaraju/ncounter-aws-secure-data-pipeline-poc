-- ============================================================
-- Athena Views — S3 Curated & Refined Zone Query Layer
-- Enables serverless SQL access without Redshift cluster load
-- ============================================================

-- Create Glue Data Catalog database
-- CREATE DATABASE IF NOT EXISTS data_pipeline_catalog;

-- ------------------------------------
-- View: Latest curated data
-- Partitioned by processing_date / source_system for partition pruning
-- ------------------------------------
CREATE OR REPLACE VIEW data_pipeline_catalog.v_curated_events AS
SELECT
    record_id,
    source_system,
    event_type,
    payload,
    ingestion_timestamp,
    processing_date,
    processing_timestamp
FROM "data_pipeline_catalog"."curated_events"
WHERE processing_date >= DATE_ADD('day', -7, CURRENT_DATE);

-- ------------------------------------
-- View: Daily event counts per source
-- Useful for pipeline monitoring dashboards
-- ------------------------------------
CREATE OR REPLACE VIEW data_pipeline_catalog.v_daily_source_counts AS
SELECT
    processing_date,
    source_system,
    COUNT(*) AS event_count
FROM "data_pipeline_catalog"."curated_events"
GROUP BY 1, 2
ORDER BY 1 DESC, 3 DESC;

-- ------------------------------------
-- View: Data quality summary
-- Shows null rates and record counts per source
-- ------------------------------------
CREATE OR REPLACE VIEW data_pipeline_catalog.v_data_quality_summary AS
SELECT
    processing_date,
    source_system,
    COUNT(*)                                          AS total_records,
    COUNT(CASE WHEN record_id IS NULL THEN 1 END)    AS null_record_ids,
    COUNT(CASE WHEN payload IS NULL THEN 1 END)      AS null_payloads,
    ROUND(
        COUNT(CASE WHEN record_id IS NOT NULL THEN 1 END) * 100.0 / COUNT(*), 2
    )                                                 AS completeness_pct
FROM "data_pipeline_catalog"."curated_events"
GROUP BY 1, 2
ORDER BY 1 DESC;

-- ------------------------------------
-- Sample analytical query: Event throughput by hour
-- ------------------------------------
-- SELECT
--     DATE_TRUNC('hour', ingestion_timestamp) AS event_hour,
--     source_system,
--     COUNT(*) AS events_per_hour
-- FROM data_pipeline_catalog.v_curated_events
-- WHERE processing_date = CURRENT_DATE
-- GROUP BY 1, 2
-- ORDER BY 1, 3 DESC;
