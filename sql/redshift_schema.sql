-- ============================================================
-- Redshift Schema: Data Pipeline Tables
-- Distribution keys and sort keys optimised for analytical queries
-- ============================================================

-- ------------------------------------
-- Raw events staging table
-- ------------------------------------
CREATE TABLE IF NOT EXISTS public.stg_pipeline_events (
    record_id         VARCHAR(64)     NOT NULL,
    source_system     VARCHAR(50)     NOT NULL,
    event_type        VARCHAR(100),
    payload           SUPER,
    ingestion_timestamp TIMESTAMP     NOT NULL,
    processing_date   DATE            NOT NULL,
    processing_timestamp TIMESTAMP    NOT NULL
)
DISTSTYLE KEY
DISTKEY (source_system)
SORTKEY (processing_date, ingestion_timestamp);

-- ------------------------------------
-- Production events table (UPSERT target)
-- ------------------------------------
CREATE TABLE IF NOT EXISTS public.pipeline_events (
    record_id         VARCHAR(64)     NOT NULL,
    source_system     VARCHAR(50)     NOT NULL,
    event_type        VARCHAR(100),
    payload           SUPER,
    ingestion_timestamp TIMESTAMP     NOT NULL,
    processing_date   DATE            NOT NULL,
    processing_timestamp TIMESTAMP    NOT NULL,
    created_at        TIMESTAMP       DEFAULT GETDATE()
)
DISTSTYLE KEY
DISTKEY (source_system)
COMPOUND SORTKEY (processing_date, source_system, ingestion_timestamp);

-- ------------------------------------
-- Pipeline audit log
-- ------------------------------------
CREATE TABLE IF NOT EXISTS public.pipeline_audit_log (
    audit_id          BIGINT IDENTITY(1,1),
    job_name          VARCHAR(200)    NOT NULL,
    run_id            VARCHAR(100),
    stage             VARCHAR(50)     NOT NULL,  -- INGEST/TRANSFORM/LOAD
    status            VARCHAR(20)     NOT NULL,  -- SUCCESS/FAILED/RUNNING
    records_read      BIGINT          DEFAULT 0,
    records_written   BIGINT          DEFAULT 0,
    records_failed    BIGINT          DEFAULT 0,
    started_at        TIMESTAMP       NOT NULL,
    completed_at      TIMESTAMP,
    error_message     VARCHAR(2000),
    created_at        TIMESTAMP       DEFAULT GETDATE()
)
DISTSTYLE ALL
SORTKEY (started_at);

-- ------------------------------------
-- Data quality results
-- ------------------------------------
CREATE TABLE IF NOT EXISTS public.data_quality_results (
    check_id          BIGINT IDENTITY(1,1),
    job_name          VARCHAR(200)    NOT NULL,
    check_name        VARCHAR(200)    NOT NULL,
    table_name        VARCHAR(200)    NOT NULL,
    check_type        VARCHAR(50)     NOT NULL,  -- NULL_CHECK/SCHEMA/REFERENTIAL/THRESHOLD
    expected_value    VARCHAR(500),
    actual_value      VARCHAR(500),
    passed            BOOLEAN         NOT NULL,
    run_date          DATE            NOT NULL,
    checked_at        TIMESTAMP       DEFAULT GETDATE()
)
DISTSTYLE ALL
SORTKEY (run_date, passed);

-- ------------------------------------
-- Athena-compatible views (for S3 query layer)
-- ------------------------------------
-- Note: These correspond to Athena views defined in athena_views.sql
-- Redshift materialised view for cross-layer analytics
CREATE MATERIALIZED VIEW public.mv_daily_event_summary AS
SELECT
    processing_date,
    source_system,
    event_type,
    COUNT(*)                AS event_count,
    MIN(ingestion_timestamp) AS earliest_event,
    MAX(ingestion_timestamp) AS latest_event
FROM public.pipeline_events
GROUP BY 1, 2, 3;
