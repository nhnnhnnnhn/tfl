-- =============================================================================
-- sql/ddl_raw_tables.sql
--
-- Run once to create the RAW schema and its ingestion tables.
-- Assumes the database already exists (set SNOWFLAKE_DATABASE in .env).
--
-- Execute with: snowsql -f sql/ddl_raw_tables.sql
-- Or paste into a Snowflake worksheet.
-- =============================================================================

-- Switch to the correct database and create the RAW schema if missing.
-- (Change TFL_DB to match your SNOWFLAKE_DATABASE value.)
USE DATABASE TFL_DB;

CREATE SCHEMA IF NOT EXISTS RAW
    COMMENT = 'Landing zone for raw data ingested directly from source APIs.';

USE SCHEMA RAW;


-- ---------------------------------------------------------------------------
-- raw_tfl_line_status
--
-- One row per (line × status period).  A line can have multiple concurrent
-- disruptions, so the grain is (line_id, ingestion_timestamp, status_severity).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw_tfl_line_status (
    -- Business columns
    line_id                      VARCHAR(100)    NOT NULL  COMMENT 'TfL line identifier, e.g. "central"',
    line_name                    VARCHAR(200)              COMMENT 'Human-readable line name, e.g. "Central"',
    mode_name                    VARCHAR(100)              COMMENT 'Transport mode, e.g. "tube"',
    status_severity              NUMBER(5, 0)              COMMENT 'Numeric severity code (10 = Good Service)',
    status_severity_description  VARCHAR(200)              COMMENT 'Human-readable severity, e.g. "Good Service"',
    reason                       VARCHAR(2000)             COMMENT 'Disruption reason text; NULL when no disruption',

    -- Raw payload — keep for reprocessing / auditing
    raw_payload                  VARIANT                   COMMENT 'Full JSON object for this line as received from TfL',

    -- Ingestion metadata
    source_endpoint              VARCHAR(500)              COMMENT 'TfL API path used to fetch this record',
    ingestion_timestamp          TIMESTAMP_TZ  NOT NULL    COMMENT 'UTC timestamp when the API call was made',
    load_date                    DATE          NOT NULL    COMMENT 'Calendar date of the ingestion run (partition helper)'
)
COMMENT = 'Raw TfL line status; loaded by the Python ingestion service.'
CLUSTER BY (ingestion_timestamp);


-- ---------------------------------------------------------------------------
-- raw_tfl_arrivals
--
-- One row per vehicle arrival prediction.  Predictions change every ~30s so
-- consecutive runs will produce overlapping data — dbt de-duplication lives
-- in the STAGING layer.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw_tfl_arrivals (
    -- Business columns
    prediction_id                VARCHAR(100)              COMMENT 'TfL prediction identifier',
    vehicle_id                   VARCHAR(100)              COMMENT 'Vehicle / train identifier',
    naptan_id                    VARCHAR(100)              COMMENT 'NaPTAN stop point ID',
    station_name                 VARCHAR(300)              COMMENT 'Human-readable station name',
    line_id                      VARCHAR(100)              COMMENT 'TfL line identifier',
    line_name                    VARCHAR(200)              COMMENT 'Human-readable line name',
    platform_name                VARCHAR(300)              COMMENT 'Platform / direction description',
    direction                    VARCHAR(100)              COMMENT '"inbound" or "outbound"',
    destination_name             VARCHAR(300)              COMMENT 'Terminal destination name',
    time_to_station_secs         NUMBER(10, 0)             COMMENT 'Seconds until the vehicle reaches this stop',
    current_location             VARCHAR(300)              COMMENT 'Last known location description',
    towards                      VARCHAR(300)              COMMENT 'Direction label shown to passengers',
    expected_arrival             TIMESTAMP_TZ              COMMENT 'Predicted arrival date/time (UTC)',

    -- Raw payload
    raw_payload                  VARIANT                   COMMENT 'Full JSON prediction object as received from TfL',

    -- Ingestion metadata
    source_endpoint              VARCHAR(500)              COMMENT 'TfL API path used to fetch this record',
    ingestion_timestamp          TIMESTAMP_TZ  NOT NULL    COMMENT 'UTC timestamp when the API call was made',
    load_date                    DATE          NOT NULL    COMMENT 'Calendar date of the ingestion run'
)
COMMENT = 'Raw TfL arrival predictions; loaded by the Python ingestion service.'
CLUSTER BY (ingestion_timestamp);
