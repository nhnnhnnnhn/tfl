-- =============================================================================
-- sql/ddl_raw_tables.sql
--
-- Run once to create the raw schema and its ingestion tables in PostgreSQL.
--
-- Execute with: psql -h <host> -U <user> -d <dbname> -f sql/ddl_raw_tables.sql
-- Or paste into a psql session.
-- =============================================================================

-- Create the raw schema if it doesn't exist.
CREATE SCHEMA IF NOT EXISTS raw;

-- Add schema comment after creation.
COMMENT ON SCHEMA raw IS 'Landing zone for raw data ingested directly from source APIs.';


-- ---------------------------------------------------------------------------
-- raw.raw_tfl_line_status
--
-- One row per (line × status period).  A line can have multiple concurrent
-- disruptions, so the grain is (line_id, ingestion_timestamp, status_severity).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.raw_tfl_line_status (
    -- Business columns
    line_id                      VARCHAR(100)    NOT NULL,
    line_name                    VARCHAR(200),
    mode_name                    VARCHAR(100),
    status_severity              INTEGER,
    status_severity_description  VARCHAR(200),
    reason                       VARCHAR(2000),

    -- Raw payload — keep for reprocessing / auditing
    raw_payload                  JSONB,

    -- Ingestion metadata
    source_endpoint              VARCHAR(500),
    ingestion_timestamp          TIMESTAMPTZ     NOT NULL,
    load_date                    DATE            NOT NULL
);

COMMENT ON TABLE raw.raw_tfl_line_status IS 'Raw TfL line status; loaded by the Python ingestion service.';
COMMENT ON COLUMN raw.raw_tfl_line_status.line_id IS 'TfL line identifier, e.g. "central"';
COMMENT ON COLUMN raw.raw_tfl_line_status.line_name IS 'Human-readable line name, e.g. "Central"';
COMMENT ON COLUMN raw.raw_tfl_line_status.mode_name IS 'Transport mode, e.g. "tube"';
COMMENT ON COLUMN raw.raw_tfl_line_status.status_severity IS 'Numeric severity code (10 = Good Service)';
COMMENT ON COLUMN raw.raw_tfl_line_status.status_severity_description IS 'Human-readable severity, e.g. "Good Service"';
COMMENT ON COLUMN raw.raw_tfl_line_status.reason IS 'Disruption reason text; NULL when no disruption';
COMMENT ON COLUMN raw.raw_tfl_line_status.raw_payload IS 'Full JSON object for this line as received from TfL';
COMMENT ON COLUMN raw.raw_tfl_line_status.source_endpoint IS 'TfL API path used to fetch this record';
COMMENT ON COLUMN raw.raw_tfl_line_status.ingestion_timestamp IS 'UTC timestamp when the API call was made';
COMMENT ON COLUMN raw.raw_tfl_line_status.load_date IS 'Calendar date of the ingestion run (partition helper)';

-- Index to speed incremental queries on ingestion_timestamp.
CREATE INDEX IF NOT EXISTS idx_raw_line_status_ingestion_ts
    ON raw.raw_tfl_line_status (ingestion_timestamp);


-- ---------------------------------------------------------------------------
-- raw.raw_tfl_arrivals
--
-- One row per vehicle arrival prediction.  Predictions change every ~30s so
-- consecutive runs will produce overlapping data — dbt de-duplication lives
-- in the STAGING layer.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.raw_tfl_arrivals (
    -- Business columns
    prediction_id                VARCHAR(100),
    vehicle_id                   VARCHAR(100),
    naptan_id                    VARCHAR(100),
    station_name                 VARCHAR(300),
    line_id                      VARCHAR(100),
    line_name                    VARCHAR(200),
    platform_name                VARCHAR(300),
    direction                    VARCHAR(100),
    destination_name             VARCHAR(300),
    time_to_station_secs         INTEGER,
    current_location             VARCHAR(300),
    towards                      VARCHAR(300),
    expected_arrival             TIMESTAMPTZ,

    -- Raw payload
    raw_payload                  JSONB,

    -- Ingestion metadata
    source_endpoint              VARCHAR(500),
    ingestion_timestamp          TIMESTAMPTZ     NOT NULL,
    load_date                    DATE            NOT NULL
);

COMMENT ON TABLE raw.raw_tfl_arrivals IS 'Raw TfL arrival predictions; loaded by the Python ingestion service.';
COMMENT ON COLUMN raw.raw_tfl_arrivals.prediction_id IS 'TfL prediction identifier';
COMMENT ON COLUMN raw.raw_tfl_arrivals.vehicle_id IS 'Vehicle / train identifier';
COMMENT ON COLUMN raw.raw_tfl_arrivals.naptan_id IS 'NaPTAN stop point ID';
COMMENT ON COLUMN raw.raw_tfl_arrivals.station_name IS 'Human-readable station name';
COMMENT ON COLUMN raw.raw_tfl_arrivals.line_id IS 'TfL line identifier';
COMMENT ON COLUMN raw.raw_tfl_arrivals.line_name IS 'Human-readable line name';
COMMENT ON COLUMN raw.raw_tfl_arrivals.platform_name IS 'Platform / direction description';
COMMENT ON COLUMN raw.raw_tfl_arrivals.direction IS '"inbound" or "outbound"';
COMMENT ON COLUMN raw.raw_tfl_arrivals.destination_name IS 'Terminal destination name';
COMMENT ON COLUMN raw.raw_tfl_arrivals.time_to_station_secs IS 'Seconds until the vehicle reaches this stop';
COMMENT ON COLUMN raw.raw_tfl_arrivals.current_location IS 'Last known location description';
COMMENT ON COLUMN raw.raw_tfl_arrivals.towards IS 'Direction label shown to passengers';
COMMENT ON COLUMN raw.raw_tfl_arrivals.expected_arrival IS 'Predicted arrival date/time (UTC)';
COMMENT ON COLUMN raw.raw_tfl_arrivals.raw_payload IS 'Full JSON prediction object as received from TfL';
COMMENT ON COLUMN raw.raw_tfl_arrivals.source_endpoint IS 'TfL API path used to fetch this record';
COMMENT ON COLUMN raw.raw_tfl_arrivals.ingestion_timestamp IS 'UTC timestamp when the API call was made';
COMMENT ON COLUMN raw.raw_tfl_arrivals.load_date IS 'Calendar date of the ingestion run';

-- Index to speed incremental queries on ingestion_timestamp.
CREATE INDEX IF NOT EXISTS idx_raw_arrivals_ingestion_ts
    ON raw.raw_tfl_arrivals (ingestion_timestamp);
