-- sql/clickhouse_raw.sql
--
-- Databases and raw landing tables. Safe to run repeatedly.
--
--   clickhouse-client --multiquery < sql/clickhouse_raw.sql
--
-- raw_payload is kept as JSON text: it exists for replay, and is parsed only then.

CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS marts;

-- One row per (line × status period) per run. A line can have several statuses at once.
CREATE TABLE IF NOT EXISTS raw.raw_tfl_line_status
(
    line_id                     LowCardinality(String),
    line_name                   LowCardinality(String),
    mode_name                   LowCardinality(String),
    status_severity             Nullable(Int16)   COMMENT '10 = Good Service. Codes are labels, not an ordered scale',
    status_severity_description LowCardinality(Nullable(String)),
    reason                      Nullable(String),
    raw_payload                 String CODEC(ZSTD(3)),
    source_endpoint             LowCardinality(String),
    ingestion_timestamp         DateTime64(3, 'UTC'),
    load_date                   Date              COMMENT 'UTC date of the run'
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(load_date)
ORDER BY (ingestion_timestamp, line_id);

-- One row per arrival prediction per run. Rows of one run share an ingestion_timestamp.
CREATE TABLE IF NOT EXISTS raw.raw_tfl_arrivals
(
    prediction_id        Nullable(String)         COMMENT 'Not unique: DLR reuses one id for a whole station',
    vehicle_id           Nullable(String),
    naptan_id            LowCardinality(String),
    station_name         LowCardinality(Nullable(String)),
    line_id              LowCardinality(Nullable(String)),
    line_name            LowCardinality(Nullable(String)),
    platform_name        LowCardinality(Nullable(String)),
    direction            LowCardinality(Nullable(String)),
    destination_name     LowCardinality(Nullable(String)),
    time_to_station_secs Nullable(Int32),
    current_location     Nullable(String),
    towards              LowCardinality(Nullable(String)),
    expected_arrival     Nullable(DateTime('UTC')),
    raw_payload          String CODEC(ZSTD(3)),
    source_endpoint      LowCardinality(String),
    ingestion_timestamp  DateTime64(3, 'UTC'),
    load_date            Date                     COMMENT 'UTC date of the run'
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(load_date)
ORDER BY (ingestion_timestamp, naptan_id)
TTL load_date + INTERVAL 90 DAY;
