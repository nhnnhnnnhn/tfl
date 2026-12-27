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

-- Live tables, filled from Kafka by the views in clickhouse_stream.sql. They exist without
-- Kafka too, because the mart_live_* models read them.

-- One row per prediction per board. A board is all predictions of one line at one station,
-- and the newest one replaces the others. Replacing: Kafka may deliver a message twice.
CREATE TABLE IF NOT EXISTS raw.tfl_arrivals_stream
(
    line_id          LowCardinality(String),
    naptan_id        LowCardinality(String),
    predicted_at     DateTime64(3, 'UTC')     COMMENT 'When TfL calculated the board',
    platform_name    LowCardinality(String),
    expected_arrival DateTime('UTC'),
    vehicle_id       String                   COMMENT 'Empty for DLR, 000 for unidentified trains',
    destination_name LowCardinality(String),
    station_name     LowCardinality(String),
    line_name        LowCardinality(String),
    mode_name        LowCardinality(String),
    direction        LowCardinality(String),
    towards          LowCardinality(String),
    current_location String,
    published_at     DateTime64(3, 'UTC')     COMMENT 'When the producer sent the board to Kafka',
    inserted_at      DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(predicted_at)
ORDER BY (line_id, naptan_id, predicted_at, platform_name, expected_arrival, vehicle_id, destination_name)
TTL toDate(predicted_at) + INTERVAL 14 DAY
SETTINGS ttl_only_drop_parts = 1;

-- One row per (line × concurrent status) per poll.
CREATE TABLE IF NOT EXISTS raw.tfl_line_status_stream
(
    line_id                     LowCardinality(String),
    line_name                   LowCardinality(String),
    mode_name                   LowCardinality(String),
    status_severity             Int16,
    status_severity_description LowCardinality(String),
    reason                      String,
    published_at                DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(published_at)
ORDER BY (published_at, line_id, status_severity, cityHash64(reason))
TTL toDate(published_at) + INTERVAL 14 DAY
SETTINGS ttl_only_drop_parts = 1;

-- Messages that ClickHouse could not parse. Should stay empty.
CREATE TABLE IF NOT EXISTS raw.tfl_stream_errors
(
    topic       LowCardinality(String),
    partition   UInt64,
    offset      UInt64,
    error       String,
    message     String CODEC(ZSTD(3)),
    inserted_at DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY (inserted_at, topic)
TTL inserted_at + INTERVAL 14 DAY;
