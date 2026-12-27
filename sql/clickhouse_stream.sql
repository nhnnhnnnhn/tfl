-- sql/clickhouse_stream.sql
--
-- ClickHouse reads the Kafka topics itself: a Kafka table is a consumer, and each
-- materialized view moves what arrives into a table of clickhouse_raw.sql.
--
-- `python src/main.py setup-stream` fills in the ${...} values from the KAFKA_* variables and
-- runs clickhouse_raw.sql and this file. Safe to run repeatedly.
--
-- To change a view, or after a new Kafka password: drop the views and Kafka tables, then run
-- it again. The consumer group keeps its place, so nothing is lost.

CREATE TABLE IF NOT EXISTS raw.kafka_tfl_arrivals
(
    lineId      String,
    naptanId    String,
    timestamp   DateTime64(3, 'UTC'),
    predictions Array(Tuple(
        platformName Nullable(String),
        expectedArrival DateTime('UTC'),
        vehicleId Nullable(String),
        destinationName Nullable(String),
        stationName Nullable(String),
        lineName Nullable(String),
        modeName Nullable(String),
        direction Nullable(String),
        towards Nullable(String),
        currentLocation Nullable(String)
    ))
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '${brokers}',
    kafka_security_protocol = '${security_protocol}',
    kafka_sasl_mechanism = 'SCRAM-SHA-512',
    kafka_sasl_username = '${username}',
    kafka_sasl_password = '${password}',
    kafka_topic_list = 'tfl-arrivals',
    kafka_group_name = 'tfl-clickhouse-arrivals',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 1000,
    date_time_input_format = 'best_effort';

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.mv_tfl_arrivals TO raw.tfl_arrivals_stream AS
SELECT
    lineId                            AS line_id,
    naptanId                          AS naptan_id,
    timestamp                         AS predicted_at,
    ifNull(p.platformName, '')        AS platform_name,
    p.expectedArrival                 AS expected_arrival,
    ifNull(p.vehicleId, '')           AS vehicle_id,
    ifNull(p.destinationName, '')     AS destination_name,
    ifNull(p.stationName, '')         AS station_name,
    ifNull(p.lineName, '')            AS line_name,
    ifNull(p.modeName, '')            AS mode_name,
    ifNull(p.direction, '')           AS direction,
    ifNull(p.towards, '')             AS towards,
    ifNull(p.currentLocation, '')     AS current_location,
    ifNull(_timestamp_ms, now64(3))   AS published_at
FROM raw.kafka_tfl_arrivals
ARRAY JOIN predictions AS p
WHERE _error = '';

CREATE TABLE IF NOT EXISTS raw.kafka_tfl_line_status
(
    id           String,
    name         String,
    modeName     String,
    lineStatuses Array(Tuple(
        statusSeverity Int16,
        statusSeverityDescription String,
        reason Nullable(String)
    ))
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '${brokers}',
    kafka_security_protocol = '${security_protocol}',
    kafka_sasl_mechanism = 'SCRAM-SHA-512',
    kafka_sasl_username = '${username}',
    kafka_sasl_password = '${password}',
    kafka_topic_list = 'tfl-line-status',
    kafka_group_name = 'tfl-clickhouse-line-status',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.mv_tfl_line_status TO raw.tfl_line_status_stream AS
SELECT
    id                              AS line_id,
    name                            AS line_name,
    modeName                        AS mode_name,
    s.statusSeverity                AS status_severity,
    s.statusSeverityDescription     AS status_severity_description,
    ifNull(s.reason, '')            AS reason,
    ifNull(_timestamp_ms, now64(3)) AS published_at
FROM raw.kafka_tfl_line_status
ARRAY JOIN lineStatuses AS s
WHERE _error = '';

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.mv_tfl_arrivals_errors TO raw.tfl_stream_errors AS
SELECT _topic AS topic, _partition AS partition, _offset AS offset,
       _error AS error, _raw_message AS message
FROM raw.kafka_tfl_arrivals
WHERE _error != '';

CREATE MATERIALIZED VIEW IF NOT EXISTS raw.mv_tfl_line_status_errors TO raw.tfl_stream_errors AS
SELECT _topic AS topic, _partition AS partition, _offset AS offset,
       _error AS error, _raw_message AS message
FROM raw.kafka_tfl_line_status
WHERE _error != '';
