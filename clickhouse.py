CREATE DATABASE IF NOT EXISTS telemetry;

CREATE TABLE IF NOT EXISTS telemetry.raw_events (
    ingested_at DateTime64(3) DEFAULT now64(3),
    source_id String,
    metric LowCardinality(String),
    value Float64,
    event_time DateTime64(3),
    kafka_partition UInt16,
    kafka_offset UInt64
)
ENGINE = MergeTree
PARTITION BY toDate(event_time)
ORDER BY (source_id, metric, event_time, kafka_partition, kafka_offset);

CREATE TABLE IF NOT EXISTS telemetry.drift_events (
    ingested_at DateTime64(3) DEFAULT now64(3),
    drift_id String,
    source_id String,
    metric LowCardinality(String),
    event_type LowCardinality(String),
    drift_time DateTime64(3),
    z_score Float64,
    mu_fast Float64,
    mu_slow Float64,
    var_slow Float64
)
ENGINE = MergeTree
PARTITION BY toDate(drift_time)
ORDER BY (source_id, metric, drift_time, drift_id, event_type);