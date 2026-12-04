CREATE TABLE IF NOT EXISTS fact_events (
    source_system LowCardinality (String),
    event_id String,
    event_type LowCardinality (String),
    event_time DateTime64 (6, 'UTC'),
    replay_event_time DateTime64 (6, 'UTC'),
    ingest_time DateTime64 (6, 'UTC'),
    user_id Nullable (String),
    session_id Nullable (String),
    run_id String,
    payload_json String,
    topic String,
    kafka_partition UInt32,
    kafka_offset UInt64,
    record_hash FixedString (64)
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (source_system, event_id, record_hash);
