CREATE TABLE IF NOT EXISTS cdc_events (
    table_name LowCardinality (String),
    primary_key String,
    operation LowCardinality (String),
    source_lsn UInt64,
    source_ts_us UInt64,
    snapshot_rank UInt8,
    row_json String,
    record_hash FixedString (64),
    topic LowCardinality (String),
    kafka_partition UInt32,
    kafka_offset UInt64
)
ENGINE = ReplacingMergeTree()
ORDER BY (topic, kafka_partition, kafka_offset, record_hash);
