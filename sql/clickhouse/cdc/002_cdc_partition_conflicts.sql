CREATE VIEW IF NOT EXISTS cdc_partition_conflicts AS
SELECT
    table_name,
    primary_key,
    uniqExact(kafka_partition) AS partition_count
FROM cdc_events
GROUP BY table_name, primary_key
HAVING partition_count > 1;
