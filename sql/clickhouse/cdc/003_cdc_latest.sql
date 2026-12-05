CREATE VIEW IF NOT EXISTS cdc_latest AS
SELECT
    table_name,
    primary_key,
    tupleElement(winner, 1) AS operation,
    tupleElement(winner, 2) AS row_json,
    tupleElement(winner, 3) AS source_lsn
FROM (
    SELECT
        table_name,
        primary_key,
        argMax(
            tuple(operation, row_json, source_lsn),
            tuple(snapshot_rank, source_lsn, kafka_offset, record_hash)
        ) AS winner
    FROM cdc_events
    GROUP BY table_name, primary_key
) AS versions;
