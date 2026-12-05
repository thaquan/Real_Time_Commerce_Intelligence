CREATE VIEW IF NOT EXISTS cdc_current AS
SELECT
    table_name,
    primary_key,
    row_json,
    source_lsn
FROM cdc_latest
WHERE operation != 'd';
