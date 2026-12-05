CREATE VIEW IF NOT EXISTS refunds_latest AS
SELECT
    primary_key AS refund_id,
    JSONExtractString(row_json, 'payment_id') AS payment_id,
    toDecimal128(JSONExtractString(row_json, 'amount'), 2) AS amount
FROM cdc_current
WHERE table_name = 'refunds';
