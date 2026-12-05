CREATE VIEW IF NOT EXISTS payments_latest AS
SELECT
    primary_key AS payment_id,
    JSONExtractString(row_json, 'order_id') AS order_id,
    JSONExtractString(row_json, 'status') AS status,
    toDecimal128(JSONExtractString(row_json, 'amount'), 2) AS amount
FROM cdc_current
WHERE table_name = 'payments';
