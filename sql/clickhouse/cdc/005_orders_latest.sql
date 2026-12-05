CREATE VIEW IF NOT EXISTS orders_latest AS
SELECT
    primary_key AS order_id,
    JSONExtractString(row_json, 'session_id') AS session_id,
    JSONExtractString(row_json, 'customer_id') AS customer_id,
    JSONExtractString(row_json, 'status') AS status,
    JSONExtractString(row_json, 'currency') AS currency,
    toDecimal128(JSONExtractString(row_json, 'total_amount'), 2) AS total_amount
FROM cdc_current
WHERE table_name = 'orders';
