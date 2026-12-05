CREATE VIEW IF NOT EXISTS transaction_ledger AS
SELECT
    'payment' AS transaction_type,
    p.payment_id AS transaction_id,
    p.order_id AS order_id,
    o.currency AS currency,
    p.amount AS signed_amount
FROM payments_latest AS p
INNER JOIN orders_latest AS o ON p.order_id = o.order_id
WHERE p.status = 'succeeded'
UNION ALL
SELECT
    'refund' AS transaction_type,
    r.refund_id AS transaction_id,
    p.order_id AS order_id,
    o.currency AS currency,
    -r.amount AS signed_amount
FROM refunds_latest AS r
INNER JOIN payments_latest AS p ON r.payment_id = p.payment_id
INNER JOIN orders_latest AS o ON p.order_id = o.order_id
WHERE p.status = 'succeeded';
