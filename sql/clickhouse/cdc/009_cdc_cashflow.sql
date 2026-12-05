CREATE VIEW IF NOT EXISTS cdc_cashflow AS
SELECT
    currency,
    sumIf(signed_amount, transaction_type = 'payment') AS paid,
    -sumIf(signed_amount, transaction_type = 'refund') AS refunded,
    sum(signed_amount) AS net,
    countIf(transaction_type = 'payment') AS payment_count,
    countIf(transaction_type = 'refund') AS refund_count
FROM transaction_ledger
GROUP BY currency;
