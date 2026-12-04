CREATE VIEW IF NOT EXISTS sim_cashflow AS
SELECT
    run_id,
    currency,
    sumIf(canonical_amount, event_type = 'payment_succeeded') AS paid,
    sumIf(canonical_amount, event_type = 'refund') AS refunded,
    paid - refunded AS net
FROM (
    SELECT
        run_id,
        currency,
        event_type,
        transaction_id,
        argMin(amount, event_id) AS canonical_amount
    FROM (
        SELECT
            run_id,
            event_id,
            event_type,
            JSONExtractString(payload_json, 'currency') AS currency,
            if(
                event_type = 'payment_succeeded',
                JSONExtractString(payload_json, 'payment_id'),
                JSONExtractString(payload_json, 'refund_id')
            ) AS transaction_id,
            toDecimal64OrNull(JSONExtractString(payload_json, 'value'), 2) AS amount
        FROM fact_events_canonical
        WHERE
            source_system = 'sim'
            AND event_type IN ('payment_succeeded', 'refund')
    ) AS extracted
    WHERE currency = 'USD' AND transaction_id != '' AND amount > 0
    GROUP BY run_id, currency, event_type, transaction_id
) AS transactions
GROUP BY run_id, currency;
