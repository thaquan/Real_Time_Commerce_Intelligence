WITH item_totals AS (
    SELECT order_id, SUM(quantity * unit_price) AS amount
    FROM order_items
    GROUP BY order_id
),
payment_totals AS (
    SELECT order_id, SUM(amount) FILTER (WHERE status = 'succeeded') AS amount
    FROM payments
    GROUP BY order_id
),
refund_totals AS (
    SELECT payment_id, SUM(amount) AS amount
    FROM refunds
    GROUP BY payment_id
),
order_refunds AS (
    SELECT p.order_id, SUM(r.amount) AS amount
    FROM refunds AS r
    INNER JOIN payments AS p ON r.payment_id = p.payment_id
    GROUP BY p.order_id
)
SELECT 'order_items' AS violation, o.order_id AS entity_id
FROM orders AS o
LEFT JOIN item_totals AS i ON o.order_id = i.order_id
WHERE o.total_amount <> COALESCE(i.amount, 0)
UNION ALL
SELECT 'order_payment', o.order_id
FROM orders AS o
LEFT JOIN payment_totals AS p ON o.order_id = p.order_id
LEFT JOIN order_refunds AS r ON o.order_id = r.order_id
WHERE
    (o.status IN ('paid', 'refunded') AND COALESCE(p.amount, 0) <> o.total_amount)
    OR (o.status IN ('pending', 'cancelled') AND COALESCE(p.amount, 0) <> 0)
    OR (o.status = 'refunded' AND COALESCE(r.amount, 0) <> o.total_amount)
    OR (o.status = 'paid' AND COALESCE(r.amount, 0) >= o.total_amount)
UNION ALL
SELECT 'refund_amount', p.payment_id
FROM payments AS p
INNER JOIN refund_totals AS r ON p.payment_id = r.payment_id
WHERE p.status <> 'succeeded' OR r.amount > p.amount
UNION ALL
SELECT 'payment_amount_or_time', p.payment_id
FROM payments AS p
INNER JOIN orders AS o ON p.order_id = o.order_id
WHERE p.amount <> o.total_amount OR p.attempted_at < o.created_at
UNION ALL
SELECT 'refund_time', r.refund_id
FROM refunds AS r
INNER JOIN payments AS p ON r.payment_id = p.payment_id
WHERE r.refunded_at < p.attempted_at
UNION ALL
SELECT 'order_time', o.order_id
FROM orders AS o
INNER JOIN sessions AS s ON o.session_id = s.session_id
WHERE o.created_at < s.started_at
UNION ALL
SELECT 'session_time', s.session_id
FROM sessions AS s
INNER JOIN customers AS c ON s.customer_id = c.customer_id
WHERE s.started_at < c.created_at;
