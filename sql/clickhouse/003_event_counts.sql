CREATE VIEW IF NOT EXISTS event_counts AS
SELECT
    source_system,
    event_type,
    toStartOfMinute(event_time) AS window_start,
    1 AS window_minutes,
    count() AS event_count
FROM fact_events_canonical
GROUP BY source_system, event_type, window_start
UNION ALL
SELECT
    source_system,
    event_type,
    toStartOfFiveMinutes(event_time) AS window_start,
    5 AS window_minutes,
    count() AS event_count
FROM fact_events_canonical
GROUP BY source_system, event_type, window_start
UNION ALL
SELECT
    source_system,
    event_type,
    toStartOfFifteenMinutes(event_time) AS window_start,
    15 AS window_minutes,
    count() AS event_count
FROM fact_events_canonical
GROUP BY source_system, event_type, window_start;
