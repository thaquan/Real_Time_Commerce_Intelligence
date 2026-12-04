CREATE VIEW IF NOT EXISTS fact_events_canonical AS
SELECT
    source_system,
    event_id,
    tupleElement(winner, 1) AS event_type,
    tupleElement(winner, 2) AS event_time,
    tupleElement(winner, 3) AS replay_event_time,
    tupleElement(winner, 4) AS ingest_time,
    tupleElement(winner, 5) AS user_id,
    tupleElement(winner, 6) AS session_id,
    tupleElement(winner, 7) AS run_id,
    tupleElement(winner, 8) AS payload_json,
    tupleElement(winner, 9) AS topic,
    tupleElement(winner, 10) AS kafka_partition,
    tupleElement(winner, 11) AS kafka_offset,
    tupleElement(winner, 12) AS record_hash
FROM (
    SELECT
        source_system,
        event_id,
        argMin(
            tuple(
                event_type, event_time, replay_event_time, ingest_time,
                user_id, session_id, run_id, payload_json, topic,
                kafka_partition, kafka_offset, record_hash
            ),
            tuple(topic, kafka_partition, kafka_offset, record_hash)
        ) AS winner
    FROM fact_events
    GROUP BY source_system, event_id
) AS canonical;
