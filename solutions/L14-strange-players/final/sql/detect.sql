-- Reference solution for L14 (L14-2 and L14-4). Learners see this only after
-- passing, to compare approaches; there is more than one correct answer.
-- Live cheat detection: one alert per suspicious player in alerts.players,
-- for the trust and safety team. quest submits this script to Flink's SQL
-- Gateway for L14-2 and L14-4.

-- Without checkpoints, Flink does not restart a failed job at all, and
-- detection would stay off until someone noticed. With them it goes on from
-- the last checkpoint, knowing whom it has already flagged.
SET 'execution.checkpointing.interval' = '10s';

CREATE TABLE game_events (
  event_id    STRING,
  event_type  STRING,
  player_id   STRING,
  `result`    STRING,  -- match_end: win or lose (a reserved word in SQL: quote it)
  item_id     STRING,  -- purchase
  event_time  TIMESTAMP_LTZ(3),
  proc_time   AS PROCTIME(),
  WATERMARK FOR event_time AS event_time - INTERVAL '2' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'game.events',
  'properties.bootstrap.servers' = 'studio-kafka-bootstrap:9092',
  'properties.group.id' = 'cheat-detection',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

-- Trust and safety reads this topic. reason is 'bot' or 'abuse'.
CREATE TABLE alerts (
  player_id  STRING,
  reason     STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'alerts.players',
  'properties.bootstrap.servers' = 'studio-kafka-bootstrap:9092',
  'format' = 'json'
);

-- Suspicious: five wins (bots) or five purchases (abusers) within a
-- minute. A sliding window that moves every 5 s sees five events as soon
-- as the fifth arrives, not only when a fixed minute ends.
CREATE TEMPORARY VIEW suspicious AS
SELECT player_id, reason, window_time
FROM (
  SELECT player_id, window_start, window_end, window_time,
         CASE WHEN event_type = 'purchase' THEN 'abuse' ELSE 'bot' END AS reason
  FROM TABLE(HOP(TABLE game_events, DESCRIPTOR(event_time), INTERVAL '5' SECOND, INTERVAL '1' MINUTE))
  WHERE event_type = 'purchase' OR (event_type = 'match_end' AND `result` = 'win')
)
GROUP BY player_id, reason, window_start, window_end, window_time
HAVING COUNT(*) >= 5;

-- Overlapping windows flag the same player again every 5 s: keep the
-- first alert per player and reason (Flink's deduplication, append-only).
INSERT INTO alerts
SELECT player_id, reason
FROM (
  SELECT player_id, reason,
         ROW_NUMBER() OVER (PARTITION BY player_id, reason ORDER BY window_time) AS rn
  FROM suspicious
)
WHERE rn = 1;
