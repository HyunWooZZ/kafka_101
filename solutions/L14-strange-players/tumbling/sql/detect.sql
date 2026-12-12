-- The L14-2 answer: five wins in a tumbling minute. Passes L14-2; fails
-- L14-4, which needs abusers too, alerts within 20 s, and no duplicates.
-- Live cheat detection: one alert per suspicious player in alerts.players,
-- for the trust and safety team. quest submits this script to Flink's SQL
-- Gateway for L14-2 and L14-4.

CREATE TABLE game_events (
  event_id    STRING,
  event_type  STRING,
  player_id   STRING,
  `result`    STRING,  -- match_end: win or lose (a reserved word in SQL: quote it)
  item_id     STRING,  -- purchase
  event_time  TIMESTAMP_LTZ(3),
  proc_time   AS PROCTIME()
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

-- Bots: five wins within a minute. A human needs a match, a lobby, and
-- another match for each win; nobody gets near five.
INSERT INTO alerts
SELECT player_id, 'bot'
FROM TABLE(TUMBLE(TABLE game_events, DESCRIPTOR(proc_time), INTERVAL '1' MINUTE))
WHERE event_type = 'match_end' AND `result` = 'win'
GROUP BY window_start, window_end, player_id
HAVING COUNT(*) >= 5;
