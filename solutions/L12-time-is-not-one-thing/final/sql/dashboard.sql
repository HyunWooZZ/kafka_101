-- Reference solution for L12 (L12-2 and L12-4). Learners see this only after
-- passing, to compare approaches; there is more than one correct answer.
-- The live dashboard: how many events of each type the game servers sent,
-- per 10-second window. quest submits this script to Flink's SQL Gateway
-- for L12-2 and L12-4 (try it by hand: make flink-sql, then paste it).

-- The game servers' events, as JSON in game.events.
CREATE TABLE game_events (
  event_id    STRING,
  event_type  STRING,
  player_id   STRING,
  event_time  TIMESTAMP_LTZ(3),
  -- When Flink reads the record.
  proc_time   AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'game.events',
  'properties.bootstrap.servers' = 'studio-kafka-bootstrap:9092',
  'properties.group.id' = 'dashboard',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

-- The dashboard reads this topic: one record per window and event type.
CREATE TABLE events_per_window (
  window_start  TIMESTAMP(3),
  window_end    TIMESTAMP(3),
  event_type    STRING,
  events        BIGINT,
  -- An upsert sink: a later record for the same window replaces the
  -- earlier one, so the count can be corrected when late events come.
  PRIMARY KEY (window_start, event_type) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'dash.events_per_window',
  'properties.bootstrap.servers' = 'studio-kafka-bootstrap:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

-- Windows never close: each event updates its window's count at once, also
-- when it arrives 30 s late. Old windows' state expires after 10 minutes.
-- An event later than that would start its window's count again at 1 and
-- replace the right one, so keep this far above the longest delay.
SET 'table.exec.state.ttl' = '10 min';

INSERT INTO events_per_window
SELECT window_start, window_start + INTERVAL '10' SECOND, event_type, COUNT(*) AS events
FROM (
  SELECT event_type,
         TIMESTAMPADD(SECOND, -MOD(EXTRACT(SECOND FROM t), 10), FLOOR(t TO SECOND)) AS window_start
  FROM (SELECT event_type, CAST(event_time AS TIMESTAMP(3)) AS t FROM game_events)
)
GROUP BY window_start, event_type;
