-- The L12-2 answer: event-time windows with a 5 s watermark. Passes L12-2;
-- fails L12-4, where events come 30 s late.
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
  proc_time   AS PROCTIME(),
  -- Event time: windows count what happened in them, not what arrived.
  -- Events arrive up to a few seconds late; the watermark waits 5 s for
  -- them before a window closes.
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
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
  events        BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'dash.events_per_window',
  'properties.bootstrap.servers' = 'studio-kafka-bootstrap:9092',
  'format' = 'json'
  -- TODO(L12-4): can this sink take a result that changes?
);

INSERT INTO events_per_window
SELECT window_start, window_end, event_type, COUNT(*) AS events
FROM TABLE(TUMBLE(TABLE game_events, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
GROUP BY window_start, window_end, event_type;
