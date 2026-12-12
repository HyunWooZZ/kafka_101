-- Player activity for the analysts: one row per player in the Iceberg
-- table studio.player_activity, kept up to date while players play. quest
-- submits this script to Flink's SQL Gateway for L13-2 and L13-4.

-- TODO(L13-2): Flink's Iceberg sink commits files when Flink checkpoints.
-- TODO(L13-4): how often should it?

CREATE TABLE game_events (
  event_id    STRING,
  event_type  STRING,
  player_id   STRING,
  event_time  TIMESTAMP_LTZ(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'game.events',
  'properties.bootstrap.servers' = 'studio-kafka-bootstrap:9092',
  'properties.group.id' = 'player-activity',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

-- The lab's Iceberg catalog (Lakekeeper). It hands out S3 locations and
-- signs Flink's requests, so no S3 keys are needed here.
CREATE CATALOG lake WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://lakekeeper:8181/catalog',
  'warehouse' = 'lake'
);
CREATE DATABASE IF NOT EXISTS lake.studio;

CREATE TABLE IF NOT EXISTS lake.studio.player_activity (
  player_id  STRING,
  events     BIGINT,
  purchases  BIGINT
  -- TODO(L13-2): the counts change with every event. How does the table
  -- know which row an update replaces?
) WITH (
  'format-version' = '2'
);

INSERT INTO lake.studio.player_activity
SELECT player_id,
       COUNT(*) AS events,
       COUNT(*) FILTER (WHERE event_type = 'purchase') AS purchases
FROM game_events
GROUP BY player_id;
