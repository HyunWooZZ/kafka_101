-- Attaches the lab's Iceberg catalog as the database "lake":
--   bin/duckdb -init scripts/lake.sql     (or: make duckdb)
--   SHOW ALL TABLES;  SELECT count(*) FROM lake.<namespace>.<table>;
-- DuckDB reads the files from RustFS with its own keys: Lakekeeper's
-- endpoint for them (http://rustfs:9000) only resolves inside the cluster.
INSTALL iceberg; LOAD iceberg;
INSTALL httpfs; LOAD httpfs;
CREATE OR REPLACE SECRET lake_s3 (
  TYPE s3, KEY_ID 'quest', SECRET 'questquest', REGION 'us-east-1',
  ENDPOINT 'localhost:30900', URL_STYLE 'path', USE_SSL false
);
ATTACH IF NOT EXISTS 'lake' AS lake (
  TYPE iceberg, URI 'http://localhost:30181/catalog',
  AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none'
);
