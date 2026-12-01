-- Optional Hive-on-Tez classroom example. This does not install Hive or Tez.
-- Assumed service versions: Hive 4.2.1 / Tez 0.10.5 / JDK 21.
-- Hive's published Hadoop compatibility for 4.2.1 is Hadoop 3.4.1.
-- Use the instructor-configured cluster and your assigned lab database.
-- Run once where response_times_raw does not already exist.
--
-- Download response-times.csv from:
-- https://kadamq.github.io/bigdata/hadoop/lab/streaming/data/response-times.csv
-- Upload that file to a dedicated HDFS directory containing no other data.
-- Supply the directory through Beeline:
-- beeline -u "$HIVE_JDBC_URL" \
--   --hivevar requests_dir="$REQUESTS_HDFS_DIR" -f hive-example.sql
-- The JDBC URL and authentication settings come from your instructor.
-- The URL should select the database assigned to you.
--
-- This DDL registers existing files; it neither uploads nor rewrites them.
-- The delimited reader is appropriate for this simple CSV only:
-- no quoted commas or embedded newlines, and one header line per file.

SET hive.execution.engine=tez;

CREATE EXTERNAL TABLE response_times_raw (
  path STRING,
  response_ms_text STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:requests_dir}'
TBLPROPERTIES (
  'skip.header.line.count' = '1',
  'external.table.purge' = 'false'
);

-- Missing values are unknown, not zero. Hive CAST returns NULL on conversion
-- failure. In this fixed teaching file, the only missing value is one blank.
WITH typed AS (
  SELECT path,
         CAST(NULLIF(TRIM(response_ms_text), '') AS DOUBLE)
           AS response_ms
  FROM response_times_raw
)
SELECT COUNT(*) AS total_requests,
       COUNT(response_ms) AS valid_measurements,
       COUNT(*) - COUNT(response_ms) AS missing_measurements
FROM typed;
-- Expected: total_requests=8, valid_measurements=7, missing_measurements=1.

-- Inspect the real plan. Operator names and task counts depend on the cluster.
-- EXPLAIN without ANALYZE does not execute this aggregate to collect results.
EXPLAIN
WITH typed AS (
  SELECT path,
         CAST(NULLIF(TRIM(response_ms_text), '') AS DOUBLE)
           AS response_ms
  FROM response_times_raw
)
SELECT path,
       COUNT(*) AS valid_samples,
       ROUND(AVG(response_ms), 2) AS avg_response_ms
FROM typed
WHERE path IS NOT NULL AND response_ms IS NOT NULL
GROUP BY path
ORDER BY path;

-- Execute the same query. NULL filtering matches the Spark chapter example.
WITH typed AS (
  SELECT path,
         CAST(NULLIF(TRIM(response_ms_text), '') AS DOUBLE)
           AS response_ms
  FROM response_times_raw
)
SELECT path,
       COUNT(*) AS valid_samples,
       ROUND(AVG(response_ms), 2) AS avg_response_ms
FROM typed
WHERE path IS NOT NULL AND response_ms IS NOT NULL
GROUP BY path
ORDER BY path;
-- Expected values (decimal formatting may vary):
-- /courses  2  100
-- /library  2   60
-- /search   3   40
