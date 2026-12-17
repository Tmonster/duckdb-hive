-- The tables test/sql/interop/verify_read reads: created and filled by Hive's own engine (HiveServer2), in the
-- database interop_read. Run by `make test-hive-interop` before the tests, with scripts/hive_interop/beeline.sh.
DROP DATABASE IF EXISTS interop_read CASCADE;
CREATE DATABASE interop_read;
USE interop_read;

-- Parquet with the primitive types, and NULLs
CREATE TABLE parquet_types (
	c_tinyint TINYINT, c_smallint SMALLINT, c_int INT, c_bigint BIGINT, c_float FLOAT, c_double DOUBLE,
	c_decimal DECIMAL(10, 2), c_string STRING, c_varchar VARCHAR(10), c_char CHAR(3), c_boolean BOOLEAN,
	c_date DATE, c_timestamp TIMESTAMP, c_binary BINARY
) STORED AS PARQUET;
INSERT INTO parquet_types VALUES
	(1, 10, 100, 1000, 1.5, 2.25, 123.45, 'one', 'v1', 'abc', true, DATE '2024-01-01', TIMESTAMP '2024-01-01 10:00:00', CAST('b1' AS BINARY)),
	(-2, -20, -200, -2000, -0.5, -4.75, -0.01, 'two', 'v2', 'de', false, DATE '1999-12-31', TIMESTAMP '1999-12-31 23:59:59.123', CAST('b2' AS BINARY)),
	(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);

-- complex types in Parquet
CREATE TABLE parquet_nested (id INT, tags ARRAY<STRING>, attrs MAP<STRING, INT>, point STRUCT<x: DOUBLE, y: DOUBLE>)
STORED AS PARQUET;
INSERT INTO parquet_nested
	SELECT 1, array('a', 'b'), map('k1', 1, 'k2', 2), named_struct('x', 1.0D, 'y', 2.0D)
	UNION ALL SELECT 2, array(), map('k3', 3), named_struct('x', -1.5D, 'y', 0.0D);

-- text files with Hive's default delimiter (\001), and with a comma
CREATE TABLE text_default (id INT, name STRING, amount DOUBLE) STORED AS TEXTFILE;
INSERT INTO text_default VALUES (1, 'alpha', 1.5), (2, 'beta', NULL), (3, NULL, 3.25);

CREATE TABLE text_comma (id INT, name STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE;
INSERT INTO text_comma VALUES (1, 'x'), (2, 'y');

-- JSON lines (Hive's JsonSerDe)
CREATE TABLE json_rows (id INT, name STRING, score DOUBLE)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe' STORED AS TEXTFILE;
INSERT INTO json_rows VALUES (1, 'j1', 0.5), (2, 'j2', NULL);

-- Avro
CREATE TABLE avro_rows (id INT, name STRING, amount DOUBLE) STORED AS AVRO;
INSERT INTO avro_rows VALUES (1, 'a1', 10.5), (2, 'a2', 20.25);

-- partitioned by two keys, with static and dynamic partition inserts, and a NULL (default) partition
CREATE TABLE orders (id INT, amount DOUBLE) PARTITIONED BY (region STRING, dt STRING) STORED AS PARQUET;
INSERT INTO orders PARTITION (region = 'eu', dt = '2024-01-01') VALUES (1, 10.0), (2, 20.0);
INSERT INTO orders PARTITION (region = 'us', dt = '2024-01-01') VALUES (3, 30.0);
INSERT INTO orders PARTITION (region, dt) VALUES (4, 40.0, 'eu', '2024-01-02'), (5, 50.0, NULL, '2024-01-02');

-- an integer partition key
CREATE TABLE events (id INT, name STRING) PARTITIONED BY (yr INT) STORED AS PARQUET;
INSERT INTO events PARTITION (yr) VALUES (1, 'e1', 2023), (2, 'e2', 2024), (3, 'e3', 2024);

-- an external table at a location of its own
CREATE EXTERNAL TABLE external_rows (id INT, name STRING) STORED AS PARQUET
LOCATION 'file:///tmp/duckdb-hive-interop-warehouse/external_rows';
INSERT INTO external_rows VALUES (1, 'ext1'), (2, 'ext2');

-- the statistics ANALYZE TABLE computes: numRows and COLUMN_STATS_ACCURATE in the parameters, and column statistics,
-- of a partition key value Hive escapes in partition names too
CREATE TABLE analyzed (id INT, name STRING, amount DOUBLE, flag BOOLEAN) STORED AS PARQUET;
INSERT INTO analyzed VALUES (1, 'a', 1.5, true), (2, 'b', 2.5, false), (3, 'a', NULL, true), (4, 'c', 4.5, true),
	(5, 'a', 5.5, NULL), (6, 'b', 6.5, false);
ANALYZE TABLE analyzed COMPUTE STATISTICS;
ANALYZE TABLE analyzed COMPUTE STATISTICS FOR COLUMNS;

CREATE TABLE analyzed_parts (id INT, name STRING) PARTITIONED BY (ts STRING) STORED AS PARQUET;
INSERT INTO analyzed_parts PARTITION (ts) VALUES (1, 'a', '2024-01-01 10:00'), (2, 'b', '2024-01-01 10:00'),
	(3, 'a', '2024/01/02'), (4, 'c', '2024/01/02'), (5, 'a', '2024/01/02');
ANALYZE TABLE analyzed_parts PARTITION (ts) COMPUTE STATISTICS;
ANALYZE TABLE analyzed_parts PARTITION (ts) COMPUTE STATISTICS FOR COLUMNS;
