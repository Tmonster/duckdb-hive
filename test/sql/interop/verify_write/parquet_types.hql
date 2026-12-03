-- Hive's engine reads the Parquet table parquet_types.test wrote
SELECT * FROM interop_write_types.parquet_types ORDER BY c_int;
SELECT count(*) FROM interop_write_types.parquet_types WHERE c_decimal > 100 AND c_date = DATE '2024-01-01';
