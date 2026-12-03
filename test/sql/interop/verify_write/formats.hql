-- Hive's engine reads the text, JSON and CREATE TABLE AS tables formats.test wrote
SELECT * FROM interop_write_formats.text_pipe ORDER BY id;
SELECT * FROM interop_write_formats.json_rows ORDER BY id;
SELECT * FROM interop_write_formats.ctas_parquet ORDER BY id;
SELECT * FROM interop_write_formats.ctas_text ORDER BY id;
