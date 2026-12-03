-- Hive's engine reads the partitioned tables partitions.test wrote, and the partitions it registered
SELECT * FROM interop_write_partitions.orders ORDER BY id;
SHOW PARTITIONS interop_write_partitions.orders;
SELECT region, count(*) FROM interop_write_partitions.orders WHERE dt = '2024-01-01' GROUP BY region ORDER BY region;
SELECT * FROM interop_write_partitions.events ORDER BY id;
SHOW PARTITIONS interop_write_partitions.events;
