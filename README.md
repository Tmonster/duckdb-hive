# DuckDB Hive extension

**Experimental** extension that exposes a Hive metastore as a DuckDB catalog and reads and writes its Hive tables
(parquet, csv, json and avro SerDes). Tables of other formats the metastore registers (Iceberg, Delta, Hudi, symlink
manifests) are listed but can not be read or written.

```sql
-- a Hive Metastore (Thrift, binary protocol, no SASL / Kerberos)
ATTACH 'thrift://metastore-host:9083' AS hms (TYPE hive, DEFAULT_LOCATION 's3://bucket/warehouse');
-- a metastore kept in a DuckDB database file (or ':memory:'), with the tables wherever their locations point
ATTACH 'metastore.duckdb' AS lake (TYPE hive, DEFAULT_LOCATION '/data/warehouse');

CREATE SCHEMA lake.sales;
CREATE TABLE lake.sales.orders (id INTEGER, amount DOUBLE, dt VARCHAR) PARTITIONED BY (dt);
INSERT INTO lake.sales.orders VALUES (1, 10.5, '2024-01-01');
SELECT * FROM lake.sales.orders WHERE dt = '2024-01-01';
```

The Hive layer was split out of the Glue extension (`duckdb-aws-glue`), whose
`docs/README.md` describes how Hive tables are read and written (SerDes and their properties, partitions, statistics,
the rollback of a failed write). The same rules apply here, with `hive_*` in place of the `glue_*` names.

## Attach options

| option              | description                                                                                   |
|---------------------|-----------------------------------------------------------------------------------------------|
| `DEFAULT_LOCATION`  | the prefix of new databases (`<prefix>/<database>`) and of tables created without a location   |
| `DEFAULT_SCHEMA`    | the database to use as the default schema                                                      |
| `READ_ONLY`         | refuse every change: DML, DDL and the partition functions that change the metastore            |
| `VERIFY_CONNECTION` | reach the metastore while attaching (default true)                                             |
| `TIMEOUT`           | `thrift://` only: the socket timeout in seconds (default 60)                                   |

- Thrift: a database or table is created with the location given, and the metastore creates its directory, so it must
  reach that file system (S3A for `s3://`). Hive 4 metastores are called with the request-style methods
  (`get_table_req`, `get_table_objects_by_name_req`), older ones with the plain ones. A table's comment is its `comment`
  parameter; a changed table is told apart by its `transient_lastDdlTime`.
- DuckDB: the database holds the tables `dbs`, `tbls` and `partitions`, one row per object with the storage descriptor
  inline (columns as `STRUCT(name, type, comment)[]`, parameters as `MAP(VARCHAR, VARCHAR)`), the shape of a Hive
  Metastore's relational backend. Any DuckDB client can read or edit them; the catalog opens the file in a database
  instance of its own, so attach it as a Hive catalog or as a plain DuckDB database, not both at once. Locations may be
  local paths: the directories of a table are created as it is written.

## Functions

| function | |
|----------|---|
| `hive_partitions('cat.db.t')` | `SHOW PARTITIONS`: a typed column per partition key, `location` and `partition_values` |
| `CALL hive_add_partition('cat.db.t', {dt: '2024-01-01'}, location := '...', if_not_exists := false)` | `ALTER TABLE ADD PARTITION` |
| `CALL hive_drop_partition('cat.db.t', {dt: '2024-01-01'}, if_exists := false)` | `ALTER TABLE DROP PARTITION`, the files stay |
| `CALL hive_rename_partition('cat.db.t', {dt: '...'}, {dt: '...'})` | `ALTER TABLE ... PARTITION ... RENAME TO PARTITION` |
| `CALL hive_set_partition_location(...)`, `CALL hive_set_table_location(...)` | `ALTER TABLE ... SET LOCATION` |
| `CALL hive_replace_columns(...)` | `ALTER TABLE ... REPLACE COLUMNS` |
| `CALL hive_repair_table('cat.db.t')` | `MSCK REPAIR TABLE`: register the partition directories found below the table |
| `CALL hive_alter_table(...)` | the partition DDL of one `ALTER TABLE`; `SET active_grammar_extensions = ['hive_ddl']` turns Hive's partition SQL into it |
| `hive_get_table_response`, `hive_get_database_response`, `hive_get_partition_response` | the metastore's objects, as columns and as VARIANT |
| `hive_scan('s3://root', schema := {...}, partitions := [...])` | a Hive table without a catalog |

## Statistics

The optimizer gets a scan's row count and its columns' distinct counts from the metastore when a writer vouches for
them, and otherwise samples the files as before (one directory listed and one file opened per table and query, logged as
the `sample` event of `HiveScan`). Small unpartitioned parquet tables keep the exact counts of their files' footers
(`hive_footer_statistics_max_files`).

- **Row counts**: `numRows` of the table, or the sum over the partitions a scan reads after pruning, those without one
  at the average of those with. Trusted when `COLUMN_STATS_ACCURATE` says `BASIC_STATS` is true (Hive, or `true` as
  Hive before 2.1 wrote it) or, without `COLUMN_STATS_ACCURATE`, with `STATS_GENERATED_VIA_STATS_TASK` set (Trino).
  `numRows` alone (Hive leaves it when it withdraws the flag), `-1`, a value that is not a count and `0` with a
  non-zero `totalSize` are not; Spark's `spark.sql.statistics.*` are not read. Nothing is listed for the estimate.
- **Distinct counts**: from `get_table_statistics_req`, or `get_aggr_stats_for` over the partitions a scan reads (all of
  which must claim column statistics, and all of which the metastore must find), for the data columns
  `COLUMN_STATS_ACCURATE` marks accurate: one call per table and query (logged as `distinct_counts`), none when nothing
  claims column statistics (Trino's marker vouches for none). Only the distinct count is used: the optimizer relies on
  min/max and NULL counts to remove filters, which statistics the metastore does not guarantee could make return wrong
  rows. A metastore without the methods, or one that fails the call, leaves the columns without one. The DuckDB-file
  metastore records none.
- **Writes**: an INSERT, `hive_set_table_location` and `hive_set_partition_location` remove `COLUMN_STATS_ACCURATE`,
  `STATS_GENERATED_VIA_STATS_TASK`, `numRows`, `rawDataSize`, `numFiles` and `totalSize` from the table and from each
  existing partition they change that claims statistics, as Hive does when it can not update them (a Hive Metastore
  then recomputes `numFiles` and `totalSize`). Partitions an INSERT adds get none.

`SET hive_use_metastore_statistics = false` ignores them, e.g. when files are added without the metastore knowing.

## Building

```sh
VCPKG_TOOLCHAIN_PATH='<vcpkg>/scripts/buildsystems/vcpkg.cmake' GEN=ninja make release
```

The `duckdb` submodule is pinned to a DuckDB main commit (the one the Glue extension builds against): the code uses
APIs that DuckDB v2.0.0 does not have.

## Testing

The tests under `test/sql/hive_metastore/` attach `HIVE_METASTORE_URI` with their tables below `HIVE_WAREHOUSE`; without
a `--test-config` they are skipped.

- `test/configs/local_hive_duckdb.json`: a metastore kept in a DuckDB file in the test directory and tables on the local
  file system, no servers: `make test-hive-duckdb`.
- `test/configs/local_hms.json`: Apache Hive's metastore (4.0.1, Derby inside) from
  `scripts/hive_metastore/docker-compose.yml`: `make hive-fixture`, `make test-hms`, `make hive-fixture-down`. The
  tables live on the local file system below `/tmp/duckdb-hive-warehouse`, which is mounted at the same path in the
  container, as the metastore creates the directories of what it registers. The metastore keeps its state between
  runs, so the tests drop their databases first.

- `test/configs/hive_interop.json`: interop with Apache Hive's engine, `test/sql/interop`. A Hive Metastore and a
  HiveServer2 (4.0.1) from `scripts/hive_interop/docker-compose.yml`: `make hive-interop-fixture`,
  `make test-hive-interop`, `make hive-interop-fixture-down`. Hive writes the tables `verify_read` reads
  (`scripts/hive_interop/seed/verify_read.sql`); after the `verify_write` tests wrote their tables, Hive reads them
  and its results are compared to the `.hql.out` file next to each test (`scripts/hive_interop/verify_write.sh`,
  `HIVE_INTEROP_UPDATE=1` rewrites them). The metastore listens on port 9084, so both fixtures can run together.

CI runs each config in a job of its own (`.github/workflows/LocalHiveTests.yml`,
`.github/workflows/HiveInteropTests.yml`); the Hive Metastore and Hive interop jobs start containers.

`TEST_BUILD=relassert` runs the tests of a `make relassert` build.

## Benchmarks

The benchmarks under `benchmark/` read parquet Hive tables of a Hive Metastore that keeps its catalog in Postgres over
JDBC, as production metastores do (`scripts/hive_benchmark/docker-compose.yml`, port 9085; the fixture downloads the
Postgres JDBC driver, which the Hive image lacks). The files live on the local file system below
`/tmp/duckdb-hive-benchmark-warehouse`.

- `benchmark/tpch/sf10`, `benchmark/tpcds/sf10`: TPC-H and TPC-DS at SF10, DuckDB's queries and answers. The fact tables
  are partitioned per day on their date column (`l_shipdate`, `o_orderdate`, `ss_sold_date_sk`, ...: about 2500
  partitions for TPC-H's, 1800 for TPC-DS's), the dimension tables are unpartitioned.
- `benchmark/tpch/sf10_statistics`: the same TPC-H queries over the same files, registered by the load in a metastore
  kept in a DuckDB file (`bench_tpch_sf10_statistics.duckdb` in the warehouse) with the row counts Hive's `ANALYZE
  TABLE` records: `numRows` and `COLUMN_STATS_ACCURATE` of every partition and unpartitioned table, which DuckDB can not
  set in a Hive Metastore. Their estimates come from the metastore instead of a sample of the files. There are no
  column statistics (distinct counts), which only a Hive Metastore returns.
- `benchmark/many_partitions/10k`, `100k`: a table with 10k or 100k partitions of one tiny file each; point, range,
  IN-list, join-filter and full scans, and `hive_partitions`. The data is tiny, so these time the metadata.

The first run of a suite generates the data and writes the tables (several minutes at SF10); later runs reuse them.
Build with `BUILD_BENCHMARK=1` and without assertions (the TPC-DS load trips one of DuckDB's), then:

```sh
BUILD_BENCHMARK=1 GEN=ninja make release
make hive-benchmark-fixture
export DUCKDB_BENCHMARK_EXTENSION_DIRECTORY="$(dirname "$(find "$PWD/build/release/repository" -name hive.duckdb_extension)")"
./build/release/benchmark/benchmark_runner 'benchmark/tpch/sf10/.*'
make hive-benchmark-fixture-down   # drops the metastore and its tables
```

`.github/workflows/Regression.yml` runs each suite on pull requests and compares the timings with the base branch
(`duckdb/scripts/regression/test_runner.py`).
