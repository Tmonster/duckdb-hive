PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=hive
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

# Extensions needed for testing: parquet and json for the tables
CORE_EXTENSIONS='parquet;json'

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile

# The tests of test/sql/hive_metastore: against a metastore kept in a DuckDB database with the tables on the local file
# system (no servers), and against the Hive Metastore of scripts/hive_metastore/docker-compose.yml (start it with
# `make hive-fixture` first)
HIVE_COMPOSE=docker compose -f scripts/hive_metastore/docker-compose.yml
TEST_BUILD ?= release
# the metastore creates directories below the warehouse, DuckDB writes files into them: both need to write there
HIVE_WAREHOUSE_DIR=/tmp/duckdb-hive-warehouse
hive-fixture:
	mkdir -p $(HIVE_WAREHOUSE_DIR) && chmod 777 $(HIVE_WAREHOUSE_DIR)
	$(HIVE_COMPOSE) up -d --wait
hive-fixture-down:
	$(HIVE_COMPOSE) down -v --remove-orphans
test-hive-duckdb:
	ASAN_OPTIONS=detect_container_overflow=0 ./build/$(TEST_BUILD)/test/unittest --test-config test/configs/local_hive_duckdb.json 'test/sql/*'
test-hms:
	ASAN_OPTIONS=detect_container_overflow=0 ./build/$(TEST_BUILD)/test/unittest --test-config test/configs/local_hms.json 'test/sql/*'

# Interop with Apache Hive's engine (test/sql/interop): a Hive Metastore and a HiveServer2 from
# scripts/hive_interop/docker-compose.yml (start them with `make hive-interop-fixture` first). Hive writes the tables
# verify_read reads (scripts/hive_interop/seed), and reads the tables verify_write writes, comparing its results to
# the .hql.out files next to the tests (scripts/hive_interop/verify_write.sh)
HIVE_INTEROP_COMPOSE=docker compose -f scripts/hive_interop/docker-compose.yml
HIVE_INTEROP_WAREHOUSE_DIR=/tmp/duckdb-hive-interop-warehouse
hive-interop-fixture:
	mkdir -p $(HIVE_INTEROP_WAREHOUSE_DIR) && chmod 777 $(HIVE_INTEROP_WAREHOUSE_DIR)
	$(HIVE_INTEROP_COMPOSE) up -d --wait
hive-interop-fixture-down:
	$(HIVE_INTEROP_COMPOSE) down -v --remove-orphans
test-hive-interop:
	./scripts/hive_interop/beeline.sh -f /seed/verify_read.sql > /dev/null
	ASAN_OPTIONS=detect_container_overflow=0 ./build/$(TEST_BUILD)/test/unittest --test-config test/configs/hive_interop.json 'test/sql/interop/*'
	./scripts/hive_interop/verify_write.sh

# The benchmarks of benchmark/ (TPC-H and TPC-DS at SF10, many_partitions): a Hive Metastore that keeps its catalog in
# Postgres over JDBC, from scripts/hive_benchmark/docker-compose.yml. The fixture downloads the Postgres JDBC driver,
# which the Hive image lacks. `make hive-benchmark-fixture`, then for example
# `./build/release/benchmark/benchmark_runner 'benchmark/tpch/sf10/.*'`
HIVE_BENCHMARK_COMPOSE=docker compose -f scripts/hive_benchmark/docker-compose.yml
HIVE_BENCHMARK_WAREHOUSE_DIR=/tmp/duckdb-hive-benchmark-warehouse
PG_JDBC_VERSION=42.7.4
PG_JDBC_SHA256=188976721ead8e8627eb6d8389d500dccc0c9bebd885268a3047180274a6031e
PG_JDBC_JAR=scripts/hive_benchmark/lib/postgresql.jar
$(PG_JDBC_JAR):
	mkdir -p $(dir $@)
	curl -sSfL -o $@.tmp https://repo1.maven.org/maven2/org/postgresql/postgresql/$(PG_JDBC_VERSION)/postgresql-$(PG_JDBC_VERSION).jar
	echo "$(PG_JDBC_SHA256)  $@.tmp" | sha256sum -c -
	mv $@.tmp $@
hive-benchmark-fixture: $(PG_JDBC_JAR)
	mkdir -p $(HIVE_BENCHMARK_WAREHOUSE_DIR) && chmod 777 $(HIVE_BENCHMARK_WAREHOUSE_DIR)
	$(HIVE_BENCHMARK_COMPOSE) up -d --wait
hive-benchmark-fixture-down:
	$(HIVE_BENCHMARK_COMPOSE) down -v --remove-orphans
