# This file is included by DuckDB's build system. It specifies which extension to load

duckdb_extension_load(hive
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)

# Avro backed Hive tables (AvroSerDe) are read with read_avro from the avro extension, which the hive extension loads
# when it reads such a table. Pinned to the hash, and patched with the patches, of the duckdb submodule's
# .github/config/extensions/avro.cmake
if (NOT MINGW)
    duckdb_extension_load(avro
        GIT_URL https://github.com/duckdb/duckdb-avro
        GIT_TAG 4d95356ce9433a14165156dbc6f59dcc91bd4889
        SUBMODULES "third_party/avro-c"
        APPLY_PATCHES
    )
endif()

# dbgen / dsdgen for the TPC-H and TPC-DS benchmarks under benchmark/tpch and benchmark/tpcds
duckdb_extension_load(tpch)
duckdb_extension_load(tpcds)
