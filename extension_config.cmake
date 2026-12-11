# This file is included by DuckDB's build system. It specifies which extension to load

# Extension from this repo
duckdb_extension_load(hive_metastore
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)
if(COMMAND duckdb_extension_statically_link)
    duckdb_extension_statically_link(hive_metastore)
endif()

# Any extra extensions that should be built
# e.g.: duckdb_extension_load(json)