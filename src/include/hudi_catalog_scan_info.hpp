#pragma once

#include "duckdb/function/table_function.hpp"

namespace duckdb {

// Shared with the Hudi/HMS companion extension. Only a catalog binding can supply this
// context. Keep the definition in sync across both extensions built for the same DuckDB ABI.
struct HudiCatalogScanInfo : public TableFunctionInfo {
	explicit HudiCatalogScanInfo(TableCatalogEntry &table) : table(table) {
	}

	TableCatalogEntry &table;
};

} // namespace duckdb
