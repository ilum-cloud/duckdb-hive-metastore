//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/hms_scan_serialization.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/table_function.hpp"
#include "hms_format_detector.hpp"

namespace duckdb {

//! A scan of a metastore table is a copy of the format's reader (parquet_scan, delta_scan, ...) named after the table.
//! Its plan is written as the table and the files the scan reads, and read back by binding the table again: the
//! readers' own serialization is unavailable (Delta, Iceberg, CSV) or would name an unregistered function.
struct HMSScanSerialization {
	//! Prefix of a scan's function name; duck_lineage reads the table from the rest of it.
	static constexpr const char *FUNCTION_PREFIX = "hms_scan##";

	static string FunctionName(const string &catalog, const string &schema, const string &table);
	static bool IsScanFunctionName(const string &name);
	//! Whether the reader of this format keeps its files in MultiFileBindData, which the serialization reads.
	static bool Supports(const hms::FormatDetectionResult &format);
	//! Sets the callbacks on a scan of catalog.schema.table, or marks it as not serializable.
	static void Configure(TableFunction &function, const string &catalog, const string &schema,
	                      const hms::FormatDetectionResult &format);

	//! What a metastore schema returns for a scan's name when a plan is deserialized: a function that only
	//! deserializes. Called directly, its bind fails.
	static TableFunction Stub();

	static void Serialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
	                      const BoundTableFunction &function);
	static unique_ptr<FunctionData> Deserialize(Deserializer &deserializer, BoundTableFunction &function);
};

} // namespace duckdb
