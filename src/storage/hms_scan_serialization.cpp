#include "storage/hms_scan_serialization.hpp"
#include "storage/hms_table_entry.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

static constexpr const char *CATALOG_TYPE = "hive_metastore";

string HMSScanSerialization::FunctionName(const string &catalog, const string &schema, const string &table) {
	// URL-encoded, so a name that contains '#' cannot be mistaken for the prefix
	return FUNCTION_PREFIX + StringUtil::URLEncode(catalog + "." + schema + "." + table);
}

bool HMSScanSerialization::IsScanFunctionName(const string &name) {
	return StringUtil::StartsWith(name, FUNCTION_PREFIX);
}

bool HMSScanSerialization::Supports(const hms::FormatDetectionResult &format) {
	switch (format.format) {
	case hms::TableFormat::PARQUET: // parquet_scan
	case hms::TableFormat::DELTA:   // delta_scan, a copy of parquet_scan
	case hms::TableFormat::ICEBERG: // iceberg_scan, a copy of parquet_scan
	case hms::TableFormat::AVRO:    // read_avro
	case hms::TableFormat::CSV:     // read_csv
		return true;
	default:
		return false;
	}
}

void HMSScanSerialization::Configure(TableFunction &function, const string &catalog, const string &schema,
                                     const hms::FormatDetectionResult &format) {
	// Deserializing a plan looks the function up by these names, in the metastore schema (HMSSchemaEntry::LookupEntry)
	function.catalog_name = catalog;
	function.schema_name = schema;
	if (Supports(format)) {
		function.serialize = Serialize;
		function.deserialize = Deserialize;
		function.verify_serialization = true;
	} else {
		function.serialize = nullptr;
		function.deserialize = nullptr;
		function.verify_serialization = false;
	}
}

static string TableName(const TableFunction &function) {
	auto prefix = function.catalog_name + "." + function.schema_name + ".";
	string qualified;
	if (HMSScanSerialization::IsScanFunctionName(function.name)) {
		qualified = StringUtil::URLDecode(function.name.substr(strlen(HMSScanSerialization::FUNCTION_PREFIX)));
	}
	if (!StringUtil::StartsWith(qualified, prefix) || qualified.size() == prefix.size()) {
		throw InternalException("hive_metastore: %s is not the scan of a table in %s.%s", function.name,
		                        function.catalog_name, function.schema_name);
	}
	return qualified.substr(prefix.size());
}

// The files decide what a scan returns: partition filters the optimizer applied to the file list are gone from the
// plan, so a serialized scan names them (the common subplan optimizer merges scans whose serializations are equal).
static vector<string> Files(const FunctionData &bind_data) {
	auto &file_list = *bind_data.Cast<MultiFileBindData>().file_list;
	// A lazy list (Iceberg's) returns only the files expanded so far; counting expands them all
	(void)file_list.GetTotalFileCount();
	vector<string> files;
	for (auto &file : file_list.GetAllFiles()) {
		files.push_back(file.path);
	}
	return files;
}

void HMSScanSerialization::Serialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                                     const TableFunction &function) {
	if (!bind_data) {
		throw InternalException("hive_metastore: the scan %s has no bind data to serialize", function.name);
	}
	// The names a native table scan writes, so a reader of the plan finds the table the same way
	serializer.WriteProperty(100, "catalog", function.catalog_name);
	serializer.WriteProperty(101, "schema", function.schema_name);
	serializer.WriteProperty(102, "table", TableName(function));
	serializer.WriteProperty(103, "files", Files(*bind_data));
}

unique_ptr<FunctionData> HMSScanSerialization::Deserialize(Deserializer &deserializer, TableFunction &function) {
	auto &context = deserializer.Get<ClientContext &>();
	auto catalog = deserializer.ReadProperty<string>(100, "catalog");
	auto schema = deserializer.ReadProperty<string>(101, "schema");
	auto table = deserializer.ReadProperty<string>(102, "table");
	auto files = deserializer.ReadProperty<vector<string>>(103, "files");

	auto &entry = Catalog::GetEntry<TableCatalogEntry>(context, catalog, schema, table);
	if (entry.ParentCatalog().GetCatalogType() != CATALOG_TYPE) {
		throw SerializationException("hive_metastore: %s.%s.%s is no longer a metastore table", catalog, schema, table);
	}
	unique_ptr<FunctionData> bind_data;
	auto scan = entry.Cast<HMSTableEntry>().GetScanFunction(context, bind_data);
	// Not implemented, not an error: DuckDB then keeps the plan it has (Planner::VerifyPlan). The table's files
	// changed, or the optimizer pruned the file list and removed the filters it applied; a new bind would read every
	// file without those filters.
	if (!scan.HasSerializationCallbacks() || Files(*bind_data) != files) {
		throw NotImplementedException("hive_metastore: cannot rebuild the scan of %s.%s.%s, it reads other files than "
		                              "a new bind of the table",
		                              catalog, schema, table);
	}
	function = std::move(scan);
	return bind_data;
}

static unique_ptr<FunctionData> StubBind(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &,
                                         vector<string> &) {
	throw BinderException("%s is the scan of a Hive Metastore table and cannot be called; query the table instead",
	                      input.table_function.name);
}

TableFunction HMSScanSerialization::Stub() {
	TableFunction stub("hms_scan", {}, nullptr, StubBind);
	stub.varargs = LogicalType::ANY;
	stub.serialize = Serialize;
	stub.deserialize = Deserialize;
	return stub;
}

} // namespace duckdb
