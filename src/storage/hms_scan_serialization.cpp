#include "storage/hms_scan_serialization.hpp"
#include "storage/hms_multi_file_reader.hpp"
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
	function.SetCatalogName(Identifier(catalog));
	function.SetSchemaName(Identifier(schema));
	if (Supports(format)) {
		function.SetSerializeCallback(Serialize);
		function.SetDeserializeCallback(Deserialize);
		function.verify_serialization = true;
	} else {
		function.SetSerializeCallback(nullptr);
		function.SetDeserializeCallback(nullptr);
		function.verify_serialization = false;
	}
}

static string TableName(const BoundTableFunction &function) {
	auto prefix =
	    function.GetCatalogName().GetIdentifierName() + "." + function.GetSchemaName().GetIdentifierName() + ".";
	auto &name = function.GetName().GetIdentifierName();
	string qualified;
	if (HMSScanSerialization::IsScanFunctionName(name)) {
		qualified = StringUtil::URLDecode(name.substr(strlen(HMSScanSerialization::FUNCTION_PREFIX)));
	}
	if (!StringUtil::StartsWith(qualified, prefix) || qualified.size() == prefix.size()) {
		throw InternalException("hive_metastore: %s is not the scan of a table in %s", name, prefix);
	}
	return qualified.substr(prefix.size());
}

// The files decide what a scan returns: partition filters the optimizer applied to the file list are gone from the
// plan, so a serialized scan names them (the common subplan optimizer merges scans whose serializations are equal).
static vector<string> Files(const FunctionData &bind_data) {
	// Supports() admits only readers built on MultiFileBindData; a reader that changes that must not be read as one
	auto multi_file = dynamic_cast<const MultiFileBindData *>(&bind_data);
	if (!multi_file || !multi_file->file_list) {
		throw NotImplementedException("hive_metastore: the scan keeps no file list to serialize");
	}
	auto &file_list = *multi_file->file_list;
	vector<string> files;
	// The scan of a partitioned table is written as the locations of the partitions it reads. The common subplan
	// optimizer serializes every scan while a query is planned: listing the files here would select and list every
	// partition before join filters can narrow them down.
	if (auto partitions = dynamic_cast<const HMSPartitionFileList *>(&file_list)) {
		for (auto &location : partitions->GetDisplayFileList()) {
			files.push_back(location.path);
		}
		return files;
	}
	// A lazy list (Iceberg's) returns only the files expanded so far; counting expands them all
	(void)file_list.GetTotalFileCount();
	for (auto &file : file_list.GetAllFiles()) {
		files.push_back(file.path);
	}
	return files;
}

void HMSScanSerialization::Serialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                                     const BoundTableFunction &function) {
	if (!bind_data) {
		throw InternalException("hive_metastore: the scan %s has no bind data to serialize",
		                        function.GetName().GetIdentifierName());
	}
	// The names a native table scan writes, so a reader of the plan finds the table the same way
	serializer.WriteProperty(100, "catalog", function.GetCatalogName().GetIdentifierName());
	serializer.WriteProperty(101, "schema", function.GetSchemaName().GetIdentifierName());
	serializer.WriteProperty(102, "table", TableName(function));
	serializer.WriteProperty(103, "files", Files(*bind_data));
}

unique_ptr<FunctionData> HMSScanSerialization::Deserialize(Deserializer &deserializer, BoundTableFunction &function) {
	auto &context = deserializer.Get<ClientContext &>();
	auto catalog = deserializer.ReadProperty<string>(100, "catalog");
	auto schema = deserializer.ReadProperty<string>(101, "schema");
	auto table = deserializer.ReadProperty<string>(102, "table");
	auto files = deserializer.ReadProperty<vector<string>>(103, "files");

	auto &entry = Catalog::GetEntry<TableCatalogEntry>(
	    context, QualifiedName(Identifier(catalog), Identifier(schema), Identifier(table)));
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
	// The call as the plan recorded it, with the behaviour of the table's scan
	BoundTableFunction bound(scan);
	bound.GetArguments() = function.GetArguments();
	bound.SetNamedArguments(function.GetPositionalArgumentCount(), function.GetNamedArguments());
	function = std::move(bound);
	return bind_data;
}

static unique_ptr<FunctionData> StubBind(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &,
                                         vector<Identifier> &) {
	throw BinderException("%s is the scan of a Hive Metastore table and cannot be called; query the table instead",
	                      input.table_function.GetName().GetIdentifierName());
}

TableFunction HMSScanSerialization::Stub() {
	// Takes any arguments: deserializing a plan selects the function by the arguments the table's scan was called
	// with, named ones included
	FunctionSignature signature(
	    {FunctionParameter(Identifier("args"), LogicalType::ANY, {}, FunctionParameterKind::VAR_POSITIONAL),
	     FunctionParameter(Identifier("options"), LogicalType::ANY, {}, FunctionParameterKind::VAR_KEYWORD)},
	    LogicalType::INVALID);
	TableFunction stub(Identifier("hms_scan"), std::move(signature), nullptr, StubBind);
	stub.SetSerializeCallback(Serialize);
	stub.SetDeserializeCallback(Deserialize);
	return stub;
}

} // namespace duckdb
