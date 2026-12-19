#include "storage/hms_catalog.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/storage/database_size.hpp"
#include "storage/hms_schema_entry.hpp"
#include "storage/hms_transaction.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

#include "storage/hms_table_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "hms_constants.hpp"
#include "hms_format_detector.hpp"
#include "hms_path_utils.hpp"

namespace duckdb {

HMSCatalog::HMSCatalog(AttachedDatabase &db_p, const string &internal_name, AttachOptions &attach_options,
                       string endpoint_p, const string &default_schema, const string &warehouse_location,
                       string catalog_name_p, idx_t metadata_cache_ttl_seconds, HMSPartitionMode partition_mode,
                       HMSPartitionFilterPushdown partition_filter_pushdown, bool dynamic_partition_pruning)
    : Catalog(db_p), internal_name(internal_name), access_mode(attach_options.access_mode),
      endpoint(std::move(endpoint_p)), warehouse_location(warehouse_location), schemas(*this),
      default_schema(default_schema), catalog_name(std::move(catalog_name_p)),
      metadata_cache_ttl(std::chrono::seconds(metadata_cache_ttl_seconds)), partition_mode(partition_mode),
      partition_filter_pushdown(partition_filter_pushdown), dynamic_partition_pruning(dynamic_partition_pruning),
      cache_generation(0) {
}

HMSCatalog::~HMSCatalog() = default;

void HMSCatalog::Initialize(bool load_builtin) {
}

optional_ptr<CatalogEntry> HMSCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		DropInfo try_drop;
		try_drop.type = CatalogType::SCHEMA_ENTRY;
		try_drop.SetQualifiedName(GetName(), Identifier(), info.SchemaName());
		try_drop.if_not_found = OnEntryNotFound::RETURN_NULL;
		try_drop.cascade = false;
		schemas.DropEntry(transaction.GetContext(), try_drop);
	}
	return schemas.CreateSchema(transaction.GetContext(), info);
}

void HMSCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	return schemas.DropEntry(context, info);
}

void HMSCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	schemas.Scan(context, [&](CatalogEntry &schema) { callback(schema.Cast<HMSSchemaEntry>()); });
}

optional_ptr<SchemaCatalogEntry> HMSCatalog::LookupSchema(CatalogTransaction transaction,
                                                          const EntryLookupInfo &schema_lookup,
                                                          OnEntryNotFound if_not_found) {
	if (schema_lookup.GetEntryName() == DEFAULT_SCHEMA && default_schema != DEFAULT_SCHEMA) {
		if (default_schema.empty()) {
			throw InvalidInputException(
			    "Default schema for catalog '%s' not found. This means auto-detection of default schema failed. Please "
			    "specify a DEFAULT_SCHEMA on ATTACH: `ATTACH '..' (TYPE hive_metastore, DEFAULT_SCHEMA 'my_schema')`",
			    GetName());
		}
		return GetSchema(transaction, Identifier(default_schema), if_not_found);
	}
	auto entry = schemas.GetEntry(transaction.GetContext(), schema_lookup.GetEntryName());
	if (!entry) {
		if (if_not_found != OnEntryNotFound::RETURN_NULL) {
			throw BinderException("Schema with name \"%s\" not found", schema_lookup.GetEntryName());
		}
		return nullptr;
	}
	return &entry->Cast<SchemaCatalogEntry>();
}

bool HMSCatalog::InMemory() {
	return false;
}

string HMSCatalog::GetDBPath() {
	return internal_name;
}

optional<Identifier> HMSCatalog::GetDefaultSchema() const {
	return Identifier(default_schema);
}

DatabaseSize HMSCatalog::GetDatabaseSize(ClientContext &context) {
	if (default_schema.empty()) {
		throw InvalidInputException("Attempting to fetch the database size - but no database was provided "
		                            "in the connection string");
	}
	DatabaseSize size;
	return size;
}

void HMSCatalog::ClearCache() {
	// Catalog sets pick up the new generation on their next access. Nothing is freed: queries that are still running
	// may reference the entries loaded so far.
	cache_generation++;
}

vector<string> HMSCatalog::GetTableNamesForSuggestions(ClientContext &context, const string &schema_name) {
	// Suggestions are best effort. A failed lookup asks up to catalog_error_max_schemas schemas, so keep the names for
	// at least a second: one metastore call serves all of them, even with METADATA_CACHE_TTL 0.
	auto max_age = MaxValue<std::chrono::steady_clock::duration>(metadata_cache_ttl, std::chrono::seconds(1));
	{
		lock_guard<mutex> guard(suggestion_lock);
		if (suggestion_names_loaded && suggestion_names_generation == GetCacheGeneration() &&
		    std::chrono::steady_clock::now() - suggestion_names_loaded_at < max_age) {
			auto names = suggestion_names.find(schema_name);
			return names == suggestion_names.end() ? vector<string>() : names->second;
		}
	}
	auto generation = GetCacheGeneration();
	case_insensitive_map_t<vector<string>> names;
	try {
		names = HMSAPI::GetAllTableNames(context, endpoint);
	} catch (std::exception &ex) {
		if (ErrorData(ex).Type() == ExceptionType::INTERRUPT) {
			throw;
		}
		// e.g. a metastore without get_table_meta: list only this schema
		try {
			return HMSAPI::GetTableNames(context, schema_name, endpoint);
		} catch (std::exception &list_ex) {
			if (ErrorData(list_ex).Type() == ExceptionType::INTERRUPT) {
				throw;
			}
			return vector<string>();
		}
	}
	vector<string> result;
	auto schema_names = names.find(schema_name);
	if (schema_names != names.end()) {
		result = schema_names->second;
	}
	lock_guard<mutex> guard(suggestion_lock);
	suggestion_names = std::move(names);
	suggestion_names_loaded = true;
	suggestion_names_generation = generation;
	suggestion_names_loaded_at = std::chrono::steady_clock::now();
	return result;
}

ErrorData HMSCatalog::SupportsCreateTable(BoundCreateTableInfo &info) {
	auto &base = info.Base();
	if (!base.partition_keys.empty()) {
		return ErrorData(ExceptionType::CATALOG,
		                 "PARTITIONED BY is not supported for tables in a hive_metastore catalog");
	}
	if (!base.sort_keys.empty()) {
		return ErrorData(ExceptionType::CATALOG, "SORTED BY is not supported for tables in a hive_metastore catalog");
	}
	// Accept the WITH clause and copy its constant values (stringified) into `tags`, which the
	// downstream HMSTableSet::CreateTable reads to drive format/location selection. Booleans like
	// `external_table=true` parse as CAST('t' AS BOOLEAN), so a CastExpression over a constant
	// is folded here. Non-constant expressions (e.g. function calls) are rejected — we don't
	// bind expressions on the CREATE path.
	for (auto &opt : base.options) {
		if (!opt.second) {
			continue;
		}
		Value val;
		auto *expr = opt.second.get();
		if (expr->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
			val = expr->Cast<ConstantExpression>().GetLiteral().ToValue();
		} else if (expr->GetExpressionType() == ExpressionType::OPERATOR_CAST) {
			auto &cast_expr = expr->Cast<CastExpression>();
			if (cast_expr.Child().GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
				return ErrorData(
				    ExceptionType::BINDER,
				    StringUtil::Format("CREATE TABLE option '%s' must be a constant string literal", opt.first));
			}
			auto &inner = cast_expr.Child().Cast<ConstantExpression>();
			// Fold the cast where DuckDB has a registered implementation (covers numeric →
			// numeric, VARCHAR → BOOLEAN for `true`/`t`/`false`/`f` via the postgres grammar,
			// etc). The stored tag is the post-cast form (e.g. "true"/"false" for BOOLEAN).
			// When the cast has no implementation, fall back to the inner constant; HMS
			// treats tags as opaque strings so storing the raw value is still meaningful.
			auto value = inner.GetLiteral().ToValue();
			auto type = TransformStringToLogicalTypeId(cast_expr.TargetType().ToString());
			auto casted = value.DefaultTryCastAs(LogicalType(type));
			val = casted ? std::move(*casted) : std::move(value);
		} else {
			return ErrorData(
			    ExceptionType::BINDER,
			    StringUtil::Format("CREATE TABLE option '%s' must be a constant string literal", opt.first));
		}
		if (val.IsNull()) {
			continue;
		}
		// Lowercase the key before storing. `InsertionOrderPreservingMap::find` is itself
		// case-insensitive, but `BuildThriftTable` copies these tags verbatim into the
		// Thrift `table.parameters` (a `std::map<string,string>` — case-sensitive) where
		// later `find("location")` / external readers expect canonical lowercase keys.
		// Without folding here, `WITH ("Format"='parquet')` would persist "Format" into
		// HMS and silently mis-key downstream consumers.
		base.tags[StringUtil::Lower(opt.first)] = val.ToString();
	}
	base.options.clear();
	return ErrorData();
}

static string JoinDirAndFile(const string &dir, const string &file) {
	if (dir.empty()) {
		return file;
	}
	if (dir.back() == '/') {
		return dir + file;
	}
	return dir + "/" + file;
}

// Parquet and CSV receive one output file. Hudi receives its table root and commits the statement itself.
static PhysicalOperator &PlanHMSWrite(ClientContext &context, PhysicalPlanGenerator &planner, HMSTableEntry &hms_table,
                                      PhysicalOperator &child_plan, const vector<LogicalType> &output_types,
                                      idx_t estimated_cardinality, const string &hudi_operation = "",
                                      vector<Identifier> column_names = {}) {
	if (!hms_table.table_data) {
		throw InternalException("HMS table '%s' has no metadata", hms_table.name);
	}
	if (!hms_table.table_data->partition_keys.empty()) {
		throw NotImplementedException("Writing partitioned HMS tables is not yet supported (table '%s').",
		                              hms_table.name);
	}
	// Refuse writes when the HMS-stored location is empty: `JoinDirAndFile("", "data_<uuid>.…")`
	// would yield a relative filename and INSERT would silently write to the DuckDB process cwd.
	if (hms_table.table_data->storage_location.empty()) {
		throw IOException("HMS table '%s' has no storage_location set in the metastore; refusing to write",
		                  hms_table.name);
	}

	auto format_result = hms::FormatDetector::Detect(*hms_table.table_data);
	if (!hudi_operation.empty() && !format_result.IsHudi()) {
		throw NotImplementedException("UPDATE and DELETE on HMS are supported for Hudi tables");
	}
	string format_name;
	if (format_result.IsHudi()) {
		format_name = hms::format::HUDI;
	} else if (format_result.format == hms::TableFormat::PARQUET) {
		format_name = hms::format::PARQUET;
	} else if (format_result.format == hms::TableFormat::CSV) {
		format_name = hms::format::CSV;
	} else {
		throw NotImplementedException(
		    "INSERT is not yet supported for the storage format of HMS table '%s' (input_format=%s, serde=%s). Only "
		    "non-partitioned Parquet, CSV and Hudi tables are currently writable.",
		    hms_table.name, hms_table.table_data->input_format, hms_table.table_data->serialization_lib);
	}

	// Look up the COPY function in the system catalog. THROW_EXCEPTION here makes the error
	// surface as "Catalog Error: Copy Function with name parquet does not exist" if the
	// extension isn't loaded, which is the right user signal.
	CatalogEntryRetriever entry_retriever {context};
	auto &system_catalog = Catalog::GetSystemCatalog(context);
	auto entry = system_catalog.GetEntry(
	    entry_retriever,
	    EntryLookupInfo(CatalogType::COPY_FUNCTION_ENTRY,
	                    QualifiedName(system_catalog.GetName(), Identifier::DefaultSchema(), Identifier(format_name))),
	    format_result.IsHudi() ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION);
	if (!entry) {
		throw NotImplementedException("Writing Hudi tables requires a write-enabled Hudi extension");
	}
	auto &copy_function_entry = entry->Cast<CopyFunctionCatalogEntry>();
	CopyFunction function = copy_function_entry.function;
	if (!function.copy_to_bind) {
		throw NotImplementedException("COPY function '%s' does not support catalog writes", format_name);
	}

	vector<LogicalType> column_types;
	if (hudi_operation.empty()) {
		for (const auto &column : hms_table.GetColumns().Physical()) {
			column_names.push_back(column.Name());
			column_types.push_back(column.Type());
		}
	} else {
		column_types = child_plan.GetTypes();
	}

	auto copy_info = make_uniq<CopyInfo>();
	copy_info->format = format_name;
	copy_info->file_path = hms_table.table_data->storage_location;
	if (format_result.format == hms::TableFormat::CSV) {
		// Hive's LazySimpleSerDe stores no header line; align the DuckDB CSV writer accordingly.
		copy_info->options["header"] = {Value::BOOLEAN(false)};
		// Match the SerDe delimiter we record on CREATE TABLE (',').
		auto delim_it = hms_table.table_data->serde_parameters.find(hms::serde_param::FIELD_DELIM);
		string delim = delim_it != hms_table.table_data->serde_parameters.end() ? delim_it->second : ",";
		copy_info->options["delim"] = {Value(delim)};
	}
	CopyFunctionBindInput bind_input(*copy_info, function.function_info);
	bind_input.file_extension = function.extension;
	// Cloud schemes (s3a, oss, cos, cosn) are rewritten to s3:// so DuckDB's httpfs can write.
	string write_dir = hms::PathUtils::RewriteS3CompatibleScheme(hms_table.table_data->storage_location);

	// UUID-suffixed filename — avoids collisions across concurrent INSERTs into the same table.
	string filename = "data_" + UUID::ToString(UUID::GenerateRandomUUID()) + "." + function.extension;
	string file_path = JoinDirAndFile(write_dir, filename);
	if (format_result.IsHudi()) {
		auto path = hms::PathUtils::NormalizeScanPath(hms_table.table_data->storage_location, *hms_table.table_data,
		                                              format_result);
		if (path.needs_s3_config) {
			throw BinderException("Writing Hudi through HMS requires a table location with a scoped S3 secret");
		}
		file_path = path.scan_path;
		copy_info->file_path = file_path;
		// Hive Sync uses the base-file input format for both CoW and MoR
		// read-optimized registrations. The writer checks the actual layout.
		copy_info->options["hms_copy_on_write_only"] = {
		    Value::BOOLEAN(hms_table.table_data->input_format == hms::storage_format::HUDI_PARQUET_INPUT)};
		if (!hudi_operation.empty()) {
			auto binding = HMSTransaction::Get(context, hms_table.catalog).GetHudiWriteBinding(hms_table);
			copy_info->options["hms_operation"] = {Value(hudi_operation)};
			copy_info->options["hms_snapshot"] = {Value(binding.snapshot)};
		}
	}
	auto bind_data = function.copy_to_bind(context, bind_input, column_names, column_types);

	auto &copy_op =
	    planner.Make<PhysicalCopyToFile>(output_types, function, std::move(bind_data), estimated_cardinality);
	auto &cast_copy = copy_op.Cast<PhysicalCopyToFile>();
	cast_copy.file_path = file_path;
	cast_copy.use_tmp_file = false; // remote object stores: tmp_file + rename is slow/unsafe
	cast_copy.overwrite_mode = CopyOverwriteMode::COPY_ERROR_ON_CONFLICT;
	cast_copy.file_extension = function.extension;
	cast_copy.per_thread_output = false;
	cast_copy.return_type = CopyFunctionReturnType::CHANGED_ROWS;
	cast_copy.partition_output = false;
	if (format_result.IsHudi()) {
		cast_copy.batch_size = STANDARD_VECTOR_SIZE;
	}
	cast_copy.write_partition_columns = false;
	cast_copy.names = column_names;
	cast_copy.expected_types = column_types;
	cast_copy.parallel = false; // single-threaded write; safer default for one-file-per-INSERT
	cast_copy.write_empty_file = false;
	cast_copy.hive_file_pattern = false;
	cast_copy.children.push_back(child_plan);
	return copy_op;
}

PhysicalOperator &HMSCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                         optional_ptr<PhysicalOperator> plan) {
	if (!plan) {
		throw NotImplementedException("INSERT without a source plan is not supported on HMS tables");
	}
	if (op.return_chunk) {
		throw NotImplementedException("RETURNING is not supported for INSERT on HMS tables");
	}
	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw NotImplementedException("ON CONFLICT is not supported for INSERT on HMS tables");
	}

	auto &hms_table = op.table.Cast<HMSTableEntry>();

	// Partial-column INSERT needs a defaults projection so the child plan's output
	// width matches the table's physical column count.
	optional_ptr<PhysicalOperator> insert_plan = plan;
	if (!op.column_index_map.empty()) {
		insert_plan = planner.ResolveDefaultsProjection(op, *insert_plan);
	}

	return PlanHMSWrite(context, planner, hms_table, *insert_plan, op.types, op.estimated_cardinality);
}

PhysicalOperator &HMSCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalCreateTable &op, PhysicalOperator &plan) {
	// Pre-validate the requested format BEFORE registering the table in HMS. Without this guard,
	// CTAS to an unsupported format (avro/delta/iceberg/orc) creates the metastore entry, then
	// PlanHMSWrite throws NotImplementedException — leaving an orphan entry that the user has to
	// DROP manually. Force WITH-clause options to be folded into tags first; SupportsCreateTable
	// is idempotent (it clears base.options after the first pass), so calling it here and again
	// from inside Catalog::CreateTable below is harmless.
	auto support_err = SupportsCreateTable(*op.info);
	if (support_err.HasError()) {
		support_err.Throw();
	}
	auto &base = op.info->Base();
	string fmt;
	auto fmt_it = base.tags.find("format");
	if (fmt_it != base.tags.end()) {
		fmt = fmt_it->second;
	} else {
		auto prov_it = base.tags.find("provider");
		if (prov_it != base.tags.end()) {
			fmt = prov_it->second;
		}
	}
	fmt = StringUtil::Lower(fmt);
	StringUtil::Trim(fmt);
	if (!fmt.empty() && fmt != hms::format::PARQUET && fmt != hms::format::CSV) {
		throw NotImplementedException(
		    "CREATE TABLE AS is not supported for format '%s' on HMS tables (only Parquet and CSV are writable).", fmt);
	}

	// Route through Catalog::CreateTable so the schema-level CreateTable path runs (consistent
	// with non-CTAS CREATE TABLE). If the subsequent write fails after this point we leave an
	// empty entry behind — that case is exercised by test/sql/parquet/ctas_orphan_metadata.test.
	auto transaction = GetCatalogTransaction(context);
	auto created_entry = CreateTable(transaction, op.schema, *op.info);
	if (!created_entry) {
		throw IOException("CREATE TABLE AS: failed to register table '%s' in the Hive Metastore", base.GetTableName());
	}
	auto &hms_table = created_entry->Cast<HMSTableEntry>();
	return PlanHMSWrite(context, planner, hms_table, plan, op.types, op.estimated_cardinality);
}

PhysicalOperator &HMSCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                         PhysicalOperator &plan) {
	if (op.return_chunk) {
		throw NotImplementedException("DELETE RETURNING is not supported on HMS tables");
	}
	auto &table = op.table.Cast<HMSTableEntry>();
	if (!table.table_data || !hms::FormatDetector::Detect(*table.table_data).IsHudi()) {
		throw NotImplementedException("DELETE on HMS is supported for Hudi tables");
	}
	vector<unique_ptr<Expression>> expressions;
	expressions.push_back(op.expressions.at(0)->Copy());
	auto &input = planner.Make<PhysicalProjection>(vector<LogicalType> {LogicalType::VARCHAR}, std::move(expressions),
	                                               plan.estimated_cardinality);
	input.children.push_back(plan);
	return PlanHMSWrite(context, planner, table, input, op.types, op.estimated_cardinality, "delete", {"record_key"});
}

PhysicalOperator &HMSCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op) {
	return Catalog::PlanDelete(context, planner, op);
}

PhysicalOperator &HMSCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
                                         PhysicalOperator &plan) {
	if (op.return_chunk) {
		throw NotImplementedException("UPDATE RETURNING is not supported on HMS tables");
	}
	auto &table = op.table.Cast<HMSTableEntry>();
	auto &columns = table.GetColumns();
	vector<unique_ptr<Expression>> bound_columns(columns.PhysicalColumnCount());
	for (idx_t i = 0; i < op.columns.size(); i++) {
		auto index = op.columns[i].index;
		auto &expression = op.expressions[i];
		bound_columns[index] = expression->GetExpressionType() == ExpressionType::VALUE_DEFAULT
		                           ? op.bound_defaults[index]->Copy()
		                           : expression->Copy();
	}
	vector<Identifier> names;
	vector<LogicalType> types;
	vector<unique_ptr<Expression>> expressions;
	for (const auto &column : columns.Physical()) {
		if (StringUtil::StartsWith(StringUtil::Lower(column.Name().GetIdentifierName()), "_hoodie_")) {
			continue;
		}
		auto &expression = bound_columns[column.Physical().index];
		if (!expression) {
			throw InternalException("Hudi UPDATE did not bind a complete data row");
		}
		names.push_back(column.Name());
		types.push_back(column.Type());
		expressions.push_back(std::move(expression));
	}
	auto &input =
	    planner.Make<PhysicalProjection>(std::move(types), std::move(expressions), plan.estimated_cardinality);
	input.children.push_back(plan);
	return PlanHMSWrite(context, planner, table, input, op.types, op.estimated_cardinality, "update", std::move(names));
}

unique_ptr<LogicalOperator> HMSCatalog::BindCreateIndex(Binder &binder, CreateStatement &stmt, TableCatalogEntry &table,
                                                        unique_ptr<LogicalOperator> plan) {
	throw NotImplementedException("HMSCatalog BindCreateIndex");
}

} // namespace duckdb
