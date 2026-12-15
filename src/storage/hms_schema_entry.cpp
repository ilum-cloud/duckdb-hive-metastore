#include "storage/hms_schema_entry.hpp"
#include "storage/hms_catalog.hpp"
#include "storage/hms_table_entry.hpp"
#include "storage/hms_transaction.hpp"
#include "storage/hms_scan_serialization.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/catalog/similar_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/constraints/list.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"

namespace duckdb {

HMSSchemaEntry::HMSSchemaEntry(Catalog &catalog, CreateSchemaInfo &info)
    : SchemaCatalogEntry(catalog, info), tables(*this) {
}

HMSSchemaEntry::~HMSSchemaEntry() {
}

optional_ptr<CatalogEntry> HMSSchemaEntry::CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) {
	auto &base_info = info.Base();
	auto table_name = base_info.GetTableName().GetIdentifierName();
	if (base_info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		throw NotImplementedException("REPLACE ON CONFLICT in CreateTable");
	}
	return tables.CreateTable(transaction.GetContext(), info);
}

optional_ptr<CatalogEntry> HMSSchemaEntry::CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) {
	throw BinderException("HMS databases do not support creating functions");
}

void HMSUnqualifyColumnRef(ParsedExpression &expr) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &colref = expr.Cast<ColumnRefExpression>();
		auto name = std::move(colref.ColumnNamesMutable().back());
		colref.ColumnNamesMutable() = {std::move(name)};
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(expr, HMSUnqualifyColumnRef);
}

optional_ptr<CatalogEntry> HMSSchemaEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
                                                       TableCatalogEntry &table) {
	throw NotImplementedException("CreateIndex");
}

string GetHMSCreateView(CreateViewInfo &info) {
	throw NotImplementedException("GetCreateView");
}

optional_ptr<CatalogEntry> HMSSchemaEntry::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
	if (info.sql.empty()) {
		throw BinderException("Cannot create view in HMS that originated from an "
		                      "empty SQL statement");
	}
	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ||
	    info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		auto current_entry = GetEntry(transaction, CatalogType::VIEW_ENTRY, info.GetViewName());
		if (current_entry) {
			if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
				return current_entry;
			}
			throw NotImplementedException("REPLACE ON CONFLICT in CreateView");
		}
	}
	throw NotImplementedException("CREATE VIEW is not supported for Hive Metastore catalogs");
}

optional_ptr<CatalogEntry> HMSSchemaEntry::CreateType(CatalogTransaction transaction, CreateTypeInfo &info) {
	throw BinderException("HMS databases do not support creating types");
}

optional_ptr<CatalogEntry> HMSSchemaEntry::CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) {
	throw BinderException("HMS databases do not support creating sequences");
}

optional_ptr<CatalogEntry> HMSSchemaEntry::CreateTableFunction(CatalogTransaction transaction,
                                                               CreateTableFunctionInfo &info) {
	throw BinderException("HMS databases do not support creating table functions");
}

optional_ptr<CatalogEntry> HMSSchemaEntry::CreateCopyFunction(CatalogTransaction transaction,
                                                              CreateCopyFunctionInfo &info) {
	throw BinderException("HMS databases do not support creating copy functions");
}

optional_ptr<CatalogEntry> HMSSchemaEntry::CreatePragmaFunction(CatalogTransaction transaction,
                                                                CreatePragmaFunctionInfo &info) {
	throw BinderException("HMS databases do not support creating pragma functions");
}

optional_ptr<CatalogEntry> HMSSchemaEntry::CreateCollation(CatalogTransaction transaction, CreateCollationInfo &info) {
	throw BinderException("HMS databases do not support creating collations");
}

void HMSSchemaEntry::Alter(CatalogTransaction transaction, AlterInfo &info) {
	if (info.type != AlterType::ALTER_TABLE) {
		throw BinderException("Only altering tables is supported for now");
	}
	auto &alter = info.Cast<AlterTableInfo>();
	tables.AlterTable(transaction.GetContext(), alter);
}

bool CatalogTypeIsSupported(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
		return true;
	default:
		return false;
	}
}

void HMSSchemaEntry::Scan(ClientContext &context, CatalogType type,
                          const std::function<void(CatalogEntry &)> &callback) {
	if (type != CatalogType::TABLE_ENTRY) {
		// HMS tables are only exposed as tables: scanning for views would load the same tables again only to be
		// filtered out
		return;
	}
	GetCatalogSet(type).Scan(context, callback);
}
void HMSSchemaEntry::Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) {
	throw NotImplementedException("Scan without context not supported");
}

void HMSSchemaEntry::DropEntry(ClientContext &context, DropInfo &info) {
	if (!CatalogTypeIsSupported(info.type)) {
		throw BinderException("Cannot drop entries of this type from HMS");
	}
	GetCatalogSet(info.type).DropEntry(context, info);
}

optional_ptr<CatalogEntry> HMSSchemaEntry::LookupEntry(CatalogTransaction transaction,
                                                       const EntryLookupInfo &lookup_info) {
	if (lookup_info.GetCatalogType() == CatalogType::TABLE_FUNCTION_ENTRY &&
	    HMSScanSerialization::IsScanFunctionName(lookup_info.GetEntryName())) {
		return ScanFunctionEntry();
	}
	if (!CatalogTypeIsSupported(lookup_info.GetCatalogType())) {
		return nullptr;
	}
	return GetCatalogSet(lookup_info.GetCatalogType()).GetEntry(transaction.GetContext(), lookup_info.GetEntryName());
}

// A deserialized plan names its scans by the function name, in this schema (HMSScanSerialization::Configure); one
// entry answers for all of them, since its function only deserializes.
optional_ptr<CatalogEntry> HMSSchemaEntry::ScanFunctionEntry() {
	lock_guard<mutex> guard(scan_function_lock);
	if (!scan_function) {
		CreateTableFunctionInfo info(HMSScanSerialization::Stub());
		info.internal = true;
		scan_function = make_uniq<TableFunctionCatalogEntry>(catalog, *this, info);
	}
	return scan_function.get();
}

SimilarCatalogEntry HMSSchemaEntry::GetSimilarEntry(CatalogTransaction transaction,
                                                    const EntryLookupInfo &lookup_info) {
	// DuckDB asks every schema of every attached catalog for similar names whenever a lookup fails. The default
	// implementation scans the schema, which would load every table in the metastore (including schema discovery on
	// the object store) just to suggest a name.
	SimilarCatalogEntry result;
	if (!CatalogTypeIsSupported(lookup_info.GetCatalogType())) {
		return result;
	}
	auto &hms_catalog = ParentCatalog().Cast<HMSCatalog>();
	for (auto &table_name :
	     hms_catalog.GetTableNamesForSuggestions(transaction.GetContext(), name.GetIdentifierName())) {
		auto score = StringUtil::SimilarityRating(table_name, lookup_info.GetEntryName());
		if (score > result.score) {
			result.score = score;
			result.name = Identifier(table_name);
		}
	}
	return result;
}

HMSCatalogSet &HMSSchemaEntry::GetCatalogSet(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
		return tables;
	default:
		throw InternalException("Type not supported for GetCatalogSet");
	}
}

} // namespace duckdb
