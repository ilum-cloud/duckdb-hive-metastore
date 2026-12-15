//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/hms_schema_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "hms_api.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "storage/hms_table_set.hpp"
#include "duckdb/common/mutex.hpp"

namespace duckdb {
class HMSTransaction;

class HMSSchemaEntry : public SchemaCatalogEntry {
public:
	HMSSchemaEntry(Catalog &catalog, CreateSchemaInfo &info);
	~HMSSchemaEntry() override;

	unique_ptr<HMSAPISchema> schema_data;

public:
	optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) override;
	optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
	                                       TableCatalogEntry &table) override;
	optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction, CreateViewInfo &info) override;
	optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) override;
	optional_ptr<CatalogEntry> CreateTableFunction(CatalogTransaction transaction,
	                                               CreateTableFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateCopyFunction(CatalogTransaction transaction,
	                                              CreateCopyFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreatePragmaFunction(CatalogTransaction transaction,
	                                                CreatePragmaFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateCollation(CatalogTransaction transaction, CreateCollationInfo &info) override;
	optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction, CreateTypeInfo &info) override;
	void Alter(CatalogTransaction transaction, AlterInfo &info) override;
	void Scan(ClientContext &context, CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	void Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	void DropEntry(ClientContext &context, DropInfo &info) override;
	optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) override;
	//! Finds the closest table name for "did you mean" errors without loading any table
	SimilarCatalogEntry GetSimilarEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) override;

private:
	HMSCatalogSet &GetCatalogSet(CatalogType type);
	optional_ptr<CatalogEntry> ScanFunctionEntry();

private:
	HMSTableSet tables;
	mutex scan_function_lock;
	unique_ptr<CatalogEntry> scan_function;
};

} // namespace duckdb
