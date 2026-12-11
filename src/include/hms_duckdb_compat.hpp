#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/named_parameter_map.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/main/client_context.hpp"

#ifdef HMS_DUCKDB_V2
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/table_index.hpp"
#endif

namespace duckdb {

#ifdef HMS_DUCKDB_V2
using HMSIdentifier = Identifier;
using HMSTableIndex = TableIndex;
using HMSDefaultSchema = optional<Identifier>;
using HMSNamedArguments = named_argument_map_t;

inline const string &HMSName(const Identifier &identifier) {
	return identifier.GetIdentifierName();
}
#else
using HMSIdentifier = string;
using HMSTableIndex = idx_t;
using HMSDefaultSchema = string;
using HMSNamedArguments = named_parameter_map_t;

inline const string &HMSName(const string &name) {
	return name;
}
#endif

inline bool HMSTryCast(const Value &value, const LogicalType &type, Value &result, string *error) {
#ifdef HMS_DUCKDB_V2
	auto cast = value.DefaultTryCastAs(type, error);
	if (!cast) {
		return false;
	}
	result = std::move(*cast);
	return true;
#else
	return value.DefaultTryCastAs(type, result, error);
#endif
}

inline bool HMSInterrupted(ClientContext &context) {
#ifdef HMS_DUCKDB_V2
	return context.IsInterrupted();
#else
	return context.interrupted;
#endif
}

inline const HMSIdentifier &HMSTableName(const CreateTableInfo &info) {
#ifdef HMS_DUCKDB_V2
	return info.GetTableName();
#else
	return info.table;
#endif
}

inline void HMSSetTableName(CreateTableInfo &info, const string &name) {
#ifdef HMS_DUCKDB_V2
	info.SetTableName(Identifier(name));
#else
	info.table = name;
#endif
}

inline const HMSIdentifier &HMSDropName(const DropInfo &info) {
#ifdef HMS_DUCKDB_V2
	return info.GetQualifiedName().Name();
#else
	return info.name;
#endif
}

} // namespace duckdb
