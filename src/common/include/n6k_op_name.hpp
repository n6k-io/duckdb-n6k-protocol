#pragma once

#include "n6k_protocol_generated.hpp"

#include <cstdint>

namespace duckdb {
namespace n6k {

inline const char *OpName(uint8_t op) {
	switch (op) {
	case OP_SCHEMA_LIST:
		return "SCHEMA_LIST";
	case OP_CATALOG_LIST:
		return "CATALOG_LIST";
	case OP_TABLES_LIST:
		return "TABLES_LIST";
	case OP_TABLE_SCHEMA:
		return "TABLE_SCHEMA";
	case OP_INSERT:
		return "INSERT";
	case OP_EXEC:
		return "EXEC";
	case OP_QUERY:
		return "QUERY";
	case OP_RPC_SCALAR:
		return "RPC_SCALAR";
	case OP_RPC_TABLE:
		return "RPC_TABLE";
	case OP_CREATE_SCHEMA:
		return "CREATE_SCHEMA";
	case OP_HAS_FUNCTION:
		return "HAS_FUNCTION";
	default:
		return "UNKNOWN";
	}
}

} // namespace n6k
} // namespace duckdb
