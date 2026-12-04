//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/append_constraint_mode.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"

namespace duckdb {

//! When the unique keys of the rows appended to the transaction-local storage are probed in the table's indexes and
//! inserted into the transaction-local unique indexes
enum class AppendConstraintMode : uint8_t {
	//! With every appended chunk: where there is no operator end, or the conflicts are resolved per row
	PER_CHUNK = 0,
	//! Once at the end of the statement, by DataTable::VerifyStatementConstraints
	STATEMENT_END = 1
};

} // namespace duckdb
