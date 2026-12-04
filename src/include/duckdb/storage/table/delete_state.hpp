//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/delete_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/storage/foreign_key_check.hpp"
#include "duckdb/storage/table/append_state.hpp"

namespace duckdb {
class StatementConstraintState;
class TableCatalogEntry;

struct TableDeleteState {
	//! The referenced keys are checked at the end of the statement of this state's operator (else per chunk)
	optional_ptr<StatementConstraintState> statement_state;
	//! The referenced rows this thread deleted: moved to the statement state by StatementConstraintState::Combine,
	//! or checked after each delete without one
	unique_ptr<StatementDeletedRows> deleted_rows;
};

} // namespace duckdb
