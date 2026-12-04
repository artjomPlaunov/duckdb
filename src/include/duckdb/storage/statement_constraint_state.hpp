//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/statement_constraint_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/storage/foreign_key_check.hpp"

namespace duckdb {

class ClientContext;
class DuckTableEntry;
struct TableDeleteState;

//! The keys that one DML operator checks once, at the end of its statement, for its target table
class StatementConstraintState {
public:
	StatementConstraintState(ClientContext &context, DuckTableEntry &table, bool deletes);

	//! The state of an operator that checks its keys at the end of the statement (nullptr: checked per chunk)
	static unique_ptr<StatementConstraintState> Create(ClientContext &context, DuckTableEntry &table, bool deletes);

	DuckTableEntry &table;
	//! Whether an appended child key had no parent in another table: checked again in row order at the end
	atomic<bool> missing_parent_keys {false};
	//! The deleted rows whose key a live child referenced (nullptr if the operator deletes no referenced key)
	unique_ptr<StatementDeletedRows> deleted_rows;

public:
	//! Records appended local rows [start, start + count), which are checked and indexed at the end
	void AddNewRows(row_t start, idx_t count);
	//! Takes the recorded rows, in row order
	LocalRowRanges TakeNewRows();
	//! Moves the state of a MERGE INTO action into this one
	void Combine(StatementConstraintState &other);
	//! Moves the deleted rows of a thread into this state
	void Combine(TableDeleteState &delete_state);

private:
	mutex lock;
	//! Not contiguous: other operators of the statement can append to the table in between
	LocalRowRanges new_rows;
};

} // namespace duckdb
