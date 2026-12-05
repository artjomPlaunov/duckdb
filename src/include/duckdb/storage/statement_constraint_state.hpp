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
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/storage/foreign_key_check.hpp"

namespace duckdb {

class ClientContext;
class DuckTableEntry;
struct TableDeleteState;

//! The keys that one DML operator checks once, at the end of its statement, for its target table
class StatementConstraintState {
public:
	explicit StatementConstraintState(DuckTableEntry &table);

	//! The state of an operator that appends and checks its keys at the end of the statement (nullptr: checked per
	//! chunk, or nothing to check)
	static unique_ptr<StatementConstraintState> CreateForAppends(ClientContext &context, DuckTableEntry &table);
	//! As CreateForAppends, for an operator that also deletes (a delete or an update)
	static unique_ptr<StatementConstraintState> CreateForDeletes(ClientContext &context, DuckTableEntry &table);

	DuckTableEntry &table;
	//! Whether an appended child key had no parent in another table: checked again in row order at the end
	atomic<bool> missing_parent_keys {false};
	//! The deleted rows whose key a live child referenced (nullptr if the operator deletes no referenced key)
	unique_ptr<StatementDeletedRows> deleted_rows;

public:
	//! Records appended local rows [start, start + count), which are checked and indexed at the end; a small chunk
	//! of them (with the storage's deleted row count) is kept if it is the only one
	void AddNewRows(row_t start, idx_t count, optional_ptr<DataChunk> chunk = nullptr, idx_t deleted_rows = 0);
	//! Takes the recorded rows, in row order
	LocalRowRanges TakeNewRows();
	//! Takes the kept chunk if it holds all recorded rows and no row of the storage was deleted since (else nullptr)
	unique_ptr<DataChunk> TakeNewRowsChunk(idx_t deleted_rows);
	//! Moves the state of a MERGE INTO action into this one
	void Combine(StatementConstraintState &other);
	//! Moves the deleted rows of a thread into this state
	void Combine(TableDeleteState &delete_state);

private:
	mutex lock;
	//! Not contiguous: other operators of the statement can append to the table in between
	LocalRowRanges new_rows;
	//! The only appended chunk, if it is small: the end of the statement reads it instead of scanning the storage
	unique_ptr<DataChunk> new_rows_chunk;
	idx_t new_rows_chunk_deleted_rows = 0;
};

} // namespace duckdb
