//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/statement_foreign_keys.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/transaction/local_storage.hpp"

namespace duckdb {

class ClientContext;
class DataTable;
class DuckTableEntry;

//! The rows of a table that foreign keys reference and that one statement deleted: the committed rows by row id, the
//! transaction-local rows by their referenced keys (they cannot be read anymore once deleted)
class StatementDeletedRows {
public:
	StatementDeletedRows(ClientContext &context, DuckTableEntry &table);

	//! Whether a foreign key references the table (else no deleted row is kept)
	static bool IsReferenced(DuckTableEntry &table);

	//! Adds the row ids of committed rows
	void AddCommittedRows(Vector &row_ids, idx_t count);
	//! Adds the keys of local rows: the key columns followed by the row ids
	void AddLocalRows(DataChunk &keys);
	//! Moves the rows of another statement part (a MERGE INTO action) into this one
	void Combine(StatementDeletedRows &other);

	DuckTableEntry &table;
	//! The referenced columns of the table, sorted
	vector<PhysicalIndex> key_columns;
	//! The types of the local rows: the key columns followed by the row id
	vector<LogicalType> local_types;

	mutex lock;
	//! The row ids of the committed rows, in the order they were deleted
	ColumnDataCollection committed_rows;
	//! The keys and row ids of the local rows, in the order they were deleted
	ColumnDataCollection local_rows;
};

//! The foreign key checks at the end of a statement, against the live rows (see ForeignKeyCheck)
class StatementForeignKeyCheck {
public:
	//! Throws if a live child row references a key of the deleted rows that no live row holds again
	static void VerifyDeletedRows(ClientContext &context, StatementDeletedRows &deleted_rows);
	//! Throws if a non-NULL child key of the live local rows in the ranges has no live parent
	static void VerifyNewRows(ClientContext &context, LocalTableStorage &storage, const LocalRowRanges &new_rows);
};

} // namespace duckdb
