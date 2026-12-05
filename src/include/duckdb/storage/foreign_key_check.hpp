//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/foreign_key_check.hpp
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
struct DataTableInfo;
class DuckTableEntry;
class DuckTransaction;
class RemovedKeyCheck;
struct ForeignKeyInfo;

//! The deleted rows of a statement whose key a live child row referenced, by key (they are unreadable after)
class StatementDeletedRows {
public:
	StatementDeletedRows(ClientContext &context, DuckTableEntry &table);
	~StatementDeletedRows();

	//! Whether a foreign key references the table (else no deleted row is kept)
	static bool IsReferenced(DuckTableEntry &table);

	//! Adds committed rows that are about to be deleted (one thread at a time)
	void AddCommittedRows(ClientContext &context, DataTable &table, Vector &row_ids, idx_t count);
	//! Adds local rows that are about to be deleted (one thread at a time)
	void AddLocalRows(ClientContext &context, DataTable &table, Vector &row_ids, idx_t count);
	//! Moves the rows of a thread or a MERGE INTO action into this one; concurrent callers are serialized
	void Combine(StatementDeletedRows &other);
	//! Removes the rows, once they are checked
	void Reset();
	//! Keeps every deleted row instead of selecting the referenced ones first (they are checked right after)
	void KeepAllRows() {
		keep_all_rows = true;
	}

private:
	friend class ForeignKeyCheck;

	DuckTableEntry &table;
	//! The referenced columns of the table, sorted
	vector<PhysicalIndex> key_columns;
	//! Whether every row is kept: the table references itself (the statement can change the children), or the rows
	//! are checked after each delete
	bool keep_all_rows;
	//! The key columns followed by the row id
	vector<LogicalType> row_types;
	mutex lock;
	//! The deleted rows that a live child row referenced (created with the first one)
	unique_ptr<ColumnDataCollection> rows;
	//! Selects the referenced rows (created with the first deleted rows)
	unique_ptr<RemovedKeyCheck> referenced_check;

private:
	void AddRows(ClientContext &context, DataChunk &keys);
	void AppendRows(ClientContext &context, DataChunk &keys);
};

//! Checks the keys of new child rows against the live rows of the parent table of one foreign key; the parent and
//! the version of it that holds its committed rows are resolved once
class ParentKeyCheck {
public:
	//! key_positions: the child key columns of the foreign key in the checked rows
	ParentKeyCheck(DuckTransaction &transaction, DuckTableEntry &child, const ForeignKeyInfo &foreign_key,
	               vector<PhysicalIndex> key_positions);

	//! Whether a non-NULL key of the rows has no live parent
	bool HasMissingKeys(DataChunk &rows);
	//! Throws if a non-NULL key of the rows has no live parent
	void VerifyRows(DataChunk &rows);

private:
	//! The first non-NULL key (in the layout of the parent table) that has no live parent row
	optional_idx FindMissingKey(DataChunk &keys);

private:
	DuckTransaction &transaction;
	const ForeignKeyInfo &foreign_key;
	DuckTableEntry &parent;
	optional_ptr<DuckTableEntry> committed_parent;
	vector<LogicalType> parent_types;
	vector<PhysicalIndex> key_positions;
};

//! Foreign key checks against the live rows: the committed and own rows, minus the ones the transaction deleted
class ForeignKeyCheck {
public:
	//! Called before the foreign key with a partner table is checked: whether to check it
	using PartnerFilter = std::function<bool(DuckTableEntry &partner, const ForeignKeyInfo &foreign_key)>;

	//! Throws if a live child row references a key of the deleted rows that no live row holds again
	static void VerifyRemovedKeys(ClientContext &context, StatementDeletedRows &deleted_rows);
	//! Throws if a non-NULL child key of the live local rows in the ranges (all rows if none) has no live parent
	static void VerifyNewRows(ClientContext &context, DuckTransaction &transaction, LocalTableStorage &storage,
	                          optional_ptr<const LocalRowRanges> ranges, const PartnerFilter &filter = nullptr,
	                          LocalScanInterrupt interrupt = LocalScanInterrupt::ALLOWED);
	//! The check of a commit, against the parents removed and children added by commits since the start: throws if
	//! a new row references a missing key or a live row a removed one; needs the commit lock
	static void VerifyCommit(ClientContext &context, DuckTransaction &transaction);
	//! The tables with local storage of the transaction (new rows or deleted committed rows), taken before the commit
	static vector<shared_ptr<DataTableInfo>> GetLocalTables(DuckTransaction &transaction);
	//! Stamps the commit on the tables, which the commit checks of later transactions read; a failed commit removed
	//! and restored keys, so it stamps both sides
	static void StampCommit(transaction_t commit_id, bool failed, const vector<shared_ptr<DataTableInfo>> &local_tables,
	                        const vector<shared_ptr<DataTableInfo>> &deleted_tables);

private:
	//! The commit check of the committed rows that the transaction deleted from the table of the storage
	static void VerifyRemovedKeys(ClientContext &context, DuckTransaction &transaction, LocalTableStorage &storage,
	                              const PartnerFilter &filter);
};

} // namespace duckdb
