//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/data_table_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/storage/storage_lock.hpp"
#include "duckdb/storage/table/table_index_list.hpp"

namespace duckdb {
class AttachedDatabase;
class DatabaseInstance;
struct CheckpointOptions;
class TableIOManager;
class RowGroupCollection;

struct DataTableInfo {
	friend class DataTable;

public:
	DataTableInfo(AttachedDatabase &db, shared_ptr<TableIOManager> table_io_manager_p, vector<Identifier> schema_path,
	              Identifier table);

	//! Bind unknown indexes throwing an exception if binding fails.
	//! Only binds the specified index type, or all if no type is specified. With skip_mismatched_keys, an index
	//! whose stored keys bind to other types here is left unbound instead of refused.
	void BindIndexes(ClientContext &context, const optional<string> &index_type = {},
	                 bool skip_mismatched_keys = false);

	//! Whether or not the table is temporary
	bool IsTemporary() const;

	AttachedDatabase &GetDB() const {
		return db;
	}

	TableIOManager &GetIOManager() {
		return *table_io_manager;
	}

	TableIndexList &GetIndexes() {
		return indexes;
	}
	//! Find and move out an IndexStorageInfo by name from the stored collection.
	IndexStorageInfo ExtractIndexStorageInfo(const Identifier &name);
	bool AppendRequiresNewRowGroup(RowGroupCollection &collection, optional_idx checkpoint_id);
	optional_idx CheckpointRowGroupCount(const CheckpointOptions &options) const;
	void VerifyIndexBuffers() const;

	Identifier GetSchemaName();
	//! The full (possibly nested) schema path of the table
	const vector<Identifier> &GetSchemaPath() const;
	Identifier GetTableName();
	void SetTableName(Identifier name);

	//! Stamps the table with the commit id of a commit that removed index keys of the table (or failed)
	void StampKeyRemoval(transaction_t commit_id) {
		last_key_removal = commit_id;
	}
	//! Stamps the table with the commit id of a commit that appended rows to the table (or failed)
	void StampAppend(transaction_t commit_id) {
		last_append = commit_id;
	}
	//! Whether a commit after the start of the transaction removed index keys of the table
	bool KeysRemovedSince(transaction_t start_time) const {
		return last_key_removal.load() > start_time;
	}
	//! Whether a commit after the start of the transaction appended rows to the table
	bool AppendedSince(transaction_t start_time) const {
		return last_append.load() > start_time;
	}

private:
	//! The commit id of the last commit that removed index keys of the table, or that failed
	atomic<transaction_t> last_key_removal {0};
	//! The commit id of the last commit that appended rows to the table, or that failed
	atomic<transaction_t> last_append {0};
	//! The database instance of the table
	AttachedDatabase &db;
	//! The table IO manager
	shared_ptr<TableIOManager> table_io_manager;
	//! Lock for modifying the name
	mutex name_lock;
	//! The (possibly nested) schema path of the table, outermost schema first
	vector<Identifier> schema_path;
	//! The name of the table
	Identifier table;
	//! The physical list of indexes of this table
	TableIndexList indexes;
	//! Index storage information of the indexes created by this table
	vector<IndexStorageInfo> index_storage_infos;
	//! The last seen checkpoint while doing a concurrent operation, if any
	optional_idx last_seen_checkpoint;
	//! The amount of row groups the checkpoint is processing
	optional_idx checkpoint_row_group_count;
};

} // namespace duckdb
