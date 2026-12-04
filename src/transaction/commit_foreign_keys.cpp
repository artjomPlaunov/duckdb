#include "duckdb/transaction/commit_foreign_keys.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/logging/log_type.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/constraints/foreign_key_constraint.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/foreign_key_check.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/table_index_list.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"

namespace duckdb {

namespace {

vector<LogicalType> GetPhysicalTypes(TableCatalogEntry &entry) {
	vector<LogicalType> types;
	for (auto &column : entry.GetColumns().Physical()) {
		types.push_back(column.Type());
	}
	return types;
}

//! Whether a commit since the transaction started stamped the table
bool ChangedSinceStart(DuckTransaction &transaction, const atomic<idx_t> &stamp) {
	return stamp.load() > transaction.start_change_sequence;
}

void LogCheck(ClientContext &context, DuckTableEntry &entry, DuckTransaction &transaction, const char *side) {
	DUCKDB_LOG(context, TransactionLogType, entry.ParentCatalog().GetAttached(), side, transaction.GetTransactionId());
}

//! Every non-NULL key of the live local rows of the child table has a live parent
void VerifyLocalChildRows(ClientContext &context, DuckTransaction &transaction, LocalTableStorage &storage,
                          DuckTableEntry &child, const ForeignKeyInfo &foreign_key) {
	if (storage.index_append_mode == IndexAppendMode::INSERT_DUPLICATES) {
		// WAL replay: the rows were checked when they were committed
		return;
	}
	if (storage.GetCollection().GetTotalRows() <= storage.deleted_rows) {
		return;
	}
	auto parent = ForeignKeyCheck::GetPartner(transaction, child, foreign_key);
	if (!parent) {
		return;
	}
	// the statements checked the keys against the parent rows of every commit before the transaction started
	if (!ChangedSinceStart(transaction, parent->GetStorage().GetDataTableInfo()->last_key_removal)) {
		return;
	}
	LogCheck(context, child, transaction, "Foreign key commit check of referencing rows");
	auto parent_types = GetPhysicalTypes(*parent);
	vector<StorageIndex> column_ids;
	for (auto &key : foreign_key.fk_keys) {
		column_ids.emplace_back(key.index);
	}
	vector<PhysicalIndex> scanned_keys;
	for (idx_t i = 0; i < column_ids.size(); i++) {
		scanned_keys.emplace_back(i);
	}
	for (auto &rows : storage.GetCollection().Chunks(transaction, column_ids)) {
		DataChunk keys;
		ForeignKeyCheck::MapKeyColumns(rows, scanned_keys, foreign_key.pk_keys, parent_types, keys);
		ForeignKeyCheck::VerifyChildKeys(transaction, *parent, foreign_key, keys);
	}
}

//! No live row references a key of a parent row that the transaction deleted, unless a live local parent row holds
//! the key again
void VerifyRemovedParentRows(ClientContext &context, DuckTransaction &transaction, LocalTableStorage &storage,
                             DuckTableEntry &parent, const ForeignKeyInfo &foreign_key) {
	auto child = ForeignKeyCheck::GetPartner(transaction, parent, foreign_key);
	if (!child) {
		return;
	}
	// the statements checked the removed keys against the child rows of every commit before the transaction started
	if (!ChangedSinceStart(transaction, child->GetStorage().GetDataTableInfo()->last_append)) {
		return;
	}
	auto &parent_table = parent.GetStorage();
	auto parent_index = ForeignKeyCheck::GetForeignKeyIndex(
	    parent_table.GetDataTableInfo()->GetIndexes(), foreign_key.pk_keys, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE);
	// the referenced key is unique: its delete index holds every committed row that the transaction deleted
	auto delete_index = storage.GetDeleteIndexes().FindEntry(*parent_index);
	if (!delete_index) {
		return;
	}
	unsafe_vector<row_t> row_ids;
	delete_index->GetAllRowIds(row_ids);
	if (row_ids.empty()) {
		return;
	}
	LogCheck(context, parent, transaction, "Foreign key commit check of removed keys");
	std::sort(row_ids.begin(), row_ids.end());

	auto parent_types = GetPhysicalTypes(parent);
	auto child_types = GetPhysicalTypes(*child);
	vector<StorageIndex> column_ids;
	vector<LogicalType> fetch_types;
	vector<PhysicalIndex> fetched_keys;
	for (auto &key : foreign_key.pk_keys) {
		fetched_keys.emplace_back(column_ids.size());
		column_ids.emplace_back(key.index);
		fetch_types.push_back(parent_types[key.index]);
	}
	column_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	fetch_types.push_back(LogicalType::ROW_TYPE);

	DataChunk fetched;
	fetched.Initialize(Allocator::DefaultAllocator(), fetch_types);
	SelectionVector deleted_sel(STANDARD_VECTOR_SIZE);
	SelectionVector removed_sel(STANDARD_VECTOR_SIZE);
	for (idx_t offset = 0; offset < row_ids.size(); offset += STANDARD_VECTOR_SIZE) {
		auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, row_ids.size() - offset);
		Vector fetch_ids(LogicalType::ROW_TYPE, data_ptr_cast(row_ids.data() + offset), count);
		fetched.Reset();
		ColumnFetchState fetch_state(context.GetContext());
		parent_table.FetchCommitted(fetched, column_ids, fetch_ids, count, fetch_state);

		// the rows that the transaction still deletes
		idx_t deleted_count = 0;
		auto fetched_ids = fetched.data.back().Values<row_t>();
		for (idx_t i = 0; i < fetched.size(); i++) {
			if (!ForeignKeyCheck::IsLive(transaction, parent_table, fetched_ids[i].GetValue())) {
				deleted_sel.set_index(deleted_count++, i);
			}
		}
		if (deleted_count == 0) {
			continue;
		}
		DataChunk deleted_rows;
		deleted_rows.InitializeEmpty(fetched.GetTypes());
		deleted_rows.Slice(fetched, deleted_sel, deleted_count);
		DataChunk deleted_keys;
		ForeignKeyCheck::MapKeyColumns(deleted_rows, fetched_keys, foreign_key.pk_keys, parent_types, deleted_keys);

		auto removed_count =
		    ForeignKeyCheck::SelectKeysNotHeldLocally(transaction, parent, foreign_key, deleted_keys, removed_sel);
		if (removed_count == 0) {
			continue;
		}
		DataChunk removed_keys;
		removed_keys.InitializeEmpty(parent_types);
		removed_keys.Slice(deleted_keys, removed_sel, removed_count);
		DataChunk referenced;
		ForeignKeyCheck::MapKeyColumns(removed_keys, foreign_key.pk_keys, foreign_key.fk_keys, child_types, referenced);
		ForeignKeyCheck::VerifyRemovedParentKeys(transaction, *child, foreign_key, referenced);
	}
}

} // namespace

void CommitForeignKeyCheck::Verify(ClientContext &context, DuckTransaction &transaction) {
	for (auto &storage : transaction.GetLocalStorage().GetStorages()) {
		if (storage->is_dropped) {
			continue;
		}
		auto entry = storage->table_entry.load();
		if (!entry) {
			continue;
		}
		for (auto &constraint : entry->GetConstraints()) {
			if (constraint->type != ConstraintType::FOREIGN_KEY) {
				continue;
			}
			auto &foreign_key = constraint->Cast<ForeignKeyConstraint>().info;
			if (foreign_key.IsAppendConstraint()) {
				VerifyLocalChildRows(context, transaction, *storage, *entry, foreign_key);
			}
			if (foreign_key.IsDeleteConstraint()) {
				VerifyRemovedParentRows(context, transaction, *storage, *entry, foreign_key);
			}
		}
	}
}

} // namespace duckdb
