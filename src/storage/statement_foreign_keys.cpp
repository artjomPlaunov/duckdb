#include "duckdb/storage/statement_foreign_keys.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/execution/index/bound_index.hpp"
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

//! The foreign keys of a table on one side: where it is referenced (delete side) or where it references (append side)
vector<reference<const ForeignKeyInfo>> GetForeignKeys(DuckTableEntry &table, bool delete_side) {
	vector<reference<const ForeignKeyInfo>> result;
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type != ConstraintType::FOREIGN_KEY) {
			continue;
		}
		auto &info = constraint->Cast<ForeignKeyConstraint>().info;
		if (delete_side ? info.IsDeleteConstraint() : info.IsAppendConstraint()) {
			result.push_back(info);
		}
	}
	return result;
}

//! The sorted distinct columns of the keys
vector<PhysicalIndex> GetKeyColumns(const vector<reference<const ForeignKeyInfo>> &foreign_keys, bool delete_side) {
	set<idx_t> columns;
	for (auto &foreign_key : foreign_keys) {
		for (auto &key : delete_side ? foreign_key.get().pk_keys : foreign_key.get().fk_keys) {
			columns.insert(key.index);
		}
	}
	vector<PhysicalIndex> result;
	for (auto column : columns) {
		result.emplace_back(column);
	}
	return result;
}

//! The positions of the keys in a chunk that holds the given columns
vector<PhysicalIndex> GetKeyPositions(const vector<PhysicalIndex> &keys, const vector<PhysicalIndex> &columns) {
	vector<PhysicalIndex> result;
	for (auto &key : keys) {
		auto entry = std::find(columns.begin(), columns.end(), key);
		D_ASSERT(entry != columns.end());
		result.emplace_back(NumericCast<idx_t>(entry - columns.begin()));
	}
	return result;
}

//! Slices the keys down to the selected rows
void SliceKeys(DataChunk &keys, const SelectionVector &sel, idx_t count, DataChunk &result) {
	result.InitializeEmpty(keys.GetTypes());
	result.Slice(keys, sel, count);
}

//! Selects the removed parent keys (in the layout of the parent table) that no live committed parent row holds again
idx_t SelectKeysNotHeldByCommittedRows(DuckTransaction &transaction, DuckTableEntry &parent,
                                       const ForeignKeyInfo &foreign_key, DataChunk &keys, SelectionVector &sel) {
	auto &parent_table = parent.GetStorage();
	auto parent_index = ForeignKeyCheck::GetForeignKeyIndex(
	    parent_table.GetDataTableInfo()->GetIndexes(), foreign_key.pk_keys, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE);
	vector<bool> held(keys.size(), false);
	parent_index->LookupRowIds(keys, [&](idx_t i, row_t row_id) {
		held[i] = ForeignKeyCheck::IsLive(transaction, parent_table, row_id);
		return !held[i];
	});
	idx_t count = 0;
	for (idx_t i = 0; i < keys.size(); i++) {
		if (!held[i]) {
			sel.set_index(count++, i);
		}
	}
	return count;
}

//! Throws if a live child row references one of the removed keys (in the layout of the parent table) that no live
//! parent row holds again
void VerifyRemovedKeys(DuckTransaction &transaction, DuckTableEntry &parent, DuckTableEntry &child,
                       const ForeignKeyInfo &foreign_key, const vector<LogicalType> &child_types, DataChunk &keys) {
	SelectionVector sel(STANDARD_VECTOR_SIZE);
	auto count = SelectKeysNotHeldByCommittedRows(transaction, parent, foreign_key, keys, sel);
	if (count == 0) {
		return;
	}
	DataChunk not_committed;
	SliceKeys(keys, sel, count, not_committed);
	count = ForeignKeyCheck::SelectKeysNotHeldLocally(transaction, parent, foreign_key, not_committed, sel);
	if (count == 0) {
		return;
	}
	DataChunk removed;
	SliceKeys(not_committed, sel, count, removed);
	DataChunk referenced;
	ForeignKeyCheck::MapKeyColumns(removed, foreign_key.pk_keys, foreign_key.fk_keys, child_types, referenced);
	ForeignKeyCheck::VerifyRemovedParentKeys(transaction, child, foreign_key, referenced);
}

struct LocalRowPosition {
	row_t row_id;
	idx_t chunk_idx;
	idx_t row_idx;

	bool operator<(const LocalRowPosition &other) const {
		return row_id < other.row_id;
	}
};

//! Calls the callback with the deleted local rows in row order, in chunks of the key columns and the row ids
void ScanLocalRowsInOrder(ColumnDataCollection &rows, const std::function<void(DataChunk &chunk)> &callback) {
	if (rows.Count() == 0) {
		return;
	}
	vector<unique_ptr<DataChunk>> chunks;
	vector<LocalRowPosition> positions;
	for (auto &chunk : rows.Chunks()) {
		auto chunk_copy = make_uniq<DataChunk>();
		chunk_copy->Initialize(Allocator::DefaultAllocator(), rows.Types(), chunk.size());
		chunk.Copy(*chunk_copy);
		auto row_ids = chunk_copy->data.back().Values<row_t>();
		for (idx_t i = 0; i < chunk_copy->size(); i++) {
			positions.push_back(LocalRowPosition {row_ids[i].GetValue(), chunks.size(), i});
		}
		chunks.push_back(std::move(chunk_copy));
	}
	if (std::is_sorted(positions.begin(), positions.end())) {
		for (auto &chunk : chunks) {
			callback(*chunk);
		}
		return;
	}
	// deleted by several threads
	std::sort(positions.begin(), positions.end());
	DataChunk sorted;
	sorted.Initialize(Allocator::DefaultAllocator(), rows.Types());
	for (idx_t offset = 0; offset < positions.size(); offset += STANDARD_VECTOR_SIZE) {
		auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, positions.size() - offset);
		sorted.Reset();
		for (idx_t i = 0; i < count; i++) {
			auto &position = positions[offset + i];
			auto &source = *chunks[position.chunk_idx];
			for (idx_t c = 0; c < source.ColumnCount(); c++) {
				sorted.SetValue(c, i, source.GetValue(c, position.row_idx));
			}
		}
		sorted.SetCardinality(count);
		callback(sorted);
	}
}

} // namespace

//! The types of the deleted local rows: the key columns followed by the row id
static vector<LogicalType> GetLocalRowTypes(DuckTableEntry &table, const vector<PhysicalIndex> &key_columns) {
	auto types = GetPhysicalTypes(table);
	vector<LogicalType> result;
	for (auto &column : key_columns) {
		result.push_back(types[column.index]);
	}
	result.push_back(LogicalType::ROW_TYPE);
	return result;
}

StatementDeletedRows::StatementDeletedRows(ClientContext &context, DuckTableEntry &table)
    : table(table), key_columns(GetKeyColumns(GetForeignKeys(table, true), true)),
      local_types(GetLocalRowTypes(table, key_columns)), local_rows(context, local_types) {
}

bool StatementDeletedRows::IsReferenced(DuckTableEntry &table) {
	return !GetForeignKeys(table, true).empty();
}

void StatementDeletedRows::AddCommittedRows(const row_t *row_ids, idx_t count) {
	lock_guard<mutex> guard(lock);
	committed_row_ids.insert(committed_row_ids.end(), row_ids, row_ids + count);
}

void StatementDeletedRows::AddLocalRows(DataChunk &keys) {
	lock_guard<mutex> guard(lock);
	local_rows.Append(keys);
}

void StatementDeletedRows::Combine(StatementDeletedRows &other) {
	if (&other == this) {
		return;
	}
	lock_guard<mutex> guard(lock);
	lock_guard<mutex> other_guard(other.lock);
	committed_row_ids.insert(committed_row_ids.end(), other.committed_row_ids.begin(), other.committed_row_ids.end());
	other.committed_row_ids.clear();
	local_rows.Combine(other.local_rows);
}

void StatementForeignKeyCheck::VerifyDeletedRows(ClientContext &context, StatementDeletedRows &deleted_rows) {
	lock_guard<mutex> guard(deleted_rows.lock);
	auto &parent = deleted_rows.table;
	auto &committed_row_ids = deleted_rows.committed_row_ids;
	if (committed_row_ids.empty() && deleted_rows.local_rows.Count() == 0) {
		return;
	}
	auto &parent_table = parent.GetStorage();
	auto &transaction = DuckTransaction::Get(context, parent_table.db);
	struct Partner {
		reference<const ForeignKeyInfo> foreign_key;
		reference<DuckTableEntry> child;
		vector<LogicalType> child_types;
	};
	vector<Partner> partners;
	for (auto &foreign_key : GetForeignKeys(parent, true)) {
		auto child = ForeignKeyCheck::GetPartner(transaction, parent, foreign_key.get());
		if (child) {
			partners.push_back(Partner {foreign_key, *child, GetPhysicalTypes(*child)});
		}
	}
	if (partners.empty()) {
		return;
	}
	auto parent_types = GetPhysicalTypes(parent);
	auto &key_columns = deleted_rows.key_columns;
	vector<PhysicalIndex> key_positions;
	for (idx_t i = 0; i < key_columns.size(); i++) {
		key_positions.emplace_back(i);
	}
	auto verify = [&](DataChunk &rows) {
		DataChunk keys;
		ForeignKeyCheck::MapKeyColumns(rows, key_positions, key_columns, parent_types, keys);
		for (auto &partner : partners) {
			VerifyRemovedKeys(transaction, parent, partner.child, partner.foreign_key, partner.child_types, keys);
		}
	};

	// the committed rows in row order, then the local rows
	std::sort(committed_row_ids.begin(), committed_row_ids.end());
	committed_row_ids.erase(std::unique(committed_row_ids.begin(), committed_row_ids.end()), committed_row_ids.end());
	vector<StorageIndex> column_ids;
	vector<LogicalType> fetch_types;
	for (auto &column : key_columns) {
		column_ids.emplace_back(column.index);
		fetch_types.push_back(parent_types[column.index]);
	}
	DataChunk fetched;
	fetched.Initialize(Allocator::DefaultAllocator(), fetch_types);
	for (idx_t offset = 0; offset < committed_row_ids.size(); offset += STANDARD_VECTOR_SIZE) {
		auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, committed_row_ids.size() - offset);
		Vector fetch_ids(LogicalType::ROW_TYPE, data_ptr_cast(committed_row_ids.data() + offset), count);
		fetched.Reset();
		ColumnFetchState fetch_state(context.GetContext());
		parent_table.FetchCommitted(fetched, column_ids, fetch_ids, count, fetch_state);
		verify(fetched);
	}
	ScanLocalRowsInOrder(deleted_rows.local_rows, verify);
}

void StatementForeignKeyCheck::VerifyNewRows(ClientContext &context, DataTable &table, idx_t first_local_row) {
	auto &transaction = DuckTransaction::Get(context, table.db);
	auto storage = transaction.GetLocalStorage().GetStorage(table);
	if (!storage || storage->is_dropped) {
		return;
	}
	auto entry = storage->table_entry.load();
	if (!entry) {
		return;
	}
	auto foreign_keys = GetForeignKeys(*entry, false);
	if (foreign_keys.empty()) {
		return;
	}
	struct Partner {
		reference<const ForeignKeyInfo> foreign_key;
		reference<DuckTableEntry> parent;
		vector<LogicalType> parent_types;
		vector<PhysicalIndex> key_positions;
	};
	auto key_columns = GetKeyColumns(foreign_keys, false);
	vector<Partner> partners;
	for (auto &foreign_key : foreign_keys) {
		auto parent = ForeignKeyCheck::GetPartner(transaction, *entry, foreign_key.get());
		if (parent) {
			partners.push_back(Partner {foreign_key, *parent, GetPhysicalTypes(*parent),
			                            GetKeyPositions(foreign_key.get().fk_keys, key_columns)});
		}
	}
	if (partners.empty()) {
		return;
	}

	auto flush_key = storage->LockShared();
	auto &collection = storage->GetCollection();
	auto end_row = collection.GetNextRowId();
	if (first_local_row >= end_row) {
		return;
	}
	vector<StorageIndex> column_ids;
	vector<LogicalType> scan_types;
	auto types = table.GetTypes();
	for (auto &column : key_columns) {
		column_ids.emplace_back(column.index);
		scan_types.push_back(types[column.index]);
	}
	column_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	scan_types.push_back(LogicalType::ROW_TYPE);

	// the live rows of the statement, in row order
	auto first_row_id = NumericCast<row_t>(MAX_ROW_ID) + NumericCast<row_t>(first_local_row);
	TableScanState scan_state;
	scan_state.Initialize(column_ids);
	collection.InitializeScanWithOffset(context.GetContext(), scan_state.local_state, column_ids,
	                                    NumericCast<idx_t>(first_row_id), NumericCast<idx_t>(MAX_ROW_ID) + end_row);
	DataChunk rows;
	rows.Initialize(Allocator::Get(context), scan_types);
	SelectionVector sel(STANDARD_VECTOR_SIZE);
	while (true) {
		rows.Reset();
		scan_state.local_state.Scan(transaction, rows);
		if (rows.size() == 0) {
			break;
		}
		// the scan starts at the vector of the first row
		idx_t count = 0;
		auto row_ids = rows.data.back().Values<row_t>();
		for (idx_t i = 0; i < rows.size(); i++) {
			if (row_ids[i].GetValue() >= first_row_id) {
				sel.set_index(count++, i);
			}
		}
		if (count == 0) {
			continue;
		}
		if (count != rows.size()) {
			rows.Slice(sel, count);
		}
		for (auto &partner : partners) {
			DataChunk keys;
			ForeignKeyCheck::MapKeyColumns(rows, partner.key_positions, partner.foreign_key.get().pk_keys,
			                               partner.parent_types, keys);
			ForeignKeyCheck::VerifyChildKeys(transaction, partner.parent, partner.foreign_key, keys);
		}
	}
}

} // namespace duckdb
