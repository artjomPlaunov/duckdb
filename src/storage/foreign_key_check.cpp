#include "duckdb/storage/foreign_key_check.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/parser/constraint.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/storage/table/table_index_list.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"

namespace duckdb {

optional_ptr<DuckTableEntry> ForeignKeyCheck::GetPartner(DuckTransaction &transaction, DuckTableEntry &entry,
                                                         const ForeignKeyInfo &foreign_key) {
	// a foreign key always references a table in the same schema; the snapshot's view is enough: a concurrent CREATE
	// of a child alters the parent, and changing a table that another transaction altered is a commit conflict
	CatalogTransaction catalog_transaction(entry.ParentCatalog().GetDatabase(), transaction.GetTransactionId(),
	                                       transaction.GetSnapshotView().visibility_bound);
	catalog_transaction.transaction = &transaction;
	auto partner = entry.ParentSchema().GetEntry(catalog_transaction, CatalogType::TABLE_ENTRY, foreign_key.table);
	if (!partner || partner->type != CatalogType::TABLE_ENTRY) {
		return nullptr;
	}
	return partner->Cast<DuckTableEntry>();
}

void ForeignKeyCheck::MapKeyColumns(DataChunk &source, const vector<PhysicalIndex> &source_keys,
                                    const vector<PhysicalIndex> &target_keys, const vector<LogicalType> &target_types,
                                    DataChunk &result) {
	D_ASSERT(source_keys.size() == target_keys.size());
	result.InitializeEmpty(target_types);
	for (idx_t c = 0; c < target_types.size(); c++) {
		result.data[c].Reference(Value(target_types[c]), count_t(source.size()));
	}
	for (idx_t i = 0; i < source_keys.size(); i++) {
		result.data[target_keys[i].index].Reference(source.data[source_keys[i].index]);
	}
	result.CheckCardinality(source.size());
}

bool ForeignKeyCheck::IsLive(DuckTransaction &transaction, DataTable &table, row_t row_id) {
	return table.CanFetch(TransactionData(transaction.GetTransactionId(), VisibilityBound::AllCommitted()), row_id);
}

shared_ptr<IndexEntry> ForeignKeyCheck::GetForeignKeyIndex(TableIndexList &indexes, const vector<PhysicalIndex> &keys,
                                                           ForeignKeyType type) {
	auto index = indexes.FindForeignKeyIndex(keys, type);
	if (!index) {
		throw InternalException("ForeignKeyCheck failed to find the index of a foreign key");
	}
	return index;
}

static shared_ptr<LocalTableStorage> GetLocalStorage(DuckTransaction &transaction, DataTable &table) {
	auto storage = transaction.GetLocalStorage().GetStorage(table);
	if (!storage || storage->is_dropped) {
		return nullptr;
	}
	return storage;
}

idx_t ForeignKeyCheck::SelectKeysNotHeldLocally(DuckTransaction &transaction, DuckTableEntry &parent,
                                                const ForeignKeyInfo &foreign_key, DataChunk &keys,
                                                SelectionVector &sel) {
	idx_t count = 0;
	auto storage = GetLocalStorage(transaction, parent.GetStorage());
	if (!storage) {
		for (idx_t i = 0; i < keys.size(); i++) {
			sel.set_index(count++, i);
		}
		return count;
	}
	vector<bool> held(keys.size(), false);
	auto local_index =
	    GetForeignKeyIndex(storage->GetAppendIndexes(), foreign_key.pk_keys, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE);
	local_index->LookupRowIds(keys, [&](idx_t i, row_t) {
		held[i] = true;
		return false;
	});
	for (idx_t i = 0; i < keys.size(); i++) {
		if (!held[i]) {
			sel.set_index(count++, i);
		}
	}
	return count;
}

void ForeignKeyCheck::VerifyChildKeys(DuckTransaction &transaction, DuckTableEntry &parent,
                                      const ForeignKeyInfo &foreign_key, DataChunk &keys) {
	auto count = keys.size();
	if (count == 0) {
		return;
	}
	auto &parent_table = parent.GetStorage();
	auto parent_index = GetForeignKeyIndex(parent_table.GetDataTableInfo()->GetIndexes(), foreign_key.pk_keys,
	                                       ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE);
	// NULL keys reference nothing
	vector<bool> has_key(count, true);
	for (auto &key : foreign_key.pk_keys) {
		auto validity = keys.data[key.index].Validity();
		for (idx_t i = 0; i < count; i++) {
			has_key[i] = has_key[i] && validity.IsValid(i);
		}
	}
	vector<bool> found(count, false);
	parent_index->LookupRowIds(keys, [&](idx_t i, row_t row_id) {
		if (!found[i]) {
			found[i] = IsLive(transaction, parent_table, row_id);
		}
		return !found[i];
	});
	bool missing = false;
	for (idx_t i = 0; i < count; i++) {
		missing = missing || (has_key[i] && !found[i]);
	}
	if (!missing) {
		return;
	}
	// the transaction's own parent rows
	auto storage = GetLocalStorage(transaction, parent_table);
	if (storage) {
		auto local_index = GetForeignKeyIndex(storage->GetAppendIndexes(), foreign_key.pk_keys,
		                                      ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE);
		local_index->LookupRowIds(keys, [&](idx_t i, row_t) {
			found[i] = true;
			return false;
		});
	}
	for (idx_t i = 0; i < count; i++) {
		if (has_key[i] && !found[i]) {
			throw ConstraintException(
			    parent_index->GetConstraintViolationMessage(VerifyExistenceType::APPEND_FK, i, keys));
		}
	}
}

void ForeignKeyCheck::VerifyRemovedParentKeys(DuckTransaction &transaction, DuckTableEntry &child,
                                              const ForeignKeyInfo &foreign_key, DataChunk &keys) {
	auto count = keys.size();
	if (count == 0) {
		return;
	}
	auto &child_table = child.GetStorage();
	auto child_index = GetForeignKeyIndex(child_table.GetDataTableInfo()->GetIndexes(), foreign_key.fk_keys,
	                                      ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE);
	optional_idx conflict;
	auto add_conflict = [&](idx_t i) {
		if (!conflict.IsValid() || i < conflict.GetIndex()) {
			conflict = i;
		}
	};
	// committed child rows that are live: rows that this transaction or a committed one deleted are not
	child_index->LookupRowIds(keys, [&](idx_t i, row_t row_id) {
		if (conflict.IsValid() && conflict.GetIndex() <= i) {
			return false;
		}
		if (IsLive(transaction, child_table, row_id)) {
			add_conflict(i);
			return false;
		}
		return true;
	});
	// the transaction's own live child rows
	auto storage = GetLocalStorage(transaction, child_table);
	if (storage) {
		auto local_index = GetForeignKeyIndex(storage->GetAppendIndexes(), foreign_key.fk_keys,
		                                      ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE);
		local_index->LookupRowIds(keys, [&](idx_t i, row_t) {
			add_conflict(i);
			return false;
		});
	}
	if (conflict.IsValid()) {
		throw ConstraintException(
		    child_index->GetConstraintViolationMessage(VerifyExistenceType::DELETE_FK, conflict.GetIndex(), keys));
	}
}

} // namespace duckdb
