#include "duckdb/storage/foreign_key_check.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/catalog/similar_catalog_entry.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/exception/catalog_exception.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/logging/log_type.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/constraints/foreign_key_constraint.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/table_index_list.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {

namespace {

using ForeignKeys = vector<reference<const ForeignKeyInfo>>;

//! The foreign keys where the table is referenced (FK_TYPE_PRIMARY_KEY_TABLE) or references (FK_TYPE_FOREIGN_KEY_TABLE)
ForeignKeys GetForeignKeys(DuckTableEntry &table, ForeignKeyType side) {
	D_ASSERT(side != ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE);
	ForeignKeys result;
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type != ConstraintType::FOREIGN_KEY) {
			continue;
		}
		auto &info = constraint->Cast<ForeignKeyConstraint>().info;
		if (side == ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE ? info.IsDeleteConstraint() : info.IsAppendConstraint()) {
			result.push_back(info);
		}
	}
	return result;
}

const vector<PhysicalIndex> &GetKeys(const ForeignKeyInfo &foreign_key, ForeignKeyType side) {
	return side == ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE ? foreign_key.pk_keys : foreign_key.fk_keys;
}

//! The sorted distinct columns of the keys on one side
vector<PhysicalIndex> GetKeyColumns(const ForeignKeys &foreign_keys, ForeignKeyType side) {
	set<idx_t> columns;
	for (auto &foreign_key : foreign_keys) {
		for (auto &key : GetKeys(foreign_key.get(), side)) {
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

vector<StorageIndex> GetColumnIds(const vector<PhysicalIndex> &columns) {
	vector<StorageIndex> result;
	for (auto &column : columns) {
		result.emplace_back(column.index);
	}
	return result;
}

//! The catalog as the transaction sees it: its snapshot and its own changes
CatalogTransaction GetPartnerTransaction(DuckTransaction &transaction, DuckTableEntry &entry) {
	auto view = transaction.GetSnapshotView();
	CatalogTransaction catalog_transaction(entry.ParentCatalog().GetDatabase(), view.transaction_id,
	                                       view.visibility_bound);
	catalog_transaction.transaction = &transaction;
	return catalog_transaction;
}

//! The version of a table that holds its committed rows: the newest committed version of the same table (an ALTER
//! committed after the snapshot moves the rows), nullptr if the table was dropped since
optional_ptr<DuckTableEntry> GetCommittedVersion(DuckTransaction &transaction, DuckTableEntry &table) {
	CatalogTransaction catalog_transaction(table.ParentCatalog().GetDatabase(), transaction.GetTransactionId(),
	                                       VisibilityBound::AllCommitted());
	catalog_transaction.transaction = &transaction;
	// the versions of one table share their DataTableInfo, across ALTERs and renames
	auto &lineage = *table.GetStorage().GetDataTableInfo();
	auto is_same_table = [&](CatalogEntry &entry) {
		return entry.type == CatalogType::TABLE_ENTRY &&
		       entry.Cast<DuckTableEntry>().GetStorage().GetDataTableInfo().get() == &lineage;
	};
	auto newest = table.ParentSchema().GetEntry(catalog_transaction, CatalogType::TABLE_ENTRY, table.name);
	if (newest && is_same_table(*newest)) {
		return newest->Cast<DuckTableEntry>();
	}
	// renamed since (a table of the same name that was created since is another table)
	optional_ptr<DuckTableEntry> renamed;
	table.ParentSchema().Scan(catalog_transaction, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
		if (!renamed && is_same_table(entry)) {
			renamed = entry.Cast<DuckTableEntry>();
		}
	});
	return renamed;
}

//! The other table of the foreign key, as the transaction sees it (nullptr if none)
optional_ptr<DuckTableEntry> TryGetPartner(DuckTransaction &transaction, DuckTableEntry &entry,
                                           const ForeignKeyInfo &foreign_key) {
	auto partner = entry.ParentSchema().GetEntry(GetPartnerTransaction(transaction, entry), CatalogType::TABLE_ENTRY,
	                                             foreign_key.table);
	if (!partner || partner->type != CatalogType::TABLE_ENTRY) {
		return nullptr;
	}
	return partner->Cast<DuckTableEntry>();
}

//! The error of a partner that is not found (e.g. renamed), as the catalog lookup reports it
[[noreturn]] void ThrowMissingPartner(DuckTransaction &transaction, DuckTableEntry &entry,
                                      const ForeignKeyInfo &foreign_key) {
	EntryLookupInfo lookup_info(CatalogType::TABLE_ENTRY, QualifiedName(foreign_key.table));
	auto similar = entry.ParentSchema().GetSimilarEntry(GetPartnerTransaction(transaction, entry), lookup_info);
	throw CatalogException::MissingEntry(lookup_info, similar.Found() ? similar.name.GetIdentifierName() : "");
}

DuckTableEntry &GetPartner(DuckTransaction &transaction, DuckTableEntry &entry, const ForeignKeyInfo &foreign_key) {
	auto partner = TryGetPartner(transaction, entry, foreign_key);
	if (!partner) {
		ThrowMissingPartner(transaction, entry, foreign_key);
	}
#ifdef DEBUG
	// the key columns of a foreign key cannot be dropped, moved, renamed or retyped: the keys fit every version of
	// the same table
	auto &partner_keys =
	    foreign_key.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE ? foreign_key.pk_keys : foreign_key.fk_keys;
	for (auto &key : partner_keys) {
		D_ASSERT(key.index < partner->GetColumns().PhysicalColumnCount());
	}
#endif
	return *partner;
}

//! The index that serves the foreign key on the given side; throws if there is none
shared_ptr<IndexEntry> GetForeignKeyIndex(TableIndexList &indexes, const ForeignKeyInfo &foreign_key,
                                          ForeignKeyType side) {
	auto index = indexes.FindForeignKeyIndex(GetKeys(foreign_key, side), side);
	if (!index) {
		throw InternalException("ForeignKeyCheck failed to find the index of a foreign key");
	}
	return index;
}

//! References the key columns of a chunk of one table of a foreign key in the layout of the other table
void MapKeyColumns(DataChunk &source, const vector<PhysicalIndex> &source_keys,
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

//! Slices the keys down to the selected rows
void SliceKeys(DataChunk &keys, const SelectionVector &sel, idx_t count, DataChunk &result) {
	result.InitializeEmpty(keys.GetTypes());
	result.Slice(keys, sel, count);
}

//! Whether a committed row is visible to the transaction when everything committed so far is visible to it
bool IsLive(DuckTransaction &transaction, DataTable &table, row_t row_id) {
	// past the rows of the table: a concurrent append that is not finalized (its row groups grow while they are read)
	if (row_id < 0 || NumericCast<idx_t>(row_id) >= table.GetNextRowId()) {
		return false;
	}
	return table.CanFetch(TransactionData(transaction.GetTransactionId(), VisibilityBound::AllCommitted()), row_id);
}

shared_ptr<LocalTableStorage> GetLocalStorage(DuckTransaction &transaction, DataTable &table) {
	auto storage = transaction.GetLocalStorage().GetStorage(table);
	if (!storage || storage->is_dropped) {
		return nullptr;
	}
	return storage;
}

//! Marks the keys that a live committed row of the table holds; returns whether a row id of a key was not live
bool MarkCommittedKeys(DuckTransaction &transaction, DataTable &data_table, const ForeignKeyInfo &foreign_key,
                       ForeignKeyType side, DataChunk &keys, vector<bool> &found) {
	auto index = GetForeignKeyIndex(data_table.GetDataTableInfo()->GetIndexes(), foreign_key, side);
	// a version read takes row group locks: it must not run under the index locks (a commit takes them the other way)
	static constexpr idx_t MAX_ROW_IDS = 8192;
	const auto count = keys.size();
	idx_t per_key = index->IsUnique() ? MAX_ROW_IDS : 16;
	// the row ids of a key that were not live, which a later batch skips
	unordered_map<idx_t, unordered_set<row_t>> dead_row_ids;
	vector<bool> cut(count);
	vector<idx_t> taken(count);
	vector<pair<idx_t, row_t>> candidates;
	bool any_dead = false;
	while (true) {
		candidates.clear();
		std::fill(cut.begin(), cut.end(), false);
		std::fill(taken.begin(), taken.end(), 0);
		index->LookupRowIds(keys, [&](idx_t i, row_t row_id) {
			if (found[i]) {
				return false;
			}
			auto dead = dead_row_ids.find(i);
			if (dead != dead_row_ids.end() && dead->second.count(row_id)) {
				return true;
			}
			if (taken[i] == per_key || candidates.size() == MAX_ROW_IDS) {
				cut[i] = true;
				return false;
			}
			taken[i]++;
			candidates.emplace_back(i, row_id);
			return true;
		});
		for (auto &candidate : candidates) {
			if (found[candidate.first]) {
				continue;
			}
			found[candidate.first] = IsLive(transaction, data_table, candidate.second);
			if (!found[candidate.first]) {
				any_dead = true;
				dead_row_ids[candidate.first].insert(candidate.second);
			}
		}
		bool resume = false;
		for (idx_t i = 0; i < count; i++) {
			resume = resume || (cut[i] && !found[i]);
		}
		if (!resume) {
			return any_dead;
		}
		per_key = MinValue<idx_t>(per_key * 2, MAX_ROW_IDS);
	}
}

//! Marks the keys that a live row of the table (the transaction's version) holds: a committed one of its committed
//! version (GetCommittedVersion, cached in `committed`) that is live, or one of the transaction's own
void MarkLiveKeys(DuckTransaction &transaction, DuckTableEntry &table, optional_ptr<DuckTableEntry> &committed,
                  const ForeignKeyInfo &foreign_key, ForeignKeyType side, DataChunk &keys, vector<bool> &found) {
	if (committed && MarkCommittedKeys(transaction, committed->GetStorage(), foreign_key, side, keys, found)) {
		// the index is shared with the versions of the table: its row ids can be of a version committed since
		auto newest = GetCommittedVersion(transaction, table);
		if (newest && newest.get() != committed.get()) {
			committed = newest;
			MarkCommittedKeys(transaction, committed->GetStorage(), foreign_key, side, keys, found);
		}
	}
	// the own rows are in the local storage of the transaction's version
	auto storage = GetLocalStorage(transaction, table.GetStorage());
	if (!storage || std::all_of(found.begin(), found.end(), [](bool value) { return value; })) {
		return;
	}
	auto local_index = GetForeignKeyIndex(storage->GetAppendIndexes(), foreign_key, side);
	local_index->LookupRowIds(keys, [&](idx_t i, row_t) {
		found[i] = true;
		return false;
	});
}

idx_t SelectKeys(const vector<bool> &found, bool value, SelectionVector &sel) {
	idx_t count = 0;
	for (idx_t i = 0; i < found.size(); i++) {
		if (found[i] == value) {
			sel.set_index(count++, i);
		}
	}
	return count;
}

} // namespace

ParentKeyCheck::ParentKeyCheck(DuckTransaction &transaction, DuckTableEntry &child, const ForeignKeyInfo &foreign_key,
                               vector<PhysicalIndex> key_positions_p)
    : transaction(transaction), foreign_key(foreign_key), parent(GetPartner(transaction, child, foreign_key)),
      committed_parent(GetCommittedVersion(transaction, parent)), parent_types(parent.GetStorage().GetTypes()),
      key_positions(std::move(key_positions_p)) {
}

optional_idx ParentKeyCheck::FindMissingKey(DataChunk &keys) {
	auto count = keys.size();
	if (count == 0) {
		return optional_idx();
	}
	// NULL keys reference nothing
	vector<bool> found(count, false);
	for (auto &key : foreign_key.pk_keys) {
		auto validity = keys.data[key.index].Validity();
		for (idx_t i = 0; i < count; i++) {
			found[i] = found[i] || !validity.IsValid(i);
		}
	}
	MarkLiveKeys(transaction, parent, committed_parent, foreign_key, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE, keys,
	             found);
	for (idx_t i = 0; i < count; i++) {
		if (!found[i]) {
			return i;
		}
	}
	return optional_idx();
}

bool ParentKeyCheck::HasMissingKeys(DataChunk &rows) {
	DataChunk keys;
	MapKeyColumns(rows, key_positions, foreign_key.pk_keys, parent_types, keys);
	return FindMissingKey(keys).IsValid();
}

void ParentKeyCheck::VerifyRows(DataChunk &rows) {
	DataChunk keys;
	MapKeyColumns(rows, key_positions, foreign_key.pk_keys, parent_types, keys);
	auto missing = FindMissingKey(keys);
	if (missing.IsValid()) {
		auto parent_index = GetForeignKeyIndex(parent.GetStorage().GetDataTableInfo()->GetIndexes(), foreign_key,
		                                       ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE);
		throw ConstraintException(
		    parent_index->GetConstraintViolationMessage(VerifyExistenceType::APPEND_FK, missing.GetIndex(), keys));
	}
}

//! Checks the removed keys of a parent table against its child tables, keeping the first violation by row id
class RemovedKeyCheck {
public:
	RemovedKeyCheck(ClientContext &context, DuckTransaction &transaction, DuckTableEntry &parent,
	                vector<PhysicalIndex> key_columns_p)
	    : context(context), transaction(transaction), parent(parent),
	      committed_parent(GetCommittedVersion(transaction, parent)), parent_types(parent.GetStorage().GetTypes()),
	      key_columns(std::move(key_columns_p)) {
		for (idx_t i = 0; i < key_columns.size(); i++) {
			key_positions.emplace_back(i);
		}
	}

	void AddPartner(DuckTableEntry &child, const ForeignKeyInfo &foreign_key) {
		partners.push_back(
		    Partner {foreign_key, child, GetCommittedVersion(transaction, child), child.GetStorage().GetTypes()});
	}
	bool HasPartners() const {
		return !partners.empty();
	}

	//! Verifies removed rows: the key columns followed by the row id
	void VerifyRows(DataChunk &rows) {
		DataChunk keys;
		MapKeyColumns(rows, key_positions, key_columns, parent_types, keys);
		for (auto &partner : partners) {
			VerifyKeys(partner, keys, rows.data.back());
		}
	}

	//! Selects the removed rows (the key columns followed by the row id) whose key a live child row references
	idx_t SelectReferencedRows(DataChunk &rows, SelectionVector &sel) {
		DataChunk keys;
		MapKeyColumns(rows, key_positions, key_columns, parent_types, keys);
		vector<bool> referenced(rows.size(), false);
		for (auto &partner : partners) {
			auto &foreign_key = partner.foreign_key.get();
			DataChunk child_keys;
			MapKeyColumns(keys, foreign_key.pk_keys, foreign_key.fk_keys, partner.child_types, child_keys);
			MarkLiveKeys(transaction, partner.child, partner.committed_child, foreign_key,
			             ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE, child_keys, referenced);
		}
		return SelectKeys(referenced, true, sel);
	}

	//! Verifies the removed committed rows that the transaction deletes (the other ones are skipped)
	void VerifyCommittedRows(Vector &row_ids, idx_t count) {
		auto column_ids = GetColumnIds(key_columns);
		column_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
		vector<LogicalType> fetch_types;
		for (auto &column : key_columns) {
			fetch_types.push_back(parent_types[column.index]);
		}
		fetch_types.push_back(LogicalType::ROW_TYPE);
		DataChunk fetched;
		fetched.Initialize(Allocator::Get(context), fetch_types);
		ColumnFetchState fetch_state(context.GetContext());
		auto &parent_table = parent.GetStorage();
		parent_table.FetchCommitted(fetched, column_ids, row_ids, count, fetch_state);
		SelectionVector sel(STANDARD_VECTOR_SIZE);
		idx_t deleted_count = 0;
		for (auto entry : fetched.data.back().Values<row_t>()) {
			if (!IsLive(transaction, parent_table, entry.GetValue())) {
				sel.set_index(deleted_count++, entry.GetIndex());
			}
		}
		if (deleted_count == 0) {
			return;
		}
		fetched.Slice(sel, deleted_count);
		VerifyRows(fetched);
	}

	void ThrowIfViolated() {
		if (violation_row.IsValid()) {
			throw ConstraintException(violation_message);
		}
	}

private:
	struct Partner {
		reference<const ForeignKeyInfo> foreign_key;
		reference<DuckTableEntry> child;
		optional_ptr<DuckTableEntry> committed_child;
		vector<LogicalType> child_types;
	};

	//! Records the removed keys (parent layout) a live child references and no live parent holds; children first
	void VerifyKeys(Partner &partner, DataChunk &keys, Vector &row_ids) {
		auto &foreign_key = partner.foreign_key.get();
		auto count = keys.size();
		DataChunk child_keys;
		MapKeyColumns(keys, foreign_key.pk_keys, foreign_key.fk_keys, partner.child_types, child_keys);
		vector<bool> referenced(count, false);
		MarkLiveKeys(transaction, partner.child, partner.committed_child, foreign_key,
		             ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE, child_keys, referenced);
		SelectionVector referenced_sel(STANDARD_VECTOR_SIZE);
		auto referenced_count = SelectKeys(referenced, true, referenced_sel);
		if (referenced_count == 0) {
			return;
		}
		DataChunk referenced_keys;
		SliceKeys(keys, referenced_sel, referenced_count, referenced_keys);
		vector<bool> held(referenced_count, false);
		MarkLiveKeys(transaction, parent, committed_parent, foreign_key, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE,
		             referenced_keys, held);
		auto row_id_values = row_ids.Values<row_t>();
		optional_idx first;
		for (idx_t i = 0; i < referenced_count; i++) {
			if (held[i]) {
				continue;
			}
			auto idx = referenced_sel.get_index(i);
			auto row_id = NumericCast<idx_t>(row_id_values[idx].GetValue());
			if (!violation_row.IsValid() || row_id < violation_row.GetIndex()) {
				violation_row = row_id;
				first = idx;
			}
		}
		if (first.IsValid()) {
			auto child_index = GetForeignKeyIndex(partner.child.get().GetStorage().GetDataTableInfo()->GetIndexes(),
			                                      foreign_key, ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE);
			violation_message = child_index->GetConstraintViolationMessage(VerifyExistenceType::DELETE_FK,
			                                                               first.GetIndex(), child_keys);
		}
	}

private:
	ClientContext &context;
	DuckTransaction &transaction;
	DuckTableEntry &parent;
	optional_ptr<DuckTableEntry> committed_parent;
	vector<LogicalType> parent_types;
	//! The key columns of the removed rows, followed by their row id
	vector<PhysicalIndex> key_columns;
	vector<PhysicalIndex> key_positions;
	vector<Partner> partners;
	//! The first violation by row id
	optional_idx violation_row;
	string violation_message;
};

namespace {

//! The types of the deleted local rows: the key columns followed by the row id
vector<LogicalType> GetLocalRowTypes(DuckTableEntry &table, const vector<PhysicalIndex> &key_columns) {
	auto types = table.GetStorage().GetTypes();
	vector<LogicalType> result;
	for (auto &column : key_columns) {
		result.push_back(types[column.index]);
	}
	result.push_back(LogicalType::ROW_TYPE);
	return result;
}

//! The check of the removed keys of a parent table against all its child tables
RemovedKeyCheck CreateRemovedKeyCheck(ClientContext &context, DuckTransaction &transaction, DuckTableEntry &parent,
                                      const vector<PhysicalIndex> &key_columns) {
	RemovedKeyCheck check(context, transaction, parent, key_columns);
	for (auto &foreign_key : GetForeignKeys(parent, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE)) {
		check.AddPartner(GetPartner(transaction, parent, foreign_key.get()), foreign_key.get());
	}
	return check;
}

bool HasSelfReference(DuckTableEntry &table) {
	for (auto &foreign_key : GetForeignKeys(table, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE)) {
		if (foreign_key.get().type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
			return true;
		}
	}
	return false;
}

} // namespace

StatementDeletedRows::StatementDeletedRows(ClientContext &context, DuckTableEntry &table)
    : table(table), key_columns(GetKeyColumns(GetForeignKeys(table, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE),
                                              ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE)),
      keep_all_rows(HasSelfReference(table)), row_types(GetLocalRowTypes(table, key_columns)) {
}

StatementDeletedRows::~StatementDeletedRows() {
}

void StatementDeletedRows::AppendRows(ClientContext &context, DataChunk &keys) {
	if (!rows) {
		rows = make_uniq<ColumnDataCollection>(context, row_types);
	}
	rows->Append(keys);
}

bool StatementDeletedRows::IsReferenced(DuckTableEntry &table) {
	return !GetForeignKeys(table, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE).empty();
}

void StatementDeletedRows::AddCommittedRows(ClientContext &context, DataTable &data_table, Vector &row_ids,
                                            idx_t count) {
	auto column_ids = GetColumnIds(key_columns);
	column_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	DataChunk keys;
	keys.Initialize(Allocator::Get(context), row_types, count);
	ColumnFetchState fetch_state(context);
	data_table.Fetch(DuckTransaction::Get(context, data_table.db), keys, column_ids, row_ids, count, fetch_state);
	AddRows(context, keys);
}

void StatementDeletedRows::AddLocalRows(ClientContext &context, DataTable &data_table, Vector &row_ids, idx_t count) {
	auto column_ids = GetColumnIds(key_columns);
	column_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	DataChunk keys;
	keys.Initialize(Allocator::Get(context), row_types, count);
	ColumnFetchState fetch_state(context);
	LocalStorage::Get(context, data_table.db).FetchChunk(data_table, row_ids, count, column_ids, keys, fetch_state);
	AddRows(context, keys);
}

void StatementDeletedRows::AddRows(ClientContext &context, DataChunk &keys) {
	if (keep_all_rows) {
		AppendRows(context, keys);
		return;
	}
	// this DML operator modifies only its target table: whether a live child references a key is final
	if (!referenced_check) {
		auto &transaction = DuckTransaction::Get(context, table.ParentCatalog());
		referenced_check = make_uniq<RemovedKeyCheck>(CreateRemovedKeyCheck(context, transaction, table, key_columns));
	}
	SelectionVector sel(STANDARD_VECTOR_SIZE);
	auto count = referenced_check->SelectReferencedRows(keys, sel);
	if (count == 0) {
		return;
	}
	if (count != keys.size()) {
		keys.Slice(sel, count);
	}
	AppendRows(context, keys);
}

void StatementDeletedRows::Combine(StatementDeletedRows &other) {
	if (&other == this) {
		return;
	}
	lock_guard<mutex> guard(lock);
	if (!other.rows) {
		return;
	}
	if (rows) {
		rows->Combine(*other.rows);
	} else {
		rows = std::move(other.rows);
	}
}

void StatementDeletedRows::Reset() {
	lock_guard<mutex> guard(lock);
	rows.reset();
}

void ForeignKeyCheck::VerifyRemovedKeys(ClientContext &context, StatementDeletedRows &deleted_rows) {
	lock_guard<mutex> guard(deleted_rows.lock);
	if (!deleted_rows.rows || deleted_rows.rows->Count() == 0) {
		return;
	}
	auto &parent = deleted_rows.table;
	auto &transaction = DuckTransaction::Get(context, parent.ParentCatalog());
	auto check = CreateRemovedKeyCheck(context, transaction, parent, deleted_rows.key_columns);
	if (!check.HasPartners()) {
		return;
	}
	// the first violation by row id is kept
	for (auto &rows : deleted_rows.rows->Chunks()) {
		context.FastInterruptCheck();
		check.VerifyRows(rows);
	}
	check.ThrowIfViolated();
}

void ForeignKeyCheck::VerifyRemovedKeys(ClientContext &context, DuckTransaction &transaction,
                                        LocalTableStorage &storage, const PartnerFilter &filter) {
	auto parent = storage.table_entry.load();
	if (!parent) {
		return;
	}
	struct DeletedRows {
		shared_ptr<IndexEntry> delete_index;
		unsafe_vector<row_t> row_ids;
		bool loaded = false;
		vector<reference<const ForeignKeyInfo>> foreign_keys;
		vector<reference<DuckTableEntry>> children;
	};
	// the referenced key is unique: its delete index holds every committed row that the transaction deleted
	vector<DeletedRows> groups;
	auto get_group = [&](const shared_ptr<IndexEntry> &delete_index) -> DeletedRows & {
		for (auto &group : groups) {
			if (group.delete_index == delete_index) {
				return group;
			}
		}
		groups.emplace_back();
		groups.back().delete_index = delete_index;
		return groups.back();
	};
	auto load_rows = [](DeletedRows &group) -> unsafe_vector<row_t> & {
		if (!group.loaded) {
			group.delete_index->GetAllRowIds(group.row_ids);
			std::sort(group.row_ids.begin(), group.row_ids.end());
			group.loaded = true;
		}
		return group.row_ids;
	};
	for (auto &foreign_key : GetForeignKeys(*parent, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE)) {
		auto parent_index = GetForeignKeyIndex(parent->GetStorage().GetDataTableInfo()->GetIndexes(), foreign_key,
		                                       ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE);
		auto delete_index = storage.GetDeleteIndexes().FindEntry(*parent_index);
		if (!delete_index) {
			continue;
		}
		auto &group = get_group(delete_index);
		auto child = TryGetPartner(transaction, *parent, foreign_key.get());
		if (!child) {
			// a removed key could be referenced by the partner that is not found
			if (!load_rows(group).empty()) {
				ThrowMissingPartner(transaction, *parent, foreign_key.get());
			}
			continue;
		}
		if (filter(*child, foreign_key.get())) {
			group.foreign_keys.push_back(foreign_key);
			group.children.push_back(*child);
		}
	}
	for (auto &group : groups) {
		if (group.foreign_keys.empty()) {
			continue;
		}
		auto &row_ids = load_rows(group);
		if (row_ids.empty()) {
			continue;
		}
		RemovedKeyCheck check(context, transaction, *parent,
		                      GetKeyColumns(group.foreign_keys, ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE));
		for (idx_t i = 0; i < group.foreign_keys.size(); i++) {
			check.AddPartner(group.children[i], group.foreign_keys[i]);
		}
		// the first violation by row id is kept
		for (idx_t offset = 0; offset < row_ids.size(); offset += STANDARD_VECTOR_SIZE) {
			auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, row_ids.size() - offset);
			Vector fetch_ids(LogicalType::ROW_TYPE, data_ptr_cast(row_ids.data() + offset), count);
			check.VerifyCommittedRows(fetch_ids, count);
		}
		check.ThrowIfViolated();
	}
}

vector<shared_ptr<DataTableInfo>> ForeignKeyCheck::GetLocalTables(DuckTransaction &transaction) {
	vector<shared_ptr<DataTableInfo>> result;
	for (auto &storage : transaction.GetLocalStorage().GetStorages()) {
		if (!storage->is_dropped) {
			result.push_back(storage->table_ref.get().GetDataTableInfo());
		}
	}
	return result;
}

void ForeignKeyCheck::StampCommit(transaction_t commit_id, bool failed,
                                  const vector<shared_ptr<DataTableInfo>> &local_tables,
                                  const vector<shared_ptr<DataTableInfo>> &deleted_tables) {
	for (auto &table : local_tables) {
		table->StampAppend(commit_id);
		if (failed) {
			table->StampKeyRemoval(commit_id);
		}
	}
	for (auto &table : deleted_tables) {
		table->StampKeyRemoval(commit_id);
		if (failed) {
			table->StampAppend(commit_id);
		}
	}
}

void ForeignKeyCheck::VerifyNewRows(ClientContext &context, DuckTransaction &transaction, LocalTableStorage &storage,
                                    optional_ptr<const LocalRowRanges> ranges, const PartnerFilter &filter,
                                    LocalScanInterrupt interrupt) {
	if (storage.is_dropped) {
		return;
	}
	auto entry = storage.table_entry.load();
	if (!entry) {
		return;
	}
	auto foreign_keys = GetForeignKeys(*entry, ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE);
	auto key_columns = GetKeyColumns(foreign_keys, ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE);
	vector<ParentKeyCheck> checks;
	for (auto &foreign_key : foreign_keys) {
		auto &parent = GetPartner(transaction, *entry, foreign_key.get());
		if (!filter || filter(parent, foreign_key.get())) {
			checks.emplace_back(transaction, *entry, foreign_key.get(),
			                    GetKeyPositions(foreign_key.get().fk_keys, key_columns));
		}
	}
	if (checks.empty()) {
		return;
	}
	auto flush_key = storage.LockShared();
	LocalRowRanges all_rows;
	if (!ranges) {
		auto end = MAX_ROW_ID + NumericCast<row_t>(storage.GetCollection().GetNextRowId());
		all_rows.emplace_back(MAX_ROW_ID, end);
		ranges = &all_rows;
	}
	storage.ScanRows(
	    context.GetContext(), transaction, *flush_key, *ranges, GetColumnIds(key_columns),
	    [&](DataChunk &rows) {
		    for (auto &check : checks) {
			    check.VerifyRows(rows);
		    }
	    },
	    interrupt);
}

void ForeignKeyCheck::VerifyCommit(ClientContext &context, DuckTransaction &transaction) {
	auto log_check = [&](DuckTableEntry &entry, const char *side) {
		DUCKDB_LOG(context, TransactionLogType, entry.ParentCatalog().GetAttached(), side,
		           transaction.GetTransactionId());
	};
	for (auto &storage : transaction.GetLocalStorage().GetStorages()) {
		auto entry = storage->table_entry.load();
		if (storage->is_dropped || !entry) {
			continue;
		}
		if (!storage->table_ref.get().IsMainTable()) {
			// another transaction dropped or altered the table: the commit fails on that conflict
			continue;
		}
		// the statements checked the keys against everything committed before the transaction started
		auto has_live_rows = storage->GetCollection().GetTotalRows() > storage->deleted_rows;
		// WAL replay appends duplicates: the rows were checked when they were committed
		if (has_live_rows && storage->index_append_mode != IndexAppendMode::INSERT_DUPLICATES) {
			VerifyNewRows(
			    context, transaction, *storage, nullptr,
			    [&](DuckTableEntry &parent, const ForeignKeyInfo &) {
				    if (!parent.GetStorage().GetDataTableInfo()->KeysRemovedSince(transaction.start_time)) {
					    return false;
				    }
				    log_check(*entry, "Foreign key commit check of referencing rows");
				    return true;
			    },
			    LocalScanInterrupt::NOT_ALLOWED);
		}
		VerifyRemovedKeys(context, transaction, *storage, [&](DuckTableEntry &child, const ForeignKeyInfo &) {
			if (!child.GetStorage().GetDataTableInfo()->AppendedSince(transaction.start_time)) {
				return false;
			}
			log_check(*entry, "Foreign key commit check of removed keys");
			return true;
		});
	}
}

} // namespace duckdb
