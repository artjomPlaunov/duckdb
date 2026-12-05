#include "duckdb/storage/statement_constraint_state.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/delete_state.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

namespace duckdb {

StatementConstraintState::StatementConstraintState(DuckTableEntry &table) : table(table) {
}

static bool HasKeysToCheck(DuckTableEntry &table) {
	if (table.GetStorage().HasUniqueIndexes()) {
		return true;
	}
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type == ConstraintType::FOREIGN_KEY) {
			return true;
		}
	}
	return false;
}

unique_ptr<StatementConstraintState> StatementConstraintState::CreateForAppends(ClientContext &context,
                                                                                DuckTableEntry &table) {
	if (!HasKeysToCheck(table)) {
		return nullptr;
	}
	// another connection can use the rows of the transaction before the statement ends: then they are checked per chunk
	auto registration = context.transaction.TryRegisterStatementCheck();
	if (!registration) {
		return nullptr;
	}
	Executor::Get(context).AddStatementCheck(std::move(registration));
	return make_uniq<StatementConstraintState>(table);
}

unique_ptr<StatementConstraintState> StatementConstraintState::CreateForDeletes(ClientContext &context,
                                                                                DuckTableEntry &table) {
	auto result = CreateForAppends(context, table);
	if (result && StatementDeletedRows::IsReferenced(table)) {
		result->deleted_rows = make_uniq<StatementDeletedRows>(context, table);
	}
	return result;
}

void StatementConstraintState::AddNewRows(row_t start, idx_t count, optional_ptr<DataChunk> chunk, idx_t deleted_rows) {
	if (count == 0) {
		return;
	}
	auto end = start + NumericCast<row_t>(count);
	lock_guard<mutex> guard(lock);
	static constexpr idx_t MAX_KEPT_ROWS = 128;
	if (new_rows.empty() && chunk && count <= MAX_KEPT_ROWS) {
		D_ASSERT(chunk->size() == count);
		new_rows_chunk = make_uniq<DataChunk>();
		new_rows_chunk->Initialize(Allocator::DefaultAllocator(), chunk->GetTypes(), count);
		chunk->Copy(*new_rows_chunk);
		new_rows_chunk_deleted_rows = deleted_rows;
	} else {
		new_rows_chunk.reset();
	}
	if (!new_rows.empty() && new_rows.back().second == start) {
		new_rows.back().second = end;
		return;
	}
	new_rows.emplace_back(start, end);
}

LocalRowRanges StatementConstraintState::TakeNewRows() {
	lock_guard<mutex> guard(lock);
	LocalRowRanges result;
	std::swap(result, new_rows);
	// the appends of one operator are in row order, the ones of the MERGE INTO actions are combined
	std::sort(result.begin(), result.end());
	return result;
}

unique_ptr<DataChunk> StatementConstraintState::TakeNewRowsChunk(idx_t deleted_rows) {
	lock_guard<mutex> guard(lock);
	auto result = std::move(new_rows_chunk);
	if (result && deleted_rows != new_rows_chunk_deleted_rows) {
		return nullptr;
	}
	return result;
}

void StatementConstraintState::Combine(StatementConstraintState &other) {
	D_ASSERT(&table == &other.table);
	{
		lock_guard<mutex> guard(lock);
		lock_guard<mutex> other_guard(other.lock);
		new_rows_chunk.reset();
		new_rows.insert(new_rows.end(), other.new_rows.begin(), other.new_rows.end());
		other.new_rows.clear();
	}
	if (other.missing_parent_keys) {
		missing_parent_keys = true;
	}
	if (!other.deleted_rows) {
		return;
	}
	if (deleted_rows) {
		deleted_rows->Combine(*other.deleted_rows);
	} else {
		deleted_rows = std::move(other.deleted_rows);
	}
}

void StatementConstraintState::Combine(TableDeleteState &delete_state) {
	if (!delete_state.deleted_rows) {
		return;
	}
	D_ASSERT(delete_state.statement_state.get() == this && deleted_rows);
	deleted_rows->Combine(*delete_state.deleted_rows);
	delete_state.deleted_rows.reset();
}

} // namespace duckdb
