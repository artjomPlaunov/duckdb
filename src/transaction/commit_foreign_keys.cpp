#include "duckdb/transaction/commit_foreign_keys.hpp"

#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/logging/log_type.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/foreign_key_check.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"

namespace duckdb {

void CommitForeignKeyCheck::Verify(ClientContext &context, DuckTransaction &transaction) {
	auto log_check = [&](DuckTableEntry &entry, const char *side) {
		DUCKDB_LOG(context, TransactionLogType, entry.ParentCatalog().GetAttached(), side,
		           transaction.GetTransactionId());
	};
	for (auto &storage : transaction.GetLocalStorage().GetStorages()) {
		auto entry = storage->table_entry.load();
		if (storage->is_dropped || !entry) {
			continue;
		}
		// the statements checked the keys against everything committed before the transaction started
		auto has_live_rows = storage->GetCollection().GetTotalRows() > storage->deleted_rows;
		// WAL replay appends duplicates: the rows were checked when they were committed
		if (has_live_rows && storage->index_append_mode != IndexAppendMode::INSERT_DUPLICATES) {
			ForeignKeyCheck::VerifyNewRows(
			    context, transaction, *storage, nullptr, [&](DuckTableEntry &parent, const ForeignKeyInfo &) {
				    if (!parent.GetStorage().GetDataTableInfo()->KeysRemovedSince(transaction.start_time)) {
					    return false;
				    }
				    log_check(*entry, "Foreign key commit check of referencing rows");
				    return true;
			    });
		}
		ForeignKeyCheck::VerifyRemovedKeys(
		    context, transaction, *storage, [&](DuckTableEntry &child, const ForeignKeyInfo &) {
			    if (!child.GetStorage().GetDataTableInfo()->AppendedSince(transaction.start_time)) {
				    return false;
			    }
			    log_check(*entry, "Foreign key commit check of removed keys");
			    return true;
		    });
	}
}

} // namespace duckdb
