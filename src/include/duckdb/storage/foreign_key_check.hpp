//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/foreign_key_check.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types/data_chunk.hpp"

namespace duckdb {

class DataTable;
class DuckTableEntry;
class DuckTransaction;
class IndexEntry;
class TableIndexList;
struct ForeignKeyInfo;
enum class ForeignKeyType : uint8_t;

//! Checks of foreign keys against the live rows: the rows the transaction sees when everything committed so far is
//! visible to it, minus the rows it deleted
class ForeignKeyCheck {
public:
	//! The other table of the foreign key in the transaction's view (nullptr if it does not exist)
	static optional_ptr<DuckTableEntry> GetPartner(DuckTransaction &transaction, DuckTableEntry &entry,
	                                               const ForeignKeyInfo &foreign_key);
	//! The index that serves the foreign key on the given side; throws if there is none
	static shared_ptr<IndexEntry> GetForeignKeyIndex(TableIndexList &indexes, const vector<PhysicalIndex> &keys,
	                                                 ForeignKeyType type);
	//! References the key columns of a chunk of one table of a foreign key in the layout of the other table
	static void MapKeyColumns(DataChunk &source, const vector<PhysicalIndex> &source_keys,
	                          const vector<PhysicalIndex> &target_keys, const vector<LogicalType> &target_types,
	                          DataChunk &result);
	//! Whether a committed row is visible to the transaction when everything committed so far is visible to it
	static bool IsLive(DuckTransaction &transaction, DataTable &table, row_t row_id);
	//! Selects the removed parent keys (in the layout of the parent table) that no live local parent row holds again
	static idx_t SelectKeysNotHeldLocally(DuckTransaction &transaction, DuckTableEntry &parent,
	                                      const ForeignKeyInfo &foreign_key, DataChunk &keys, SelectionVector &sel);
	//! Throws if a non-NULL child key (in the layout of the parent table) has no live parent row
	static void VerifyChildKeys(DuckTransaction &transaction, DuckTableEntry &parent, const ForeignKeyInfo &foreign_key,
	                            DataChunk &keys);
	//! Throws if a live child row references one of the removed parent keys (in the layout of the child table)
	static void VerifyRemovedParentKeys(DuckTransaction &transaction, DuckTableEntry &child,
	                                    const ForeignKeyInfo &foreign_key, DataChunk &keys);
};

} // namespace duckdb
