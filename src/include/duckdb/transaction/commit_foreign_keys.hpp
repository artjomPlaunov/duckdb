//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/transaction/commit_foreign_keys.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class ClientContext;
class DuckTransaction;

//! The foreign key check of a commit, against everything committed before it: the statements of the transaction
//! checked against its snapshot, so a concurrent commit can have removed a parent or added a child since
class CommitForeignKeyCheck {
public:
	//! Throws a constraint exception if a live row of the transaction references a parent key that no live row holds,
	//! or a live row references a parent key that the transaction removed. Needs the commit lock.
	static void Verify(ClientContext &context, DuckTransaction &transaction);
};

} // namespace duckdb
