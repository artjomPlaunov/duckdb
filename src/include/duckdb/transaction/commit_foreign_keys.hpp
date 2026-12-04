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

//! The foreign key check of a commit, against the parents removed and children added by commits since the start
class CommitForeignKeyCheck {
public:
	//! Throws if a new row references a missing key or a live row a removed one; needs the commit lock
	static void Verify(ClientContext &context, DuckTransaction &transaction);
};

} // namespace duckdb
