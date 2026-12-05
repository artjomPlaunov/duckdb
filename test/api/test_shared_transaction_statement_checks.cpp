#include "catch.hpp"
#include "duckdb.hpp"
#include "test_helpers.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

using namespace duckdb;

// child rows (pid 1 in the first chunk, pid 2 after it) that the statement checks for unique and parent keys at its end
static const char *INSERT_CHILDREN =
    "INSERT INTO c SELECT i, CASE WHEN i = 0 THEN 1 %s ELSE 2 END FROM range(1000000) t(i)";

static void CreateTables(Connection &con) {
	REQUIRE_NO_FAIL(con.Query("PRAGMA threads=1"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE p(id INTEGER PRIMARY KEY)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE c(i BIGINT PRIMARY KEY, pid INTEGER REFERENCES p(id))"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO p VALUES (1), (2)"));
}

static void RequireNoOrphans(Connection &con) {
	auto result = con.Query("SELECT count(*) FROM c WHERE pid NOT IN (SELECT id FROM p)");
	REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(0)}));
}

TEST_CASE("A transaction cannot be shared while a statement checks its keys at the end", "[api][transaction]") {
	DuckDB db(nullptr);
	Connection con(db);
	CreateTables(con);
	// share_transaction() runs within the statement, after the statement created its checks
	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	auto result = con.Query(StringUtil::Format(INSERT_CHILDREN, "+ length(share_transaction()) * 0"));
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "cannot share the transaction"));
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));

	// after the statement the transaction can be shared, and a joining connection checks its rows per chunk
	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO c VALUES (0, 1)"));
	auto share_id = con.Query("SELECT share_transaction()")->Collection().GetValue(0, 0).ToString();
	Connection other(db);
	REQUIRE_NO_FAIL(other.Query("JOIN TRANSACTION '" + share_id + "'"));
	REQUIRE_NO_FAIL(other.Query("INSERT INTO c VALUES (1, 2)"));
	REQUIRE_NO_FAIL(other.Query("COMMIT"));
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
	RequireNoOrphans(con);
}

TEST_CASE("A transaction cannot be inherited while a statement checks its keys at the end", "[api][transaction]") {
	DuckDB db(nullptr);
	Connection con(db);
	CreateTables(con);
	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	auto result = con.Submit(StringUtil::Format(INSERT_CHILDREN, ""));
	for (idx_t step = 0; step < 5; step++) {
		REQUIRE(result->ExecuteTask() == QueryResultState::NOT_READY);
	}
	// a connection that inherits the transaction mid-statement could delete the parent of rows not indexed yet
	REQUIRE_THROWS_WITH(Connection::CreateInTransaction(*con.context),
	                    Catch::Matchers::Contains("cannot inherit the transaction"));
	result->Complete();
	REQUIRE_NO_FAIL(*result);
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
	RequireNoOrphans(con);

	// after the statement the transaction can be inherited
	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO p VALUES (3)"));
	{
		auto child = Connection::CreateInTransaction(*con.context);
		REQUIRE_NO_FAIL(child.Query("DELETE FROM p WHERE id = 3"));
	}
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
	auto count = con.Query("SELECT count(*) FROM p");
	REQUIRE(CHECK_COLUMN(count, 0, {Value::BIGINT(2)}));
}
