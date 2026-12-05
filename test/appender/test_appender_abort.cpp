#include "catch.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "test_helpers.hpp"

#include <vector>

using namespace duckdb;

TEST_CASE("Abort appender due to primary key conflict", "[appender]") {
	duckdb::unique_ptr<QueryResult> result;
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE integers(i INTEGER PRIMARY KEY)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO integers VALUES (1)"));

	Appender appender(con, "integers");
	appender.BeginRow();
	appender.Append<int32_t>(1);
	appender.EndRow();
	// this should fail!
	REQUIRE_THROWS(appender.Flush());

	result = con.Query("SELECT * FROM integers");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
}

static string FlushError(BaseAppender &appender) {
	try {
		appender.Flush();
	} catch (std::exception &ex) {
		return ErrorData(ex).Message();
	}
	return string();
}

TEST_CASE("Appenders report primary key conflicts", "[appender]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE integers(i INTEGER PRIMARY KEY)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO integers VALUES (5000)"));

	// the public appender appends through a statement, which checks the keys at its end
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	{
		Appender appender(con, "integers");
		for (int32_t i = 0; i < 6000; i++) {
			appender.BeginRow();
			appender.Append<int32_t>(i);
			appender.EndRow();
		}
		auto message = FlushError(appender);
		REQUIRE(StringUtil::Contains(message, "Duplicate key \"i: 5000\" violates primary key constraint"));
	}
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));

	{
		Appender appender(con, "integers");
		for (int32_t i = 0; i < 3000; i++) {
			appender.BeginRow();
			appender.Append<int32_t>(i % 2500);
			appender.EndRow();
		}
		auto message = FlushError(appender);
		REQUIRE(StringUtil::Contains(message, "PRIMARY KEY or UNIQUE constraint violation: duplicate key \"0\""));
	}

	// the internal appender has no statement end: it checks the keys of every chunk it appends
	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("integers"));
		InternalAppender appender(*con.context, table);
		for (int32_t i = 0; i < 6000; i++) {
			appender.BeginRow();
			appender.Append<int32_t>(i);
			appender.EndRow();
		}
		auto message = FlushError(appender);
		REQUIRE(StringUtil::Contains(message, "Duplicate key \"i: 5000\" violates primary key constraint"));
	});
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));

	auto result = con.Query("SELECT count(*), min(i), max(i) FROM integers");
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
	REQUIRE(CHECK_COLUMN(result, 1, {5000}));
	REQUIRE(CHECK_COLUMN(result, 2, {5000}));
}

TEST_CASE("The internal appender checks the parent keys of every chunk", "[appender]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE p(id INTEGER PRIMARY KEY)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE c(pid INTEGER REFERENCES p(id))"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO p SELECT range FROM range(100)"));

	REQUIRE_NO_FAIL(con.Query("BEGIN"));
	con.context->RunFunctionInTransaction([&]() {
		auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, QualifiedName::Parse("c"));
		InternalAppender appender(*con.context, table);
		for (int32_t i = 0; i < 3000; i++) {
			appender.BeginRow();
			appender.Append<int32_t>(i == 2500 ? 99999 : i % 100);
			appender.EndRow();
		}
		auto message = FlushError(appender);
		REQUIRE(StringUtil::Contains(message, "key \"id: 99999\" does not exist in the referenced table"));
	});
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));

	auto result = con.Query("SELECT count(*) FROM c");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
}

TEST_CASE("The appender checks the parent keys of a self-reference when it flushes", "[appender]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES s(id))"));
	{
		// the child row 1000 comes in the first chunk, its parent 2100 in the second one
		Appender appender(con, "s");
		for (int32_t i = 0; i < 3000; i++) {
			appender.BeginRow();
			appender.Append<int32_t>(i);
			if (i == 1000) {
				appender.Append<int32_t>(2100);
			} else {
				appender.Append<Value>(Value());
			}
			appender.EndRow();
		}
		appender.Close();
	}
	auto result = con.Query("SELECT count(*), count(pid) FROM s");
	REQUIRE(CHECK_COLUMN(result, 0, {3000}));
	REQUIRE(CHECK_COLUMN(result, 1, {1}));

	{
		// a child row whose parent is in no chunk
		Appender appender(con, "s");
		for (int32_t i = 3000; i < 6000; i++) {
			appender.BeginRow();
			appender.Append<int32_t>(i);
			appender.Append<int32_t>(i == 4000 ? 99999 : i);
			appender.EndRow();
		}
		REQUIRE_THROWS_WITH(appender.Close(), Catch::Matchers::Contains("99999") &&
		                                         Catch::Matchers::Contains("does not exist in the referenced table"));
	}
	result = con.Query("SELECT count(*) FROM s");
	REQUIRE(CHECK_COLUMN(result, 0, {3000}));
}
