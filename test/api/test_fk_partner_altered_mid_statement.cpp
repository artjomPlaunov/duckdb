#include "catch.hpp"
#include "duckdb.hpp"
#include "test_helpers.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"

using namespace duckdb;

namespace {

//! Runs the statements of another connection when the hook sees its trigger value
struct AlterHook {
	optional_ptr<Connection> other;
	int64_t trigger = 0;
	vector<string> statements;
	bool fired = false;
	vector<string> errors;
};

AlterHook hook_state;

void Hook(DataChunk &args, ExpressionState &state, Vector &result) {
	auto count = args.size();
	auto input = args.data[0].Values<int64_t>();
	auto writer = FlatVector::Writer<int64_t>(result, count);
	for (auto entry : input) {
		auto value = entry.GetValue();
		if (!hook_state.fired && value == hook_state.trigger) {
			hook_state.fired = true;
			for (auto &statement : hook_state.statements) {
				auto statement_result = hook_state.other->Query(statement);
				if (statement_result->HasError()) {
					hook_state.errors.push_back(statement_result->GetError());
				}
			}
		}
		writer.WriteValue(value);
	}
}

void Setup(Connection &con, Connection &other, int64_t trigger, vector<string> statements) {
	hook_state = AlterHook();
	hook_state.other = &other;
	hook_state.trigger = trigger;
	hook_state.statements = std::move(statements);
	ScalarFunction fun("hook", {LogicalType::BIGINT}, LogicalType::BIGINT, Hook);
	fun.SetStability(FunctionStability::VOLATILE);
	CreateScalarFunctionInfo info(fun);
	con.context->RegisterFunction(info);
	REQUIRE_NO_FAIL(con.Query("PRAGMA threads=1"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE p(id BIGINT PRIMARY KEY)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE c(id BIGINT, pid BIGINT REFERENCES p(id))"));
}

void RequireNoOrphans(Connection &con, int64_t children) {
	auto result = con.Query("SELECT count(*), (SELECT count(*) FROM c WHERE pid NOT IN (SELECT id FROM p)) FROM c");
	REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(children)}));
	REQUIRE(CHECK_COLUMN(result, 1, {Value::BIGINT(0)}));
}

//! Child rows after row 4000 reference a parent that another connection adds after an ALTER of the parent
void InsertChildrenOfAlteredParent(Connection &con, Connection &other) {
	Setup(con, other, 2500, {"ALTER TABLE p ADD COLUMN z INTEGER", "INSERT INTO p VALUES (4, 40)"});
	REQUIRE_NO_FAIL(con.Query("INSERT INTO p VALUES (1)"));
}

//! The parents 0 to 4999 are deleted; mid-statement another connection alters the child and adds a child of 4000
void DeleteParentsOfAlteredChild(Connection &con, Connection &other) {
	Setup(con, other, 2500, {"ALTER TABLE c ADD COLUMN z INTEGER", "INSERT INTO c VALUES (1, 4000, NULL)"});
	REQUIRE_NO_FAIL(con.Query("INSERT INTO p SELECT range FROM range(5000)"));
}

const char *INSERT_CHILDREN =
    "INSERT INTO c SELECT i, CASE WHEN hook(i) < 4000 THEN 1 ELSE 4 END FROM range(5000) t(i)";

} // namespace

TEST_CASE("Foreign key checks find the keys of a parent altered mid-statement", "[api][transaction]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection other(db);

	SECTION("a shared transaction checks per chunk") {
		InsertChildrenOfAlteredParent(con, other);
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		REQUIRE_NO_FAIL(con.Query("SELECT share_transaction()"));
		REQUIRE_NO_FAIL(con.Query(INSERT_CHILDREN));
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
	}
	SECTION("an inherited transaction checks per chunk") {
		InsertChildrenOfAlteredParent(con, other);
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		REQUIRE_NO_FAIL(con.Query("SELECT 1"));
		{
			auto inheritor = Connection::CreateInTransaction(*con.context);
			REQUIRE_NO_FAIL(inheritor.Query("SELECT count(*) FROM p"));
		}
		REQUIRE_NO_FAIL(con.Query(INSERT_CHILDREN));
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
	}
	SECTION("statement-end checks") {
		InsertChildrenOfAlteredParent(con, other);
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		REQUIRE_NO_FAIL(con.Query(INSERT_CHILDREN));
		REQUIRE_NO_FAIL(con.Query("COMMIT"));
	}
	REQUIRE(hook_state.fired);
	REQUIRE(hook_state.errors.empty());
	RequireNoOrphans(con, 5000);
}

TEST_CASE("Foreign key checks find the children of a child table altered mid-statement", "[api][transaction]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection other(db);

	SECTION("statement-end checks") {
		DeleteParentsOfAlteredChild(con, other);
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
	}
	SECTION("a shared transaction checks per chunk") {
		DeleteParentsOfAlteredChild(con, other);
		REQUIRE_NO_FAIL(con.Query("BEGIN"));
		REQUIRE_NO_FAIL(con.Query("SELECT share_transaction()"));
	}
	// the DELETE itself reports the key, not the COMMIT
	auto result = con.Query("DELETE FROM p WHERE hook(id) >= 0");
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "key \"pid: 4000\" is still referenced"));
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));
	REQUIRE(hook_state.fired);
	REQUIRE(hook_state.errors.empty());
	RequireNoOrphans(con, 1);
}
