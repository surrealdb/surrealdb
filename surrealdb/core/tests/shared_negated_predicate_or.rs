#![recursion_limit = "256"]
#![deny(clippy::wildcard_enum_match_arm)]
//! Regression tests for <https://github.com/surrealdb/surrealdb/issues/7785>:
//! `SELECT ... WHERE` must not return false positives when syntactically
//! identical negated comparisons (`!(...)`) are combined with `OR` / `||`.

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_types::{ToSql, Value};

async fn run_sql(ds: &Datastore, session: &Session, sql: &str) -> anyhow::Result<Value> {
	let mut results = ds.execute(sql, session, None).await?;
	let last = results.pop().ok_or_else(|| anyhow::anyhow!("no result for `{sql}`"))?;
	for earlier in results {
		earlier.result?;
	}
	Ok(last.result?)
}

fn id_list(value: &Value) -> Vec<String> {
	match value {
		Value::Array(items) => items
			.iter()
			.map(|item| match item {
				Value::Object(obj) => {
					obj.get("id").map(|id| id.to_sql()).unwrap_or_else(|| item.to_sql())
				}
				other => other.to_sql(),
			})
			.collect(),
		other => panic!("expected array result, got: {}", other.to_sql()),
	}
}

async fn assert_select_ids(ds: &Datastore, session: &Session, sql: &str, expected: &[&str]) {
	let value =
		run_sql(ds, session, sql).await.unwrap_or_else(|e| panic!("query failed `{sql}`: {e}"));
	let mut actual = id_list(&value);
	actual.sort();
	let mut want: Vec<String> = expected.iter().map(|s| (*s).to_string()).collect();
	want.sort();
	assert_eq!(actual, want, "wrong rows for query: {sql}\nraw result: {}", value.to_sql());
}

async fn new_db() -> anyhow::Result<(std::sync::Arc<Datastore>, Session)> {
	let ds = Datastore::new("memory").await?;
	let root = Session::owner();
	run_sql(&ds, &root, "DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test;").await?;
	let session = root.with_ns("test").with_db("test");
	Ok((ds, session))
}

async fn seed_basic(ds: &Datastore, session: &Session) -> anyhow::Result<()> {
	run_sql(
		ds,
		session,
		"DEFINE TABLE t SCHEMALESS;
		 CREATE t:1 CONTENT { a: 3, b: 10, s: 'hi', active: false };
		 CREATE t:2 CONTENT { a: 99, b: 20, s: 'bye', active: true };",
	)
	.await?;
	Ok(())
}

async fn verify_matrix(ds: &Datastore, session: &Session) -> anyhow::Result<()> {
	// Projection must agree with WHERE filtering.
	let proj =
		run_sql(ds, session, "SELECT id, (!(a = 3) OR !(a = 3)) AS ok FROM t ORDER BY id;").await?;
	assert_eq!(
		proj.to_sql(),
		"[{ id: t:1, ok: false }, { id: t:2, ok: true }]",
		"projection mismatch"
	);

	// All failing cases from issue #7785.
	let cases: &[(&str, &[&str])] = &[
		("SELECT id FROM t WHERE !(a = 3);", &["t:2"]),
		("SELECT id FROM t WHERE !(a = 3) OR !(a = 3);", &["t:2"]),
		("SELECT id FROM t WHERE (!(a = 3)) OR (!(a = 3));", &["t:2"]),
		("SELECT id FROM t WHERE !(a = 3) || !(a = 3);", &["t:2"]),
		("SELECT id FROM t WHERE (!(a = 3) OR !(a = 3)) AND b = 10;", &[]),
		("SELECT id FROM t WHERE !(a > 0) OR !(a > 0);", &[]),
		("SELECT id FROM t WHERE !(a IN [3, 4]) OR !(a IN [3, 4]);", &["t:2"]),
		("SELECT id FROM t WHERE !(a = 3) OR b = 99 OR !(a = 3);", &["t:2"]),
		("SELECT id FROM t WHERE (!(a = 3) OR !(a = 3)) AND math::abs(b) > 0;", &["t:2"]),
		("SELECT id FROM t WHERE !(s = 'hi') OR !(s = 'hi');", &["t:2"]),
		("SELECT id FROM t WHERE !(active = false) OR !(active = false);", &["t:2"]),
		// Control cases from issue #7785.
		("SELECT id FROM t WHERE NOT (a = 3) OR NOT (a = 3);", &["t:2"]),
		("SELECT id FROM t WHERE !(3 = a) OR !(a = 3);", &["t:2"]),
		("SELECT id FROM t WHERE !(a = 3) OR !(a > 0);", &["t:2"]),
		("SELECT id FROM t WHERE a != 3 OR a != 3;", &["t:2"]),
		("SELECT id FROM t WHERE !(a = 3) AND !(a = 3);", &["t:2"]),
		("SELECT id FROM t WHERE !(!(a = 3)) OR !(!(a = 3));", &["t:1"]),
		// Additional edge cases beyond the issue report.
		("SELECT id FROM t WHERE !(!(!(a = 3))) OR !(!(!(a = 3)));", &["t:2"]),
		("SELECT id FROM t WHERE !(a = 3) OR (a = 3);", &["t:1", "t:2"]),
		("SELECT id FROM t WHERE !(a = 3) OR !(a = 3) OR !(a = 3);", &["t:2"]),
		("SELECT id FROM t WHERE (!(a = 3) AND b = 10) OR (!(a = 3) AND b = 10);", &[]),
		("SELECT id FROM t WHERE !(a = 3 OR b = 99) OR !(a = 3 OR b = 99);", &["t:2"]),
		("SELECT id FROM t WHERE !(a = 3 OR b = 10);", &["t:2"]),
		("SELECT id FROM t WHERE !(a = 3 AND b = 10);", &["t:2"]),
		("SELECT id FROM t WHERE !(a = 3 OR b = 10) OR !(a = 3 OR b = 10);", &["t:2"]),
		("SELECT id FROM t WHERE !(s = 'hi') OR b = 99 OR !(s = 'hi');", &["t:2"]),
		("SELECT id FROM t WHERE (!(a IN [3, 4]) OR !(a IN [3, 4])) AND b = 10;", &[]),
		("SELECT id FROM t WHERE !(a = 3) OR !(a = 3) AND b = 10;", &["t:2"]),
		("SELECT id FROM t WHERE (!(a = 3) OR !(a = 3)) OR (!(a = 3) OR !(a = 3));", &["t:2"]),
	];

	for (sql, expected) in cases {
		assert_select_ids(ds, session, sql, expected).await;
	}

	Ok(())
}

#[tokio::test]
async fn shared_negated_predicate_or_without_index() -> anyhow::Result<()> {
	let (ds, session) = new_db().await?;
	seed_basic(&ds, &session).await?;
	verify_matrix(&ds, &session).await?;

	// Materialized view count must agree with live SELECT count.
	run_sql(
		&ds,
		&session,
		"DEFINE TABLE mv AS SELECT count() AS cnt FROM t WHERE !(a = 3) OR !(a = 3) GROUP ALL;",
	)
	.await?;
	let mv = run_sql(&ds, &session, "SELECT cnt FROM mv;").await?;
	let live = run_sql(
		&ds,
		&session,
		"SELECT count() AS cnt FROM t WHERE !(a = 3) OR !(a = 3) GROUP ALL;",
	)
	.await?;
	assert_eq!(mv.to_sql(), "[{ cnt: 1 }]", "materialized view mismatch");
	assert_eq!(live.to_sql(), "[{ cnt: 1 }]", "live count mismatch");

	// UPDATE and DELETE must also stay consistent.
	let updated =
		run_sql(&ds, &session, "UPDATE t SET touched = true WHERE !(a = 3) OR !(a = 3) RETURN id;")
			.await?;
	assert_eq!(id_list(&updated), vec!["t:2"]);

	let deleted =
		run_sql(&ds, &session, "DELETE t WHERE !(a = 3) OR !(a = 3) RETURN BEFORE;").await?;
	assert_eq!(id_list(&deleted), vec!["t:2"]);

	assert_select_ids(&ds, &session, "SELECT id FROM t;", &["t:1"]).await;
	Ok(())
}

#[tokio::test]
async fn shared_negated_predicate_or_with_secondary_index() -> anyhow::Result<()> {
	let (ds, session) = new_db().await?;
	seed_basic(&ds, &session).await?;
	run_sql(&ds, &session, "DEFINE INDEX idx_a ON t FIELDS a;").await?;
	verify_matrix(&ds, &session).await?;
	Ok(())
}

#[tokio::test]
async fn shared_negated_predicate_or_with_null_and_missing_fields() -> anyhow::Result<()> {
	let (ds, session) = new_db().await?;
	run_sql(
		&ds,
		&session,
		"DEFINE TABLE t SCHEMALESS;
		 CREATE t:1 CONTENT { a: 3, b: 10 };
		 CREATE t:2 CONTENT { a: 99, b: 20 };
		 CREATE t:3 CONTENT { a: NONE, b: 30 };
		 CREATE t:4 CONTENT { b: 40 };",
	)
	.await?;

	assert_select_ids(
		&ds,
		&session,
		"SELECT id FROM t WHERE !(a = 3) OR !(a = 3);",
		&["t:2", "t:3", "t:4"],
	)
	.await;
	assert_select_ids(&ds, &session, "SELECT id FROM t WHERE !(a = 3);", &["t:2", "t:3", "t:4"])
		.await;
	assert_select_ids(
		&ds,
		&session,
		"SELECT id FROM t WHERE (!(a = 3) OR !(a = 3)) AND b = 10;",
		&[],
	)
	.await;
	assert_select_ids(
		&ds,
		&session,
		"SELECT id FROM t WHERE !(a = NONE) OR !(a = NONE);",
		&["t:1", "t:2"],
	)
	.await;
	Ok(())
}
