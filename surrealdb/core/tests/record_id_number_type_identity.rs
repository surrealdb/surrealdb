#![recursion_limit = "256"]
#![deny(clippy::wildcard_enum_match_arm)]
//! Regression tests for <https://github.com/surrealdb/surrealdb/issues/7789>:
//! record IDs that differ only in number type (e.g. `r:[5]` vs `r:[5u8]`)
//! must remain distinct records across reads within the same statement or
//! transaction.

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

async fn new_db() -> anyhow::Result<(std::sync::Arc<Datastore>, Session)> {
	let ds = Datastore::new("memory").await?;
	let root = Session::owner();
	run_sql(&ds, &root, "DEFINE NAMESPACE test; USE NS test; DEFINE DATABASE test;").await?;
	let session = root.with_ns("test").with_db("test");
	Ok((ds, session))
}

#[tokio::test]
async fn record_reads_distinguish_number_types_in_statement_and_tx() -> anyhow::Result<()> {
	let (ds, session) = new_db().await?;

	run_sql(
		&ds,
		&session,
		"CREATE r:[5u8] SET name = 'small';
		 CREATE r:[5] SET name = 'int';
		 CREATE r:{k: 5u8} SET name = 'obj_small';
		 CREATE r:{k: 5} SET name = 'obj_int';
		 CREATE f:[1] SET name = 'f_int';
		 CREATE f:[1f] SET name = 'f_float';
		 CREATE q:[1.5bigdec] SET name = 'q_1';
		 CREATE q:[1.50bigdec] SET name = 'q_2';",
	)
	.await?;

	// Same statement lookups in both orders.
	assert_eq!(
		run_sql(&ds, &session, "RETURN [r:[5].name, r:[5u8].name];").await?.to_sql(),
		"['int', 'small']"
	);
	assert_eq!(
		run_sql(&ds, &session, "RETURN [r:[5u8].name, r:[5].name];").await?.to_sql(),
		"['small', 'int']"
	);
	assert_eq!(
		run_sql(&ds, &session, "SELECT VALUE name FROM [r:[5], r:[5u8]];").await?.to_sql(),
		"['int', 'small']"
	);
	assert_eq!(
		run_sql(&ds, &session, "RETURN [r:[5].*, r:[5u8].*];").await?.to_sql(),
		"[{ id: r:[5], name: 'int' }, { id: r:[5u8], name: 'small' }]"
	);

	// Object keys, float vs int, and bigdec scale differences.
	assert_eq!(
		run_sql(&ds, &session, "RETURN [r:{k: 5}.name, r:{k: 5u8}.name];").await?.to_sql(),
		"['obj_int', 'obj_small']"
	);
	assert_eq!(
		run_sql(&ds, &session, "RETURN [f:[1].name, f:[1f].name];").await?.to_sql(),
		"['f_int', 'f_float']"
	);
	assert_eq!(
		run_sql(&ds, &session, "RETURN [q:[1.5bigdec].name, q:[1.50bigdec].name];").await?.to_sql(),
		"['q_1', 'q_2']"
	);

	// Cross-statement reads inside one transaction.
	let tx_results = ds
		.execute(
			"BEGIN;
			 RETURN r:[5].name;
			 RETURN r:[5u8].name;
			 COMMIT;",
			&session,
			None,
		)
		.await?;
	assert_eq!(tx_results[1].result.as_ref().unwrap().to_sql(), "'int'");
	assert_eq!(tx_results[2].result.as_ref().unwrap().to_sql(), "'small'");

	Ok(())
}

#[tokio::test]
async fn missing_record_with_other_number_type_returns_none() -> anyhow::Result<()> {
	let (ds, session) = new_db().await?;

	run_sql(&ds, &session, "CREATE r:[5u8] SET name = 'small';").await?;

	assert_eq!(
		run_sql(&ds, &session, "RETURN [r:[5u8].name, r:[5].name];").await?.to_sql(),
		"['small', NONE]"
	);
	assert_eq!(
		run_sql(&ds, &session, "RETURN [r:[5].name, r:[5u8].name];").await?.to_sql(),
		"[NONE, 'small']"
	);

	Ok(())
}

#[tokio::test]
async fn updating_record_link_to_other_number_type_persists() -> anyhow::Result<()> {
	let (ds, session) = new_db().await?;

	run_sql(
		&ds,
		&session,
		"CREATE r:[5u8] SET name = 'small';
		 CREATE r:[5] SET name = 'int';
		 CREATE a:1 SET link = r:[5];
		 CREATE a:2 SET nested = { links: [r:[5]] };
		 CREATE a:3 SET rng = (r:[5])..(r:[10]);",
	)
	.await?;

	assert_eq!(
		run_sql(&ds, &session, "UPDATE a:1 SET link = r:[5u8] RETURN AFTER;").await?.to_sql(),
		"[{ id: a:1, link: r:[5u8] }]"
	);
	assert_eq!(run_sql(&ds, &session, "SELECT VALUE link FROM a:1;").await?.to_sql(), "[r:[5u8]]");
	assert_eq!(
		run_sql(&ds, &session, "SELECT VALUE link.name FROM a:1;").await?.to_sql(),
		"['small']"
	);

	// Nested link inside object + array must also be treated as modified.
	run_sql(&ds, &session, "UPDATE a:2 SET nested.links = [r:[5u8]];").await?;
	assert_eq!(
		run_sql(&ds, &session, "SELECT VALUE nested.links FROM a:2;").await?.to_sql(),
		"[[r:[5u8]]]"
	);

	// Link inside a range bound must also be treated as modified.
	run_sql(&ds, &session, "UPDATE a:3 SET rng = (r:[5u8])..(r:[10]);").await?;
	assert_eq!(
		run_sql(&ds, &session, "SELECT VALUE rng FROM a:3;").await?.to_sql(),
		"[r:[5u8]..r:[10]]"
	);

	Ok(())
}
