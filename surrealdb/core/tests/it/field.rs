use anyhow::Result;
use surrealdb_core::dbs::Session;
use surrealdb_core::syn;
use surrealdb_types::{Array, RecordId, Value};

use crate::helpers::{Test, new_ds};

#[tokio::test]
async fn field_definition_value_reference() -> Result<()> {
	let sql = "
		DEFINE TABLE product;
		DEFINE FIELD subproducts ON product VALUE ->contains->product;
		CREATE product:one, product:two;
		RELATE product:one->contains:test->product:two;
		SELECT * FROM product;
		UPDATE product;
		SELECT * FROM product;
	";
	let (_, dbs) = new_ds("test", "test", false).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	let res = &mut dbs.execute(sql, &ses, None).await?;
	assert_eq!(res.len(), 7);
	//
	let tmp = res.remove(0).result;
	tmp.unwrap();
	//
	let tmp = res.remove(0).result;
	tmp.unwrap();
	//
	let tmp = res.remove(0).result?;
	let val = syn::value(
		"[
			{
				id: product:one,
				subproducts: [],
			},
			{
				id: product:two,
				subproducts: [],
			},
		]",
	)
	.unwrap();
	assert_eq!(tmp, val);
	//
	let tmp = res.remove(0).result?;
	let val = syn::value(
		"[
			{
				id: contains:test,
				in: product:one,
				out: product:two,
			},
		]",
	)
	.unwrap();
	assert_eq!(tmp, val);
	//
	let tmp = res.remove(0).result?;
	let val = syn::value(
		"[
			{
				id: product:one,
				subproducts: [],
			},
			{
				id: product:two,
				subproducts: [],
			},
		]",
	)
	.unwrap();
	assert_eq!(tmp, val);
	//
	let tmp = res.remove(0).result?;
	let val = syn::value(
		"[
			{
				id: product:one,
				subproducts: [
					product:two,
				],
			},
			{
				id: product:two,
				subproducts: [],
			},
		]",
	)
	.unwrap();
	assert_eq!(tmp, val);
	//
	let tmp = res.remove(0).result?;
	let val = syn::value(
		"[
			{
				id: product:one,
				subproducts: [
					product:two,
				],
			},
			{
				id: product:two,
				subproducts: [],
			},
		]",
	)
	.unwrap();
	assert_eq!(tmp, val);
	//
	Ok(())
}

#[tokio::test]
async fn field_definition_edge_permissions() -> Result<()> {
	let sql = "
		DEFINE TABLE user SCHEMAFULL;
		DEFINE TABLE business SCHEMAFULL;
		DEFINE FIELD owner ON TABLE business TYPE record<user>;
		DEFINE TABLE contact TYPE RELATION SCHEMAFULL PERMISSIONS FOR select, create WHERE in.owner.id = $auth.id;
		INSERT INTO user (id) VALUES (user:one), (user:two);
		INSERT INTO business (id, owner) VALUES (business:one, user:one), (business:two, user:two);
	";
	let (_, dbs) = new_ds("test", "test", true).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	let res = &mut dbs.execute(sql, &ses, None).await?;
	assert_eq!(res.len(), 6);
	//
	let tmp = res.remove(0).result;
	tmp.unwrap();
	//
	let tmp = res.remove(0).result;
	tmp.unwrap();
	//
	let tmp = res.remove(0).result;
	tmp.unwrap();
	//
	let tmp = res.remove(0).result;
	tmp.unwrap();
	//
	let tmp = res.remove(0).result?;
	let val = syn::value(
		"[
			{
				id: user:one,
			},
			{
				id: user:two,
			},
		]",
	)
	.unwrap();
	assert_eq!(tmp, val);
	//
	let tmp = res.remove(0).result?;
	let val = syn::value(
		"[
			{
				id: business:one,
				owner: user:one,
			},
			{
				id: business:two,
				owner: user:two,
			},
		]",
	)
	.unwrap();
	assert_eq!(tmp, val);
	//
	let sql = "
		RELATE business:one->contact:one->business:two;
		RELATE business:two->contact:two->business:one;
	";
	let ses = Session::for_record(
		"test",
		"test",
		"test",
		Value::RecordId(RecordId::new("user", "one".to_string())),
	);
	let res = &mut dbs.execute(sql, &ses, None).await?;
	assert_eq!(res.len(), 2);
	//
	let tmp = res.remove(0).result?;
	let val = syn::value(
		"[
			{
				id: contact:one,
				in: business:one,
				out: business:two,
			},
		]",
	)
	.unwrap();
	assert_eq!(tmp, val);
	//
	let tmp = res.remove(0).result?;
	let val = Value::Array(Array::new());
	assert_eq!(tmp, val);
	//
	Ok(())
}

#[tokio::test]
async fn field_definition_readonly() -> Result<()> {
	let sql = "
		DEFINE TABLE person SCHEMAFULL;
		DEFINE FIELD birthdate ON person TYPE datetime READONLY;
		CREATE person:test SET birthdate = d'2023-12-13T21:27:55.632Z';
		UPSERT person:test SET birthdate = d'2023-12-13T21:27:55.632Z';
		UPSERT person:test SET birthdate = d'2024-12-13T21:27:55.632Z';
	";
	let (_, dbs) = new_ds("test", "test", false).await?;
	let ses = Session::owner().with_ns("test").with_db("test");
	let res = &mut dbs.execute(sql, &ses, None).await?;
	assert_eq!(res.len(), 5);
	//
	let tmp = res.remove(0).result;
	tmp.unwrap();
	//
	let tmp = res.remove(0).result;
	tmp.unwrap();
	//
	let tmp = res.remove(0).result?;
	let val = syn::value(
		"[
			{
				birthdate: d'2023-12-13T21:27:55.632Z',
				id: person:test
			}
		]",
	)
	.unwrap();
	assert_eq!(tmp, val);
	//
	let tmp = res.remove(0).result?;
	let val = syn::value(
		"[
			{
				birthdate: d'2023-12-13T21:27:55.632Z',
				id: person:test
			}
		]",
	)
	.unwrap();
	assert_eq!(tmp, val);
	//
	let tmp = res.remove(0).result;
	assert!(
		matches!(
			&tmp,
			Err(e) if e.to_string() == "Found changed value for field `birthdate`, with record `person:test`, but field is readonly",

		),
		"{}",
		tmp.unwrap_err().to_string()
	);
	//
	Ok(())
}

#[tokio::test]
async fn field_definition_flexible_array_any() -> Result<()> {
	let sql = "
		DEFINE TABLE user SCHEMAFULL;
		DEFINE FIELD custom ON user TYPE option<array>;
		DEFINE FIELD OVERWRITE custom.* ON user TYPE any;
		CREATE user:one CONTENT { custom: ['sometext'] };
		CREATE user:two CONTENT { custom: [ ['sometext'] ] };
		CREATE user:three CONTENT { custom: [ { key: 'sometext' } ] };
	";
	let mut t = Test::new(sql).await?;
	t.skip_ok(3)?;
	t.expect_val(
		"[
			{
				custom: [
					'sometext'
				],
				id: user:one
			},
		]",
	)?;
	t.expect_val(
		"[
			{
				custom: [
					[
						'sometext'
					]
				],
				id: user:two
			},
		]",
	)?;
	t.expect_val(
		"[
			{
				custom: [
					{
						key: 'sometext'
					}
				],
				id: user:three
			}
		]",
	)?;
	Ok(())
}

#[tokio::test]
async fn field_definition_array_any() -> Result<()> {
	let sql = "
		DEFINE TABLE user SCHEMAFULL;
		DEFINE FIELD custom ON user TYPE array<any>;
		INFO FOR TABLE user;
	";
	let mut t = Test::new(sql).await?;
	t.skip_ok(2)?;
	t.expect_val(
		"
{
	events: {  },
	fields: { custom: 'DEFINE FIELD custom ON user TYPE array PERMISSIONS FULL' },
	indexes: {  },
	lives: {  },
	migrations: { generation: 2, guaranteed: [], migrations: [] },
	tables: {  }
}
		",
	)?;
	Ok(())
}

/// Write `RETURN` projections only evaluate the `COMPUTED` fields they read (and their transitive
/// dependencies / permission dependencies), skipping unrelated `COMPUTED` fields; whole-record
/// outputs (`RETURN *`, default `CREATE` return, `RETURN VALUE $this`) still evaluate all of them.
#[tokio::test]
async fn computed_field_skipped_when_unselected_by_write_return() -> Result<()> {
	let (_, dbs) = new_ds("test", "test", false).await?;
	let ses = Session::owner().with_ns("test").with_db("test");

	let schema = "
		DEFINE TABLE doc SCHEMALESS;
		DEFINE FIELD n ON doc TYPE int;
		DEFINE FIELD c2 ON doc COMPUTED n * 10;
		DEFINE FIELD c1 ON doc COMPUTED c2 + 1;
		DEFINE FIELD unused ON doc COMPUTED {
			THROW 'should_not_run';
		};
	";
	for r in dbs.execute(schema, &ses, None).await? {
		r.output()?;
	}

	// Returning only stored field `n` must not evaluate `unused`.
	let out = dbs
		.execute("CREATE doc:probe SET n = 2 RETURN n;", &ses, None)
		.await
		.expect("CREATE n execute")
		.remove(0)
		.output()
		.expect("CREATE RETURN n");
	assert_eq!(out, syn::value("[{ n: 2 }]")?);

	// Returning `c1` evaluates `c2` -> `c1` transitively while still skipping `unused`.
	let out = dbs
		.execute("CREATE doc:dep SET n = 2 RETURN c1;", &ses, None)
		.await
		.expect("CREATE c1 execute")
		.remove(0)
		.output()
		.expect("CREATE RETURN c1");
	assert_eq!(out, syn::value("[{ c1: 21 }]")?);

	// UPDATE, UPSERT, INSERT, and $before projections also skip `unused`.
	let out = dbs
		.execute("UPDATE doc:probe SET n = 5 RETURN $before.n AS was, n;", &ses, None)
		.await
		.expect("UPDATE execute")
		.remove(0)
		.output()
		.expect("UPDATE RETURN $before.n, n");
	assert_eq!(out, syn::value("[{ n: 5, was: 2 }]")?);

	let out = dbs
		.execute("UPSERT doc:up SET n = 3 RETURN VALUE n;", &ses, None)
		.await
		.expect("UPSERT execute")
		.remove(0)
		.output()
		.expect("UPSERT RETURN VALUE n");
	assert_eq!(out, syn::value("[3]")?);

	let out = dbs
		.execute("INSERT INTO doc { id: doc:ins, n: 4 } RETURN n;", &ses, None)
		.await
		.expect("INSERT execute")
		.remove(0)
		.output()
		.expect("INSERT RETURN n");
	assert_eq!(out, syn::value("[{ n: 4 }]")?);

	// Whole-record returns still evaluate `unused` and raise its error.
	for sql in [
		"CREATE doc:star1 SET n = 2;",
		"CREATE doc:star2 SET n = 2 RETURN *;",
		"CREATE doc:whole SET n = 2 RETURN VALUE $this;",
	] {
		let err = dbs.execute(sql, &ses, None).await?.remove(0).output().unwrap_err();
		assert!(err.to_string().contains("should_not_run"), "expected THROW for `{sql}`: {err}");
	}

	Ok(())
}

/// Under record-user permissions, write `RETURN <field>` still enforces conditional field
/// permissions on the selected fields (including computed fields read by their guards) while
/// skipping both unrelated `COMPUTED` fields and computed fields only referenced by unselected
/// fields' guards.
#[tokio::test]
async fn computed_field_write_return_with_field_permissions() -> Result<()> {
	let (_, dbs) = new_ds("test", "test", true).await?;
	let owner = Session::owner().with_ns("test").with_db("test");

	let setup = "
		DEFINE ACCESS user ON DATABASE TYPE RECORD
			SIGNUP ( CREATE type::record('account', $id) )
			SIGNIN ( SELECT * FROM type::record('account', $id) )
			DURATION FOR TOKEN 1h, FOR SESSION 1h;
		DEFINE TABLE doc SCHEMALESS PERMISSIONS FOR create, select, update, delete FULL;
		DEFINE FIELD n ON doc TYPE int PERMISSIONS FOR select WHERE can_view == true;
		DEFINE FIELD pub ON doc TYPE int PERMISSIONS FOR select FULL;
		DEFINE FIELD can_view ON doc COMPUTED n > 0;
		DEFINE FIELD secret ON doc TYPE int PERMISSIONS FOR select WHERE unused_guard == true;
		DEFINE FIELD unused_guard ON doc COMPUTED {
			THROW 'unused_guard_ran';
		};
		DEFINE FIELD unused ON doc COMPUTED {
			THROW 'unused_ran';
		};
		CREATE account:alice;
	";
	for r in dbs.execute(setup, &owner, None).await? {
		r.output()?;
	}

	let alice = Session {
		au: std::sync::Arc::new(surrealdb_iam::Auth::for_record(
			"account:alice".to_owned(),
			"test",
			"test",
			"user",
		)),
		ns: Some("test".to_owned()),
		db: Some("test".to_owned()),
		ac: Some("user".to_owned()),
		..Session::default()
	};

	// Selecting `pub` alone skips `can_view`, `unused_guard`, and `unused`.
	let out = dbs
		.execute("CREATE doc:a SET n = 5, pub = 1, secret = 99 RETURN pub;", &alice, None)
		.await?
		.remove(0)
		.output()?;
	assert_eq!(out, syn::value("[{ pub: 1 }]")?);

	// Selecting `n` evaluates `can_view` (`n > 0`) for the select guard, skipping `unused*`.
	let out = dbs
		.execute("CREATE doc:b SET n = 5, pub = 1, secret = 99 RETURN n;", &alice, None)
		.await?
		.remove(0)
		.output()?;
	assert_eq!(out, syn::value("[{ n: 5 }]")?);

	// When `n = -1`, `can_view` is false so the select permission cuts `n`.
	let out = dbs
		.execute("CREATE doc:c SET n = -1, pub = 1, secret = 99 RETURN n;", &alice, None)
		.await?
		.remove(0)
		.output()?;
	assert_eq!(out, syn::value("[{ n: NONE }]")?);

	Ok(())
}
