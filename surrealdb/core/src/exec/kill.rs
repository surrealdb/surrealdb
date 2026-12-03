//! `KILL`: removing a subscription.
//!
//! The id is an expression and is evaluated through the engine
//! ([`crate::exec::entry`]). Removal is gated on ownership: with authentication
//! enabled only root, or the principal that registered the subscription, may
//! remove it.

use std::borrow::Cow;
use std::sync::Arc;

use anyhow::{Result, bail};
use surrealdb_types::ToSql;

use crate::catalog::StoredSubscriptionDefinition;
use crate::ctx::FrozenContext;
use crate::dbs::{Options, RoutedNotification, SendKill};
use crate::err::Error;
use crate::exec::Error as ExecError;
use crate::expr::statements::kill::KillStatement;
use crate::iam::PolicyError;
use crate::key::schema::{NodeLiveQueryKey, SubscriptionKey};
use crate::types::{PublicAction, PublicNotification, PublicValue};
use crate::val::{Uuid, Value};

/// Remove the subscription a `KILL` names.
///
/// The context must already hold the statement's transaction. The key
/// deletions are made in that transaction and the `KILLED` notification is
/// queued to be sent if it commits.
#[cfg_attr(
	feature = "observability",
	tracing::instrument(level = "trace", name = "KillStatement::compute", skip_all)
)]
pub(crate) async fn kill_statement_compute(
	this: &KillStatement,
	ctx: &FrozenContext,
	opt: &Options,
) -> Result<Value> {
	super::live::realtime_checks(ctx, opt)?;
	// Resolve live query id
	let exec = crate::exec::entry::frame(ctx, opt, None).await;
	let id = crate::exec::entry::scalar(&exec, &this.id).await?;
	kill_subscription(id, || this.id.to_sql(), ctx, opt).await
}

/// Remove the subscription `id` names, after [`super::live::realtime_checks`] and the evaluation of
/// the id.
///
/// `written` is the id as the statement wrote it, which the errors that name the statement print.
/// Removal is gated on ownership as [`kill_statement_compute`] documents, and its transaction and
/// notification rules are the same.
pub(crate) async fn kill_subscription(
	id: Value,
	written: impl Fn() -> String,
	ctx: &FrozenContext,
	opt: &Options,
) -> Result<Value> {
	let lid = match id.cast_to::<Uuid>() {
		Err(_) => {
			bail!(ExecError::KillStatement {
				value: written(),
			})
		}
		Ok(id) => id,
	};
	// Get the Node ID
	let nid = ctx.node_id();
	// Get the LIVE ID
	let lid = lid.0;
	// Get the transaction
	let txn = ctx.tx();
	// Fetch the live query key
	let key = NodeLiveQueryKey {
		nd: nid,
		lq: lid,
	};
	// Fetch the live query key if it exists
	match txn.get_key(&key, None).await? {
		Some(live) => {
			// Verify that the requesting user is the owner of this live query.
			// Root-level users may kill any live query; all other users may only
			// kill live queries they themselves created.
			if ctx.auth_enabled() && !opt.auth.is_root() {
				let table_key = SubscriptionKey {
					ns: live.ns,
					db: live.db,
					tb: Cow::Borrowed(&live.tb),
					lq: lid,
				};
				let subscription: Option<StoredSubscriptionDefinition> =
					txn.get_key(&table_key, None).await?;
				if let Some(sub) = subscription {
					// A subscription with `sub.auth` of None records no owner, so the
					// caller cannot be verified as the creator. Fail closed: only root
					// may kill it.
					//
					// Compare only user identity (id + level), not the full Auth
					// snapshot. Roles are excluded so that an owner whose roles changed
					// after the LIVE query was created can still kill it.
					let is_owner = sub.auth.as_ref().is_some_and(|live_auth| {
						live_auth.id() == opt.auth.id() && live_auth.level() == opt.auth.level()
					});
					if !is_owner {
						bail!(Error::IamError(PolicyError::NotAllowed {
							actor: opt.auth.id().to_string(),
							action: "KILL".to_string(),
							resource: lid.to_string(),
						}));
					}
				} else {
					// Deny when the subscription record is absent — fail closed
					// to prevent ownership bypass via a missing or corrupted entry.
					bail!(Error::IamError(PolicyError::NotAllowed {
						actor: opt.auth.id().to_string(),
						action: "KILL".to_string(),
						resource: lid.to_string(),
					}));
				}
			}
			// Delete the node live query
			let key = NodeLiveQueryKey {
				nd: nid,
				lq: lid,
			};
			txn.clr_key(&key).await?;
			// Delete the table live query
			let key = SubscriptionKey {
				ns: live.ns,
				db: live.db,
				tb: Cow::Borrowed(&live.tb),
				lq: lid,
			};
			txn.clr_key(&key).await?;
			// Bump the table's committed live-query cache timestamp so writers
			// stop delivering to the removed subscription (same transaction as
			// the row deletions above).
			txn.bump_table_lives_cache(live.ns, live.db, &live.tb).await?;
			// Clear the cache
			txn.clear_cache();
		}
		None => {
			bail!(ExecError::KillStatement {
				value: written(),
			});
		}
	}
	// Queued, not sent: the rows deleted above come back if this transaction
	// is cancelled or loses a commit conflict, leaving the subscription
	// registered and still receiving change notifications — so eviction and the
	// `KILLED` notification both wait for commit.
	if let Some(live_units) = ctx.live_units() {
		txn.on_commit(live_units.evict_on_commit(lid)).await;
	}
	if let Some(sender) = ctx.broker() {
		txn.on_commit(SendKill::boxed(
			Arc::clone(sender),
			RoutedNotification::new(
				nid,
				PublicNotification::new(
					lid.into(),
					None,
					PublicAction::Killed,
					PublicValue::None,
					PublicValue::None,
				),
			),
		))
		.await;
	}
	// `KILL` resolves to `NONE`, not to the id it killed: clients pin that. The
	// notification queued above is what carries the id onwards, and is the only
	// way a transport learns which registration to drop.
	Ok(Value::None)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
	use std::borrow::Cow;
	use std::sync::Arc;

	use anyhow::Result;
	use surrealdb_types::vars;

	use crate::catalog::providers::CatalogProvider;
	use crate::channel::Receiver;
	use crate::dbs::{Capabilities, Session};
	use crate::iam::{Actor, Auth, Level, Role};
	use crate::key::schema::SubscriptionKey;
	use crate::kvs::Datastore;
	use crate::kvs::TransactionType::Write;
	use crate::types::{PublicNotification, PublicRecordId, PublicRecordIdKey, PublicValue};

	async fn new_ds_with_auth() -> Result<(Receiver<PublicNotification>, Arc<Datastore>)> {
		let (send, recv) = crate::channel::bounded(1000);
		let ds = Datastore::builder()
			.with_capabilities(Capabilities::all())
			.with_auth(true)
			.with_notify(send)
			.build_with_path("memory")
			.await?;
		Ok((recv, ds))
	}

	async fn new_ds_no_auth() -> Result<(Receiver<PublicNotification>, Arc<Datastore>)> {
		let (send, recv) = crate::channel::bounded(1000);
		let ds = Datastore::builder()
			.with_capabilities(Capabilities::all())
			.with_auth(false)
			.with_notify(send)
			.build_with_path("memory")
			.await?;
		Ok((recv, ds))
	}

	/// Build a database-level session with an explicit user `id` and `role`.
	///
	/// Unlike [`Session::for_level`], this gives each user a distinct identity
	/// so tests can verify that ownership is checked by user ID rather than
	/// just by role.
	fn db_session(ns: &str, db: &str, id: &str, role: Role) -> Session {
		let auth =
			Auth::new(Actor::new(id.into(), vec![role], Level::Database(ns.into(), db.into())));
		Session {
			au: Arc::new(auth),
			ns: Some(ns.to_string()),
			db: Some(db.to_string()),
			rt: true,
			..Default::default()
		}
	}

	async fn setup_table(ds: &Datastore, ns: &str, db: &str, tb: &str) {
		let tx = ds.transaction(Write).await.unwrap();
		tx.ensure_ns_db(None, ns, db).await.unwrap();
		tx.commit().await.unwrap();
		let ses = Session::owner().with_ns(ns).with_db(db);
		ds.execute(&format!("DEFINE TABLE {tb}"), &ses, None).await.unwrap();
	}

	async fn start_live_query(ds: &Datastore, ses: &Session, tb: &str) -> PublicValue {
		let stmt = format!("LIVE SELECT * FROM {tb}");
		let mut res = ds.execute(&stmt, ses, None).await.unwrap();
		res.remove(0).result.unwrap()
	}

	async fn kill_live_query(
		ds: &Datastore,
		ses: &Session,
		lid: &PublicValue,
	) -> anyhow::Result<()> {
		let mut res = ds.execute("KILL $uuid", ses, Some(vars!("uuid": lid.clone()))).await?;
		res.remove(0).result.map_err(anyhow::Error::from)?;
		Ok(())
	}

	/// A user who created a live query can kill it.
	#[tokio::test]
	async fn test_kill_own_live_query_succeeds() {
		let (_, ds) = new_ds_with_auth().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		setup_table(&ds, ns, db, tb).await;

		let ses = Session::for_level(Level::Database(ns.to_string(), db.to_string()), Role::Owner)
			.with_rt(true);

		let lid = start_live_query(&ds, &ses, tb).await;
		kill_live_query(&ds, &ses, &lid)
			.await
			.expect("owner should be able to kill their own live query");
	}

	/// A user can kill their own live query even if their roles changed after the LIVE
	/// query was created.  This covers the case where an admin runs `DEFINE USER ... ROLES`
	/// between the LIVE and the KILL: the stored auth snapshot has the old roles, but
	/// the current session carries the new roles.  Only identity (id + level) is
	/// compared, so the role difference must not block the owner.
	#[tokio::test]
	async fn test_kill_own_live_query_after_role_change_succeeds() {
		let (_, ds) = new_ds_with_auth().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		setup_table(&ds, ns, db, tb).await;

		let alice_owner = db_session(ns, db, "alice", Role::Owner);
		let lid = start_live_query(&ds, &alice_owner, tb).await;

		// Simulate an admin changing alice's role from Owner → Editor.
		let alice_editor = db_session(ns, db, "alice", Role::Editor);
		kill_live_query(&ds, &alice_editor, &lid)
			.await
			.expect("user should be able to kill their own live query even after a role change");
	}

	/// A database-level user cannot kill a live query created by a different database user.
	///
	/// Both users have the *same* role here to ensure the check is driven by identity
	/// (user ID + level), not by role difference.  `db_session` gives each user a
	/// distinct ID, so the test genuinely exercises identity-based ownership.
	#[tokio::test]
	async fn test_kill_other_db_users_live_query_fails() {
		let (_, ds) = new_ds_with_auth().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		setup_table(&ds, ns, db, tb).await;

		let alice_ses = db_session(ns, db, "alice", Role::Owner);
		let bob_ses = db_session(ns, db, "bob", Role::Owner);

		let lid = start_live_query(&ds, &alice_ses, tb).await;
		assert!(
			kill_live_query(&ds, &bob_ses, &lid).await.is_err(),
			"a different db user should not be able to kill another user's live query"
		);
	}

	/// A record user cannot kill a root user's live query.
	#[tokio::test]
	async fn test_record_user_cannot_kill_root_live_query() {
		let (_, ds) = new_ds_with_auth().await.unwrap();
		let (ns, db, tb, ac) = ("test", "test", "person", "user");
		setup_table(&ds, ns, db, tb).await;

		let root_ses = Session::owner().with_ns(ns).with_db(db).with_rt(true);
		let record_ses = Session::for_record(
			ns,
			db,
			ac,
			PublicValue::RecordId(PublicRecordId {
				table: "person".to_string().into(),
				key: PublicRecordIdKey::String("alice".to_string()),
			}),
		)
		.with_rt(true);

		let lid = start_live_query(&ds, &root_ses, tb).await;
		assert!(
			kill_live_query(&ds, &record_ses, &lid).await.is_err(),
			"a record user should not be able to kill a root user's live query"
		);
	}

	/// A root user can kill any user's live query.
	#[tokio::test]
	async fn test_root_can_kill_any_live_query() {
		let (_, ds) = new_ds_with_auth().await.unwrap();
		let (ns, db, tb, ac) = ("test", "test", "person", "user");
		setup_table(&ds, ns, db, tb).await;

		let record_ses = Session::for_record(
			ns,
			db,
			ac,
			PublicValue::RecordId(PublicRecordId {
				table: "person".to_string().into(),
				key: PublicRecordIdKey::String("alice".to_string()),
			}),
		)
		.with_rt(true);
		let root_ses = Session::owner().with_ns(ns).with_db(db).with_rt(true);

		let lid = start_live_query(&ds, &record_ses, tb).await;
		kill_live_query(&ds, &root_ses, &lid)
			.await
			.expect("a root user should be able to kill any live query");
	}

	/// When authentication is disabled, any user can kill any live query.
	///
	/// `db_session` gives alice and bob distinct IDs. If auth-disabled sessions entered the
	/// ownership check, `is_owner` would be false and the test would fail. `Session::for_level`
	/// would give both the same `id="system_auth"`, so the check would pass and hide the error.
	#[tokio::test]
	async fn test_kill_any_live_query_when_auth_disabled() {
		let (_, ds) = new_ds_no_auth().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		setup_table(&ds, ns, db, tb).await;

		let ses_a = db_session(ns, db, "alice", Role::Owner);
		let ses_b = db_session(ns, db, "bob", Role::Editor);

		let lid = start_live_query(&ds, &ses_a, tb).await;
		kill_live_query(&ds, &ses_b, &lid)
			.await
			.expect("with auth disabled, any user should be able to kill any live query");
	}

	/// A non-root user cannot kill a live query whose subscription record has auth: None.
	/// Without ownership metadata the caller cannot be verified as the creator, so KILL fails
	/// closed.
	#[tokio::test]
	async fn test_kill_legacy_live_query_auth_none_fails_for_non_root() {
		let (_, ds) = new_ds_with_auth().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		setup_table(&ds, ns, db, tb).await;

		let ses = Session::for_level(Level::Database(ns.to_string(), db.to_string()), Role::Owner)
			.with_rt(true);

		let lid = start_live_query(&ds, &ses, tb).await;
		let PublicValue::Uuid(u) = &lid else {
			panic!("expected uuid");
		};
		let live_uuid = (*u).into_inner();

		// Simulate a legacy live query by clearing auth on the stored StoredSubscriptionDefinition.
		{
			let txn = ds.transaction(Write).await.unwrap();
			let db_def = txn.ensure_ns_db(None, ns, db).await.unwrap();
			let tb_name = surrealdb_strand::TableName::from(tb);
			let key = SubscriptionKey {
				ns: db_def.namespace_id,
				db: db_def.database_id,
				tb: Cow::Borrowed(&tb_name),
				lq: live_uuid,
			};
			let mut sub: crate::catalog::StoredSubscriptionDefinition =
				txn.get_key(&key, None).await.unwrap().expect("subscription must exist");
			sub.auth = None;
			txn.set_key(&key, &sub).await.unwrap();
			txn.commit().await.unwrap();
		}

		assert!(
			kill_live_query(&ds, &ses, &lid).await.is_err(),
			"non-root user should not be able to kill a legacy live query with auth: None (fail closed)"
		);
	}

	/// Root can kill a live query whose subscription record has auth: None (legacy queries).
	/// Root bypasses ownership checks entirely.
	#[tokio::test]
	async fn test_root_can_kill_legacy_live_query_auth_none() {
		let (_, ds) = new_ds_with_auth().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		setup_table(&ds, ns, db, tb).await;

		let db_ses =
			Session::for_level(Level::Database(ns.to_string(), db.to_string()), Role::Owner)
				.with_rt(true);
		let root_ses = Session::owner().with_ns(ns).with_db(db).with_rt(true);

		let lid = start_live_query(&ds, &db_ses, tb).await;
		let PublicValue::Uuid(u) = &lid else {
			panic!("expected uuid");
		};
		let live_uuid = (*u).into_inner();

		// Simulate a legacy live query by clearing auth on the stored StoredSubscriptionDefinition.
		{
			let txn = ds.transaction(Write).await.unwrap();
			let db_def = txn.ensure_ns_db(None, ns, db).await.unwrap();
			let tb_name = surrealdb_strand::TableName::from(tb);
			let key = SubscriptionKey {
				ns: db_def.namespace_id,
				db: db_def.database_id,
				tb: Cow::Borrowed(&tb_name),
				lq: live_uuid,
			};
			let mut sub: crate::catalog::StoredSubscriptionDefinition =
				txn.get_key(&key, None).await.unwrap().expect("subscription must exist");
			sub.auth = None;
			txn.set_key(&key, &sub).await.unwrap();
			txn.commit().await.unwrap();
		}

		kill_live_query(&ds, &root_ses, &lid)
			.await
			.expect("root should be able to kill a legacy live query with auth: None");
	}

	/// When the table-level subscription record is missing, KILL must fail closed for
	/// non-root users rather than skipping the ownership check.
	///
	/// `db_session` gives alice and bob distinct IDs, as in the other ownership tests. The
	/// missing-record branch bails regardless of caller identity.
	#[tokio::test]
	async fn test_kill_without_subscription_record_fails_closed() {
		let (_, ds) = new_ds_with_auth().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		setup_table(&ds, ns, db, tb).await;

		let owner_ses = db_session(ns, db, "alice", Role::Owner);
		let other_ses = db_session(ns, db, "bob", Role::Editor);

		let lid = start_live_query(&ds, &owner_ses, tb).await;
		let PublicValue::Uuid(u) = &lid else {
			panic!("expected uuid");
		};
		let live_uuid = (*u).into_inner();

		// Delete the table-level subscription record to simulate data corruption or a
		// concurrent cleanup race, then verify that KILL is denied for a non-root user.
		{
			let txn = ds.transaction(Write).await.unwrap();
			let db_def = txn.ensure_ns_db(None, ns, db).await.unwrap();
			let tb_name = surrealdb_strand::TableName::from(tb);
			let key = SubscriptionKey {
				ns: db_def.namespace_id,
				db: db_def.database_id,
				tb: Cow::Borrowed(&tb_name),
				lq: live_uuid,
			};
			txn.clr_key(&key).await.unwrap();
			txn.commit().await.unwrap();
		}

		assert!(
			kill_live_query(&ds, &other_ses, &lid).await.is_err(),
			"KILL should fail closed when the subscription record is absent"
		);
	}

	#[tokio::test]
	async fn test_kill_evicts_live_units_only_on_commit() {
		let (_, ds) = new_ds_no_auth().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		setup_table(&ds, ns, db, tb).await;

		let ses = Session::owner().with_ns(ns).with_db(db).with_rt(true);
		let lid = start_live_query(&ds, &ses, tb).await;
		let PublicValue::Uuid(u) = &lid else {
			panic!("expected uuid");
		};
		let live_uuid = (*u).into_inner();
		assert!(ds.live_units().contains_subscription(live_uuid));
		assert_eq!(ds.live_units().len(), 1);

		// A cancelled KILL must leave the cached unit in place.
		let _ = ds
			.execute("BEGIN; KILL $uuid; CANCEL;", &ses, Some(vars!("uuid": lid.clone())))
			.await
			.unwrap();
		assert!(
			ds.live_units().contains_subscription(live_uuid),
			"rolled-back KILL must not evict LiveUnits"
		);

		kill_live_query(&ds, &ses, &lid).await.unwrap();
		assert!(
			!ds.live_units().contains_subscription(live_uuid),
			"committed KILL must evict subscription from LiveUnits"
		);
		assert_eq!(ds.live_units().len(), 0);
	}

	#[tokio::test]
	async fn test_delete_queries_evicts_live_units() {
		let (_, ds) = new_ds_no_auth().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		setup_table(&ds, ns, db, tb).await;

		let ses = Session::owner().with_ns(ns).with_db(db).with_rt(true);
		let lid = start_live_query(&ds, &ses, tb).await;
		let PublicValue::Uuid(u) = &lid else {
			panic!("expected uuid");
		};
		let live_uuid = (*u).into_inner();
		assert!(ds.live_units().contains_subscription(live_uuid));

		ds.delete_queries(vec![live_uuid]).await.unwrap();
		assert!(
			!ds.live_units().contains_subscription(live_uuid),
			"delete_queries must evict subscription from LiveUnits"
		);
		assert_eq!(ds.live_units().len(), 0);
	}

	#[tokio::test]
	async fn test_remove_table_evicts_live_units() {
		let (_, ds) = new_ds_no_auth().await.unwrap();
		let (ns, db, tb) = ("test", "test", "person");
		setup_table(&ds, ns, db, tb).await;

		let ses = Session::owner().with_ns(ns).with_db(db).with_rt(true);
		let lid = start_live_query(&ds, &ses, tb).await;
		let PublicValue::Uuid(u) = &lid else {
			panic!("expected uuid");
		};
		let live_uuid = (*u).into_inner();
		assert!(ds.live_units().contains_subscription(live_uuid));

		ds.execute("REMOVE TABLE person", &ses, None).await.unwrap();
		assert!(
			!ds.live_units().contains_subscription(live_uuid),
			"REMOVE TABLE must evict subscription from LiveUnits"
		);
		assert_eq!(ds.live_units().len(), 0);
	}

	#[tokio::test]
	async fn test_unit_compiled_by_an_earlier_write_after_kill_is_not_held() {
		use crate::catalog::providers::{
			DatabaseProvider as _, NamespaceProvider as _, TableProvider as _,
		};

		// Without and then with a schema change after the LIVE query, so the late
		// unit is also keyed at a catalog version no unit was compiled at.
		for define_field in [false, true] {
			let (_, ds) = new_ds_no_auth().await.unwrap();
			let (ns, db, tb) = ("test", "test", "person");
			setup_table(&ds, ns, db, tb).await;
			let ses = Session::owner().with_ns(ns).with_db(db).with_rt(true);
			let lid = start_live_query(&ds, &ses, tb).await;
			if define_field {
				ds.execute(&format!("DEFINE FIELD name ON {tb} TYPE option<string>"), &ses, None)
					.await
					.unwrap();
			}

			// A write whose transaction began while the subscription was registered.
			let txn = Arc::new(ds.transaction(Write).await.unwrap());
			let ns_def = txn.expect_ns_by_name(ns).await.unwrap();
			let db_def = txn.expect_db_by_name(ns, db).await.unwrap();
			let table = surrealdb_strand::TableName::from(tb);
			let lives = txn
				.all_tb_lives(ns_def.namespace_id, db_def.database_id, &table, None)
				.await
				.unwrap();
			assert_eq!(lives.len(), 1);

			kill_live_query(&ds, &ses, &lid).await.unwrap();
			assert_eq!(ds.live_units().len(), 0);

			// The write reaches the subscription only after the KILL has committed.
			let mut ctx = ds.setup_ctx().unwrap();
			ctx.set_transaction(Arc::clone(&txn));
			let ctx = ctx.freeze();
			let units = crate::exec::vm::live::units_for(&ctx, &ns_def, &db_def, &table, &lives)
				.await
				.unwrap();
			txn.cancel().await.unwrap();
			assert!(matches!(&units[..], [Some(_)]), "the write still compiles the unit it reads");
			assert_eq!(
				ds.live_units().len(),
				0,
				"a unit compiled after KILL committed must not be held"
			);
		}
	}
}
