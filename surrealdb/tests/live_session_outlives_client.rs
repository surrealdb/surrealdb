#![allow(clippy::unwrap_used)]
//! A live stream keeps the session it was registered on open, so it still
//! receives notifications after the client that created it is dropped.
use std::time::Duration;

use futures::StreamExt;
use surrealdb::Surreal;
use surrealdb::engine::local::Mem;
use surrealdb::opt::Resource;
use tokio::time::timeout;

#[tokio::test]
async fn live_stream_outlives_the_client_that_created_it() {
	let db = Surreal::new::<Mem>(()).await.unwrap();
	db.use_ns("main").use_db("main").await.unwrap();
	db.query("DEFINE TABLE t;").await.unwrap();
	let id = Resource::from(("t", 1));
	let mut live = db.clone().select(id.clone()).live().await.unwrap();
	db.create(id).await.unwrap();
	let next = timeout(Duration::from_secs(5), live.next()).await.expect("a notification arrives");
	assert!(next.is_some(), "the stream delivers the change");
}

#[tokio::test]
async fn typed_query_stream_outlives_its_response_and_client() {
	use surrealdb::types::Value;
	let db = Surreal::new::<Mem>(()).await.unwrap();
	db.use_ns("main").use_db("main").await.unwrap();
	db.query("DEFINE TABLE t;").await.unwrap();
	let mut response = db.clone().query("LIVE SELECT * FROM t").await.unwrap();
	let mut live = response.stream::<surrealdb::Notification<Value>>(0).unwrap();
	drop(response);
	db.query("CREATE t:1").await.unwrap();
	let next = timeout(Duration::from_secs(5), live.next()).await.expect("a notification arrives");
	assert!(next.is_some(), "the typed stream delivers the change");
}

#[cfg(feature = "kv-mem")]
#[tokio::test]
async fn dropping_the_last_session_handle_still_kills_the_live_query() {
	use surrealdb::types::{RecordId, Value};
	use tokio::time::{Instant, sleep};

	let db = Surreal::new::<Mem>(()).await.unwrap();
	db.use_ns("main").use_db("main").await.unwrap();
	db.query("DEFINE TABLE t;").await.unwrap();
	let observer = db.clone();

	let live = db.select::<Vec<Value>>("t").live().await.unwrap();

	// Confirm the live query is registered before dropping the handles.
	let mut before_res = observer.query("INFO FOR TABLE t").await.unwrap();
	let before_info: Value = before_res.take(0).unwrap();
	assert!(
		matches!(
			&before_info,
			Value::Object(obj)
				if matches!(obj.get("lives"), Some(Value::Object(lives)) if lives.len() == 1)
		),
		"expected 1 registered live query, got {before_info:?}"
	);

	// Make `live` hold the final lease of its session, then drop it.
	drop(db);
	drop(live);

	// Wait for the spawned `KILL` to complete and verify the live query is gone.
	let deadline = Instant::now() + Duration::from_secs(5);
	loop {
		let mut res = observer.query("INFO FOR TABLE t").await.unwrap();
		let info: Value = res.take(0).unwrap();
		let lives_empty = matches!(
			&info,
			Value::Object(obj)
				if matches!(obj.get("lives"), Some(Value::Object(lives)) if lives.is_empty())
		);
		if lives_empty {
			break;
		}
		assert!(
			Instant::now() < deadline,
			"live query remained registered after stream drop: {info:?}"
		);
		sleep(Duration::from_millis(20)).await;
	}

	// Sanity check that `observer` can still write cleanly after the live query was torn down.
	let created: Option<Value> = observer.create(RecordId::new("t", "1")).await.unwrap();
	assert!(created.is_some());
}
