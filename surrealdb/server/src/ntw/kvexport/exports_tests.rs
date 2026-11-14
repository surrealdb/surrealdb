//! Tests of the export jobs: the chunker, the objects an export writes and the
//! reference reader that verifies them, the registry, and the routes.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::extract::Extension;
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use serde_json::{Value, json};
use surrealdb_cnf::ConfigMap;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_core::kvs::copy::{self, KeyRole, KeyspaceVersion};
use surrealdb_kvs::{Key, TransactionType};
use surrealdb_rpc::capabilities::{Capabilities, RouteTarget, Targets};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

use super::jobs::{Jobs, Plan, Shutdown, Spec, Start, State};
use super::object::{
	Export, Failure, MANIFEST_FORMAT, Manifest, Retry, Secrets, Sink, Written, chunk_key,
	manifest_key, shown_destination,
};
use super::tests::{copied, kvexport_allowed, request, seeded, whole_keyspace, write};
use super::{
	AppState, CHANNEL_DEPTH, CHUNK_BYTES, DIGEST_LEN, FORMAT, MAGIC, MAX_CHUNKS,
	MAX_MANIFEST_BYTES, MIN_CHUNK_BYTES, RETAIN_FOR, RETAINED, TAG_END, TAG_FRAME, WIND_DOWN_GRACE,
	decode_hex, encode_hex, exports, frame_len, router_gated, router_with,
};
use crate::ntw::Readiness;
use crate::ntw::client_ip::ClientIp;
use crate::rpc::RpcState;

// --------------------------------------------------
// A destination that lives in memory and can be told to fail or stall
// --------------------------------------------------

#[derive(Default)]
struct MemSink {
	/// Shared with the commits that outlive the write that started them.
	objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
	puts: AtomicUsize,
	/// Fails every first attempt to write a chunk, after the whole body is read.
	fail_first_attempts: AtomicBool,
	attempted: Mutex<HashSet<String>>,
	/// Fails every attempt to write a key that starts with one of these.
	fail_always: Mutex<Vec<String>>,
	/// Never completes a write, and never reads its body.
	hang: AtomicBool,
	/// How long a write waits before it reads each piece of its body, in
	/// milliseconds, as a destination does that takes a body slowly.
	read_millis: AtomicU64,
	/// How many pieces of a body the writes have read.
	pieces_read: AtomicUsize,
	/// The keys whose body ended with an error, which writes nothing.
	abandoned: Mutex<Vec<String>>,
	/// How long a write whose body was read whole takes to commit, in
	/// milliseconds. The commit runs in a task of its own, so it lands whether or
	/// not the write is still awaited, as a request already sent does.
	commit_millis: AtomicU64,
	/// How many writes have begun to commit.
	committing: AtomicUsize,
	/// Fails every write at once, without reading its body.
	refuse_unread: AtomicBool,
	/// Stores every key that starts with one of these and then fails the write,
	/// as a store does whose response is lost after it committed.
	store_then_fail: Mutex<Vec<String>>,
	/// The keys `store_then_fail` stored.
	stored_then_failed: Mutex<Vec<String>>,
	/// Fails every removal of a key that starts with one of these.
	fail_delete: Mutex<Vec<String>>,
	/// The keys a removal was asked for, in order.
	removals: Mutex<Vec<String>>,
	/// How long a removal takes, in milliseconds.
	delete_millis: AtomicU64,
	/// How many removals are under way, and the most there have been at once.
	deleting: AtomicUsize,
	most_deleting: AtomicUsize,
}

impl MemSink {
	fn objects(&self) -> BTreeMap<String, Vec<u8>> {
		self.objects.lock().unwrap_or_else(PoisonError::into_inner).clone()
	}

	fn removals(&self) -> Vec<String> {
		self.removals.lock().unwrap_or_else(PoisonError::into_inner).clone()
	}

	fn abandoned(&self) -> Vec<String> {
		self.abandoned.lock().unwrap_or_else(PoisonError::into_inner).clone()
	}
}

fn starts_with_any(key: &str, prefixes: &Mutex<Vec<String>>) -> bool {
	let prefixes = prefixes.lock().unwrap_or_else(PoisonError::into_inner);
	prefixes.iter().any(|prefix| key.starts_with(prefix.as_str()))
}

#[async_trait]
impl Sink for MemSink {
	async fn put(
		&self,
		key: &str,
		mut body: BoxStream<'static, Result<Bytes, String>>,
	) -> Result<(), String> {
		self.puts.fetch_add(1, Ordering::SeqCst);
		if self.refuse_unread.load(Ordering::SeqCst) {
			return Err("injected: the destination refused the upload unread".to_owned());
		}
		if self.hang.load(Ordering::SeqCst) {
			std::future::pending::<()>().await;
		}
		let mut data = Vec::new();
		loop {
			let millis = self.read_millis.load(Ordering::SeqCst);
			if millis > 0 {
				tokio::time::sleep(Duration::from_millis(millis)).await;
			}
			match body.next().await {
				None => break,
				Some(Ok(piece)) => {
					self.pieces_read.fetch_add(1, Ordering::SeqCst);
					data.extend_from_slice(&piece);
				}
				Some(Err(err)) => {
					self.abandoned
						.lock()
						.unwrap_or_else(PoisonError::into_inner)
						.push(key.to_owned());
					return Err(err);
				}
			}
		}
		let first =
			self.attempted.lock().unwrap_or_else(PoisonError::into_inner).insert(key.to_owned());
		if self.fail_first_attempts.load(Ordering::SeqCst) && first && key.contains("/chunks/") {
			return Err("injected: the destination dropped the upload".to_owned());
		}
		// The guard is scoped, not dropped, so the future holds no lock across an await
		let refused = {
			let always = self.fail_always.lock().unwrap_or_else(PoisonError::into_inner);
			always.iter().any(|prefix| key.starts_with(prefix.as_str()))
		};
		if refused {
			return Err("injected: the destination refused the upload".to_owned());
		}
		let millis = self.commit_millis.load(Ordering::SeqCst);
		if millis > 0 {
			self.committing.fetch_add(1, Ordering::SeqCst);
			let objects = Arc::clone(&self.objects);
			let stored = key.to_owned();
			let commit = tokio::spawn(async move {
				tokio::time::sleep(Duration::from_millis(millis)).await;
				objects.lock().unwrap_or_else(PoisonError::into_inner).insert(stored, data);
			});
			commit.await.map_err(|err| err.to_string())?;
		} else {
			self.objects
				.lock()
				.unwrap_or_else(PoisonError::into_inner)
				.insert(key.to_owned(), data);
		}
		if starts_with_any(key, &self.store_then_fail) {
			self.stored_then_failed
				.lock()
				.unwrap_or_else(PoisonError::into_inner)
				.push(key.to_owned());
			return Err("injected: the response was lost after the object was stored".to_owned());
		}
		Ok(())
	}

	async fn exists(&self, key: &str) -> Result<bool, String> {
		Ok(self.objects.lock().unwrap_or_else(PoisonError::into_inner).contains_key(key))
	}

	async fn delete(&self, key: &str) -> Result<(), String> {
		self.removals.lock().unwrap_or_else(PoisonError::into_inner).push(key.to_owned());
		let under_way = self.deleting.fetch_add(1, Ordering::SeqCst) + 1;
		self.most_deleting.fetch_max(under_way, Ordering::SeqCst);
		let millis = self.delete_millis.load(Ordering::SeqCst);
		if millis > 0 {
			tokio::time::sleep(Duration::from_millis(millis)).await;
		}
		self.deleting.fetch_sub(1, Ordering::SeqCst);
		if starts_with_any(key, &self.fail_delete) {
			return Err("injected: the destination refused the removal".to_owned());
		}
		self.objects.lock().unwrap_or_else(PoisonError::into_inner).remove(key);
		Ok(())
	}
}

fn quick_retry() -> Retry {
	Retry {
		attempts: 3,
		base: Duration::from_millis(1),
		cap: Duration::from_millis(2),
	}
}

/// Exports the snapshot `ds` holds now to `sink`, as the job does, and returns the
/// result with the chunk keys the export recorded.
async fn export_to(
	ds: &Datastore,
	sink: &dyn Sink,
	id: &str,
	chunk_bytes: usize,
) -> (Result<String, Failure>, Vec<String>) {
	let tx = ds.transaction(TransactionType::Read).await.unwrap();
	let outcome = export_in(&tx, sink, id, chunk_bytes).await;
	tx.cancel().await.unwrap();
	outcome
}

async fn export_in(
	tx: &surrealdb_datastore::Transaction,
	sink: &dyn Sink,
	id: &str,
	chunk_bytes: usize,
) -> (Result<String, Failure>, Vec<String>) {
	export_capped(tx, sink, id, chunk_bytes, MAX_CHUNKS).await
}

/// As [`export_in`], for an export that may write at most `max_chunks` chunks.
async fn export_capped(
	tx: &surrealdb_datastore::Transaction,
	sink: &dyn Sink,
	id: &str,
	chunk_bytes: usize,
	max_chunks: usize,
) -> (Result<String, Failure>, Vec<String>) {
	export_bounded(tx, sink, id, chunk_bytes, max_chunks, MAX_MANIFEST_BYTES).await
}

/// As [`export_capped`], for an export whose chunk records may take at most
/// `max_manifest_bytes` serialised.
async fn export_bounded(
	tx: &surrealdb_datastore::Transaction,
	sink: &dyn Sink,
	id: &str,
	chunk_bytes: usize,
	max_chunks: usize,
	max_manifest_bytes: usize,
) -> (Result<String, Failure>, Vec<String>) {
	let written = Written::default();
	let stop = CancellationToken::new();
	let export = Export {
		id,
		chunk_bytes,
		sink,
		retry: quick_retry(),
		max_chunks,
		max_manifest_bytes,
		stop: &stop,
		fail_read_after_pieces: None,
	};
	let result = export.run(tx, &written, &|_| {}).await;
	(result, written.keys(id))
}

// --------------------------------------------------
// A reference reader of the objects, as the format documents it
// --------------------------------------------------

struct Verified {
	frames: Vec<(Vec<u8>, Vec<u8>)>,
	version_value: Option<Vec<u8>>,
	total_digest: String,
	stream_header: Vec<u8>,
	chunks: usize,
}

fn read_len(input: &[u8]) -> Result<(&[u8], &[u8])> {
	let (len, rest) = input.split_first_chunk::<4>().context("a length is truncated")?;
	let len = u32::from_le_bytes(*len) as usize;
	ensure!(rest.len() >= len, "a field is truncated");
	Ok(rest.split_at(len))
}

/// Accepts an export only if every rule of the documented verification holds.
fn verify(objects: &BTreeMap<String, Vec<u8>>, id: &str) -> Result<Verified> {
	verify_as(objects, id, true)
}

/// As [`verify`], for an importer that does not require a keyspace it can start from.
fn verify_as(
	objects: &BTreeMap<String, Vec<u8>>,
	id: &str,
	require_version: bool,
) -> Result<Verified> {
	let manifest = objects.get(&manifest_key(id)).context("the export has no manifest")?;
	let manifest: Manifest = serde_json::from_slice(manifest)?;
	ensure!(manifest.format == 1, "unknown manifest format");
	ensure!(manifest.export_id == id, "the manifest is for another export");
	if require_version {
		manifest.keyspace_version.check()?;
	}
	let header = decode_hex(&manifest.stream_header)?;
	ensure!(
		serde_json::from_slice::<KeyspaceVersion>(&header)? == manifest.keyspace_version,
		"the stream header is not the keyspace version"
	);

	let mut total = blake3::Hasher::new();
	total.update(MAGIC);
	total.update(&[FORMAT]);
	total.update(&u32::try_from(header.len())?.to_le_bytes());
	total.update(&header);

	let mut frames = Vec::new();
	let mut before: Option<Vec<u8>> = None;
	let (mut total_frames, mut total_bytes) = (0u64, 0u64);
	for (index, chunk) in manifest.chunks.iter().enumerate() {
		ensure!(chunk.name == format!("chunks/{index:08}"), "chunk {index} is misnamed");
		let object = objects
			.get(&format!("/{id}/{}", chunk.name))
			.with_context(|| format!("chunk {index} is missing"))?;
		ensure!(object.len() as u64 == chunk.bytes, "chunk {index} has the wrong size");
		ensure!(object.len() > DIGEST_LEN, "chunk {index} is shorter than its trailer");
		let (body, trailer) = object.split_at(object.len() - DIGEST_LEN - 1);
		ensure!(trailer[0] == TAG_END, "chunk {index} does not end with the end tag");
		ensure!(
			blake3::hash(body).as_bytes() == &trailer[1..],
			"chunk {index} does not match its digest"
		);
		ensure!(
			encode_hex(&trailer[1..]) == chunk.blake3,
			"chunk {index}: manifest digest differs"
		);

		let mut rest = body;
		let mut count = 0u64;
		let mut last: Option<Vec<u8>> = None;
		while let Some((&tag, next)) = rest.split_first() {
			ensure!(tag == TAG_FRAME, "chunk {index}: a frame does not open with its tag");
			let (key, next) = read_len(next)?;
			let (value, next) = read_len(next)?;
			rest = next;
			let floor = last.as_ref().or(before.as_ref());
			ensure!(
				floor.is_none_or(|floor| key > floor.as_slice()),
				"chunk {index}: keys not ascending"
			);
			ensure!(
				copy::key_role(key) == KeyRole::Data && key < [0xffu8].as_slice(),
				"chunk {index}: a key that is not data"
			);
			if count == 0 {
				ensure!(encode_hex(key) == chunk.first_key, "chunk {index}: first key differs");
			}
			last = Some(key.to_vec());
			frames.push((key.to_vec(), value.to_vec()));
			count += 1;
		}
		ensure!(count == chunk.frames, "chunk {index} holds {count} frames, not {}", chunk.frames);
		let last = last.context("a chunk holds no frames")?;
		ensure!(encode_hex(&last) == chunk.last_key, "chunk {index}: last key differs");
		before = Some(last);
		total.update(body);
		total_frames += count;
		total_bytes += object.len() as u64;
	}
	ensure!(total_frames == manifest.total_frames, "total_frames differs");
	ensure!(total_bytes == manifest.total_bytes, "total_bytes differs");
	let version_value = manifest.version_key_value.as_deref().map(decode_hex).transpose()?;
	if let Some(value) = &version_value {
		total.update(&[TAG_FRAME]);
		total.update(&u32::try_from(copy::VERSION_KEY.len())?.to_le_bytes());
		total.update(copy::VERSION_KEY);
		total.update(&u32::try_from(value.len())?.to_le_bytes());
		total.update(value);
	}
	total.update(&[TAG_END]);
	let digest = encode_hex(total.finalize().as_bytes());
	ensure!(digest == manifest.total_digest, "total_digest differs");
	Ok(Verified {
		frames,
		version_value,
		total_digest: digest,
		stream_header: header,
		chunks: manifest.chunks.len(),
	})
}

/// The digest and the header a stream of `ds` closes and opens with.
async fn stream_digest(ds: &Datastore) -> Result<(String, Vec<u8>)> {
	let body = request(ds, None, false).await?.context("the datastore keeps history")?;
	let (framed, digest) = body.split_at(body.len() - DIGEST_LEN);
	let (len, rest) = framed[MAGIC.len() + 1..].split_first_chunk::<4>().unwrap();
	let len = u32::from_le_bytes(*len) as usize;
	Ok((encode_hex(digest), rest[..len].to_vec()))
}

/// The keyspace as an importer would write it: the chunks' frames, then the
/// version key.
fn reconstructed(verified: &Verified) -> Vec<(Vec<u8>, Vec<u8>)> {
	let mut frames = verified.frames.clone();
	frames.extend(verified.version_value.clone().map(|value| (copy::VERSION_KEY.to_vec(), value)));
	frames
}

// --------------------------------------------------
// The chunker
// --------------------------------------------------

/// The greedy cut of `sizes` the rule describes, written without the sink: the
/// sizes of the chunks, each the number of frames it holds.
fn expected_cut(sizes: &[usize], target: usize) -> Vec<usize> {
	let mut cuts = Vec::new();
	let (mut frames, mut bytes) = (0usize, 0usize);
	for &size in sizes {
		if frames > 0 && size >= target {
			cuts.push(frames);
			frames = 0;
			bytes = 0;
		}
		frames += 1;
		bytes += size;
		if bytes >= target {
			cuts.push(frames);
			frames = 0;
			bytes = 0;
		}
	}
	if frames > 0 {
		cuts.push(frames);
	}
	cuts
}

/// A datastore of rows of the given value sizes, in key order after the catalog.
async fn rows_of(sizes: &[usize]) -> Result<Arc<Datastore>> {
	let ds = seeded().await?;
	let tx = ds.transaction(TransactionType::Write).await?;
	for (n, size) in sizes.iter().enumerate() {
		tx.set(Key::from(format!("/zz-row-{n:05}").into_bytes()), vec![b'v'; *size]).await?;
	}
	tx.commit().await?;
	Ok(ds)
}

#[tokio::test]
async fn a_chunk_closes_at_the_first_frame_boundary_at_or_after_the_target() -> Result<()> {
	let ds = rows_of(&[100; 30]).await?;
	let keyspace = copied(whole_keyspace(&ds).await?);
	let (data, _) = keyspace.split_at(keyspace.len() - 1);
	let sizes: Vec<usize> = data.iter().map(|(k, v)| frame_len(k, v)).collect();
	for target in [150, 400, 1000, 4096, 100_000] {
		let sink = MemSink::default();
		let (result, _) = export_to(&ds, &sink, "e", target).await;
		result.map_err(|f| anyhow::anyhow!(f.message()))?;
		let verified = verify(&sink.objects(), "e")?;
		assert_eq!(verified.frames.len(), data.len());
		let manifest: Manifest = serde_json::from_slice(&sink.objects()[&manifest_key("e")])?;
		let cut: Vec<u64> = manifest.chunks.iter().map(|chunk| chunk.frames).collect();
		let expected: Vec<u64> =
			expected_cut(&sizes, target).into_iter().map(|n| n as u64).collect();
		assert_eq!(cut, expected, "target {target}");
		// Every chunk but the last is at least the target, and a chunk that is more
		// than one frame is under the target by less than one frame
		let mut at = 0;
		for (n, chunk) in manifest.chunks.iter().enumerate() {
			let frames = chunk.frames as usize;
			let bytes: usize = sizes[at..at + frames].iter().sum();
			at += frames;
			if n + 1 < manifest.chunks.len() {
				// A chunk is short of the target only when the frame after it is itself at
				// least the target, and so stands alone
				assert!(
					bytes >= target || sizes[at] >= target,
					"chunk {n} closed early at {bytes} of {target}"
				);
			}
			if frames > 1 {
				let without_last = bytes - sizes[at - 1];
				assert!(without_last < target, "chunk {n} stayed open past the target");
			}
		}
	}
	Ok(())
}

#[tokio::test]
async fn a_frame_at_least_the_target_stands_alone() -> Result<()> {
	// Small rows around a row far larger than the target
	let mut sizes = vec![50; 10];
	sizes.insert(5, 5000);
	let ds = rows_of(&sizes).await?;
	let sink = MemSink::default();
	let (result, _) = export_to(&ds, &sink, "e", 1024).await;
	result.map_err(|f| anyhow::anyhow!(f.message()))?;
	verify(&sink.objects(), "e")?;
	let manifest: Manifest = serde_json::from_slice(&sink.objects()[&manifest_key("e")])?;
	let big: Vec<_> = manifest
		.chunks
		.iter()
		.filter(|chunk| chunk.bytes > 5000 && chunk.bytes < 6000)
		.map(|chunk| chunk.frames)
		.collect();
	assert_eq!(big, [1], "the large frame shares its chunk");
	// The 1 MiB value the seed holds is not split either
	let largest = manifest.chunks.iter().map(|chunk| chunk.bytes).max().unwrap();
	assert!(largest > CHUNK_BYTES as u64, "the seed's large value was split");
	Ok(())
}

#[tokio::test]
async fn the_number_of_chunks_follows_the_chunk_size() -> Result<()> {
	let ds = rows_of(&[2000; 200]).await?;
	let mut counts = Vec::new();
	for target in [8 * 1024, 32 * 1024, 128 * 1024, 512 * 1024] {
		let sink = MemSink::default();
		let (result, _) = export_to(&ds, &sink, "e", target).await;
		result.map_err(|f| anyhow::anyhow!(f.message()))?;
		let verified = verify(&sink.objects(), "e")?;
		counts.push(verified.chunks);
	}
	assert!(counts.windows(2).all(|pair| pair[0] > pair[1]), "chunks per size: {counts:?}");
	Ok(())
}

// --------------------------------------------------
// The objects an export writes
// --------------------------------------------------

#[tokio::test]
async fn an_export_carries_the_keyspace_and_ends_with_the_streams_digest() -> Result<()> {
	let ds = rows_of(&[10_000; 60]).await?;
	let keyspace = whole_keyspace(&ds).await?;
	let sink = MemSink::default();
	let (result, written) = export_to(&ds, &sink, "e", 64 * 1024).await;
	assert_eq!(result.map_err(|f| anyhow::anyhow!(f.message()))?, manifest_key("e"));
	let objects = sink.objects();
	let verified = verify(&objects, "e")?;
	assert!(verified.chunks > 3, "the export came in {} chunks", verified.chunks);

	// The chunks and the version key are the keyspace a copy carries
	assert_eq!(reconstructed(&verified), copied(keyspace));
	assert!(verified.frames.iter().all(|(key, _)| key != copy::VERSION_KEY));
	assert!(verified.frames.iter().all(|(key, _)| key != copy::BOOTSTRAP_KEY));

	// The digest is the one the stream route closes with, over the same header
	let (digest, header) = stream_digest(&ds).await?;
	assert_eq!(verified.total_digest, digest);
	assert_eq!(verified.stream_header, header);

	// Nothing but the chunks and the manifest was written, every chunk was
	// recorded before it was attempted, and the manifest was recorded last
	let mut names: Vec<String> = objects.keys().cloned().collect();
	names.sort();
	let mut expected: Vec<String> = (0..verified.chunks)
		.map(|n| chunk_key("e", u32::try_from(n).unwrap()))
		.chain([manifest_key("e")])
		.collect();
	expected.sort();
	assert_eq!(names, expected);
	// What was recorded is exactly what was written, in order: no chunk was
	// attempted that would have held nothing
	let in_order: Vec<String> = (0..verified.chunks)
		.map(|n| chunk_key("e", u32::try_from(n).unwrap()))
		.chain([manifest_key("e")])
		.collect();
	assert_eq!(written, in_order);
	assert_eq!(sink.puts.load(Ordering::SeqCst), verified.chunks + 1);
	Ok(())
}

#[tokio::test]
async fn a_last_chunk_that_closes_on_the_last_key_is_followed_by_no_attempt() -> Result<()> {
	// Every row is one frame of at least the chunk size, so every chunk closes, the
	// last one on the last key
	let ds = rows_of(&[70_000; 5]).await?;
	let sink = MemSink::default();
	let (result, written) = export_to(&ds, &sink, "e", 64 * 1024).await;
	result.map_err(|f| anyhow::anyhow!(f.message()))?;
	let verified = verify(&sink.objects(), "e")?;
	assert!(verified.chunks >= 5, "the export came in {} chunks", verified.chunks);
	assert_eq!(written.len(), verified.chunks + 1, "{written:?}");
	assert_eq!(sink.puts.load(Ordering::SeqCst), verified.chunks + 1);
	Ok(())
}

#[tokio::test]
async fn an_empty_keyspace_exports_a_manifest_and_no_chunks() -> Result<()> {
	let ds = Datastore::builder().without_startup_transactions().build_with_path("memory").await?;
	let sink = MemSink::default();
	let (result, written) = export_to(&ds, &sink, "e", 1024).await;
	result.map_err(|f| anyhow::anyhow!(f.message()))?;
	let objects = sink.objects();
	assert_eq!(objects.keys().collect::<Vec<_>>(), [&manifest_key("e")]);
	// No chunk was attempted, so no upload was opened for one
	assert_eq!(written, [manifest_key("e")]);
	assert_eq!(sink.puts.load(Ordering::SeqCst), 1);
	let verified = verify_as(&objects, "e", false)?;
	assert!(verified.frames.is_empty() && verified.version_value.is_none());
	assert_eq!(verified.total_digest, stream_digest(&ds).await?.0);
	Ok(())
}

#[tokio::test]
async fn the_export_is_one_snapshot_whatever_commits_while_it_runs() -> Result<()> {
	let ds = rows_of(&[10_000; 60]).await?;
	let expected = copied(whole_keyspace(&ds).await?);
	let (digest, _) = stream_digest(&ds).await?;
	let tx = ds.transaction(TransactionType::Read).await?;
	write(
		&ds,
		&[
			(b"/zz-late", b"late".to_vec()),
			(b"/!usviewer", b"overwritten".to_vec()),
			(copy::VERSION_KEY, vec![0, 9]),
		],
	)
	.await?;
	// Every chunk's first attempt fails after its body is read, so each chunk is
	// read twice, both times after the writes
	let sink = MemSink::default();
	sink.fail_first_attempts.store(true, Ordering::SeqCst);
	let (result, _) = export_in(&tx, &sink, "e", 64 * 1024).await;
	tx.cancel().await?;
	result.map_err(|f| anyhow::anyhow!(f.message()))?;
	let verified = verify(&sink.objects(), "e")?;
	assert_eq!(reconstructed(&verified), expected);
	assert_eq!(verified.total_digest, digest, "the retried chunks were not the first attempt's");
	let chunks = verified.chunks;
	// Each chunk was put twice and the manifest once
	let puts = sink.puts.load(Ordering::SeqCst);
	assert_eq!(puts, 2 * chunks + 1, "{puts} puts for {chunks} chunks");
	Ok(())
}

#[tokio::test]
async fn an_upload_that_never_succeeds_fails_the_export_without_a_manifest() -> Result<()> {
	let ds = seeded().await?;
	let sink = MemSink::default();
	sink.fail_always.lock().unwrap().push("/e/chunks/00000001".to_owned());
	let (result, written) = export_to(&ds, &sink, "e", 64 * 1024).await;
	let failure = result.unwrap_err();
	assert!(
		matches!(
			&failure,
			Failure::Destination {
				attempts: 3,
				..
			}
		),
		"unexpected failure {failure:?}"
	);
	let message = failure.message();
	assert!(message.contains("chunk 00000001"), "{message}");
	assert!(!message.contains("injected"), "the destination's text reached the message: {message}");
	assert!(!sink.objects().contains_key(&manifest_key("e")));
	assert_eq!(written, [chunk_key("e", 0), chunk_key("e", 1)]);
	Ok(())
}

#[tokio::test]
async fn an_upload_that_fails_without_reading_does_not_stall_the_export() -> Result<()> {
	// One chunk of many times what the channel and the send buffer hold, so the
	// producer would wait forever on a send if the end of the upload went unnoticed
	let ds = rows_of(&[100_000; 100]).await?;
	let sink = MemSink::default();
	sink.refuse_unread.store(true, Ordering::SeqCst);
	let (result, written) =
		tokio::time::timeout(Duration::from_secs(20), export_to(&ds, &sink, "e", 64 << 20))
			.await
			.context("the export stalled behind an upload that had ended")?;
	let failure = result.unwrap_err();
	assert!(
		matches!(
			&failure,
			Failure::Destination {
				attempts: 3,
				..
			}
		),
		"unexpected failure {failure:?}"
	);
	assert_eq!(sink.puts.load(Ordering::SeqCst), 3);
	assert_eq!(written, [chunk_key("e", 0)]);
	assert!(sink.objects().is_empty());
	Ok(())
}

#[tokio::test]
async fn a_source_that_fails_behind_a_stalled_upload_ends_the_export_at_once() -> Result<()> {
	// One chunk of many pieces, an upload that never reads its body, so the channel
	// fills, and a read that fails once it has: nothing waits on the upload to fail
	let ds = rows_of(&[100_000; 100]).await?;
	let sink = MemSink::default();
	sink.hang.store(true, Ordering::SeqCst);
	let tx = ds.transaction(TransactionType::Read).await?;
	let stop = CancellationToken::new();
	let export = Export {
		id: "e",
		chunk_bytes: 64 << 20,
		sink: &sink,
		retry: quick_retry(),
		max_chunks: MAX_CHUNKS,
		max_manifest_bytes: MAX_MANIFEST_BYTES,
		stop: &stop,
		fail_read_after_pieces: Some(CHANNEL_DEPTH as u64),
	};
	let written = Written::default();
	let result = tokio::time::timeout(Duration::from_secs(20), export.run(&tx, &written, &|_| {}))
		.await
		.context("the export waited on a stalled upload after its source failed")?;
	tx.cancel().await?;
	let failure = result.unwrap_err();
	assert!(
		matches!(&failure, Failure::Source(err) if err.to_string().contains("injected")),
		"unexpected failure {failure:?}"
	);
	// One attempt: a source that fails is not retried
	assert_eq!(sink.puts.load(Ordering::SeqCst), 1);
	assert!(sink.objects().is_empty());
	Ok(())
}

#[tokio::test]
async fn a_source_that_fails_mid_chunk_ends_the_upload_before_the_export_fails() -> Result<()> {
	// One chunk of many pieces, an upload that reads its body, and a read that fails
	// part way: the upload sees its body end with an error, and so abandons the
	// object, before the export reports the failure
	let ds = rows_of(&[100_000; 100]).await?;
	let sink = MemSink::default();
	let tx = ds.transaction(TransactionType::Read).await?;
	let stop = CancellationToken::new();
	let export = Export {
		id: "e",
		chunk_bytes: 64 << 20,
		sink: &sink,
		retry: quick_retry(),
		max_chunks: MAX_CHUNKS,
		max_manifest_bytes: MAX_MANIFEST_BYTES,
		stop: &stop,
		fail_read_after_pieces: Some(2),
	};
	let written = Written::default();
	let result = export.run(&tx, &written, &|_| {}).await;
	tx.cancel().await?;
	let failure = result.unwrap_err();
	assert!(
		matches!(&failure, Failure::Source(err) if err.to_string().contains("injected")),
		"unexpected failure {failure:?}"
	);
	assert_eq!(sink.abandoned(), [chunk_key("e", 0)], "the upload did not see the body's error");
	assert_eq!(sink.puts.load(Ordering::SeqCst), 1);
	assert!(sink.objects().is_empty());
	Ok(())
}

#[tokio::test]
async fn an_export_with_more_chunks_than_the_cap_fails_with_a_clear_message() -> Result<()> {
	let ds = rows_of(&[10_000; 60]).await?;
	let sink = MemSink::default();
	let (result, _) = export_to(&ds, &sink, "whole", 64 * 1024).await;
	result.map_err(|f| anyhow::anyhow!(f.message()))?;
	let chunks = verify(&sink.objects(), "whole")?.chunks;
	assert!(chunks > 3, "the export came in {chunks} chunks");

	// A cap below what the keyspace needs ends the export before a chunk beyond it
	// is written, with a message that says what to change
	let sink = MemSink::default();
	let tx = ds.transaction(TransactionType::Read).await?;
	let (result, written) = export_capped(&tx, &sink, "e", 64 * 1024, 2).await;
	let failure = result.unwrap_err();
	assert!(
		matches!(
			&failure,
			Failure::TooManyChunks {
				limit: 2
			}
		),
		"unexpected failure {failure:?}"
	);
	let message = failure.message();
	assert!(message.contains("more than 2 chunks") && message.contains("chunk_bytes"), "{message}");
	assert_eq!(written, [chunk_key("e", 0), chunk_key("e", 1)]);
	assert!(!sink.objects().contains_key(&manifest_key("e")));

	// A cap of exactly what it needs is not exceeded, and one fewer is
	let sink = MemSink::default();
	let (result, _) = export_capped(&tx, &sink, "e", 64 * 1024, chunks).await;
	result.map_err(|f| anyhow::anyhow!(f.message()))?;
	assert_eq!(verify(&sink.objects(), "e")?.chunks, chunks);
	let sink = MemSink::default();
	let (result, _) = export_capped(&tx, &sink, "e", 64 * 1024, chunks - 1).await;
	assert!(matches!(result, Err(Failure::TooManyChunks { .. })));
	tx.cancel().await?;
	Ok(())
}

#[tokio::test]
async fn chunk_records_that_outgrow_their_bound_fail_the_export_with_a_clear_message() -> Result<()>
{
	// Wide keys: each record holds two of them in hex, so a few chunks of them take
	// more bytes than many chunks of short keys
	let ds = seeded().await?;
	let tx = ds.transaction(TransactionType::Write).await?;
	for n in 0..20u8 {
		let mut key = format!("/zz-wide-{n:03}-").into_bytes();
		key.resize(8 * 1024, b'k');
		tx.set(Key::from(key), vec![b'v'; 60_000]).await?;
	}
	tx.commit().await?;
	let tx = ds.transaction(TransactionType::Read).await?;

	// The whole export, and what its records take
	let sink = MemSink::default();
	let (result, _) = export_in(&tx, &sink, "whole", 64 * 1024).await;
	result.map_err(|f| anyhow::anyhow!(f.message()))?;
	let body = &sink.objects()[&manifest_key("whole")];
	assert!(!body.contains(&b'\n'), "the manifest is not compact JSON");
	let manifest: Manifest = serde_json::from_slice(body)?;
	let needed: usize = manifest
		.chunks
		.iter()
		.map(|record| serde_json::to_vec(record).map(|bytes| bytes.len()))
		.sum::<Result<_, _>>()?;
	assert!(needed > 20 * 2 * 2 * 8 * 1024, "the records take {needed} bytes");

	// A bound of exactly what the records take is not exceeded, and one byte fewer is,
	// before the manifest is written
	let sink = MemSink::default();
	let (result, _) = export_bounded(&tx, &sink, "e", 64 * 1024, MAX_CHUNKS, needed).await;
	result.map_err(|f| anyhow::anyhow!(f.message()))?;
	let sink = MemSink::default();
	let (result, written) =
		export_bounded(&tx, &sink, "e", 64 * 1024, MAX_CHUNKS, needed - 1).await;
	let failure = result.unwrap_err();
	assert!(
		matches!(
			&failure,
			Failure::ManifestTooLarge {
				limit
			} if *limit == needed - 1
		),
		"unexpected failure {failure:?}"
	);
	let message = failure.message();
	assert!(message.contains("chunk records") && message.contains("chunk_bytes"), "{message}");
	assert!(!written.contains(&manifest_key("e")));
	assert!(!sink.objects().contains_key(&manifest_key("e")));
	tx.cancel().await?;
	Ok(())
}

#[tokio::test]
async fn an_id_with_a_manifest_already_at_the_destination_is_refused_before_any_write() -> Result<()>
{
	let ds = seeded().await?;
	let sink = MemSink::default();
	sink.objects.lock().unwrap().insert(manifest_key("e"), b"{}".to_vec());
	let (result, written) = export_to(&ds, &sink, "e", 64 * 1024).await;
	assert!(matches!(result, Err(Failure::Exists)));
	assert!(written.is_empty());
	assert_eq!(sink.objects().len(), 1);
	Ok(())
}

#[tokio::test]
async fn a_damaged_export_is_refused_by_the_reference_reader() -> Result<()> {
	let ds = rows_of(&[10_000; 60]).await?;
	let sink = MemSink::default();
	let (result, _) = export_to(&ds, &sink, "e", 64 * 1024).await;
	result.map_err(|f| anyhow::anyhow!(f.message()))?;
	let good = sink.objects();
	verify(&good, "e")?;
	let chunk = chunk_key("e", 1);

	// A changed byte in a chunk's frames, and in its trailer
	for at in [0, 20, good[&chunk].len() - 40, good[&chunk].len() - 1] {
		let mut bad = good.clone();
		bad.get_mut(&chunk).unwrap()[at] ^= 0x01;
		assert!(verify(&bad, "e").is_err(), "a chunk with byte {at} changed verified");
	}
	// A chunk that is cut short, one that is missing, and one swapped for another
	let mut bad = good.clone();
	bad.get_mut(&chunk).unwrap().pop();
	assert!(verify(&bad, "e").is_err());
	let mut bad = good.clone();
	bad.remove(&chunk);
	assert!(verify(&bad, "e").is_err());
	let mut bad = good.clone();
	let other = good[&chunk_key("e", 2)].clone();
	bad.insert(chunk.clone(), other);
	assert!(verify(&bad, "e").is_err());
	// A manifest that disagrees with its chunks, or is for another export
	let mut manifest: Value = serde_json::from_slice(&good[&manifest_key("e")])?;
	manifest["total_digest"] = json!("00".repeat(32));
	let mut bad = good.clone();
	bad.insert(manifest_key("e"), serde_json::to_vec(&manifest)?);
	assert!(verify(&bad, "e").is_err());
	let mut manifest: Value = serde_json::from_slice(&good[&manifest_key("e")])?;
	manifest["chunks"][1]["frames"] = json!(manifest["chunks"][1]["frames"].as_u64().unwrap() + 1);
	let mut bad = good.clone();
	bad.insert(manifest_key("e"), serde_json::to_vec(&manifest)?);
	assert!(verify(&bad, "e").is_err());
	let mut manifest: Value = serde_json::from_slice(&good[&manifest_key("e")])?;
	manifest["export_id"] = json!("other");
	let mut bad = good;
	bad.insert(manifest_key("e"), serde_json::to_vec(&manifest)?);
	assert!(verify(&bad, "e").is_err());
	assert_eq!(MANIFEST_FORMAT, 1);
	Ok(())
}

#[test]
fn secrets_in_a_destination_are_scrubbed_from_every_message() {
	let url = "s3+http://AKIAEXAMPLE:p%40ss%2Bword@minio:9000/bucket?region=eu&secret_key=s3cr3t%2Fkey&\
	           prefix=p&session_token=tok123";
	let secrets = Secrets::from_url(url);
	let text =
		"failed: AKIAEXAMPLE p@ss+word p%40ss%2Bword s3cr3t/key s3cr3t%2Fkey tok123 but eu stays";
	let scrubbed = secrets.scrub(text);
	for secret in
		["AKIAEXAMPLE", "p@ss+word", "p%40ss%2Bword", "s3cr3t/key", "s3cr3t%2Fkey", "tok123"]
	{
		assert!(!scrubbed.contains(secret), "{secret} survived in {scrubbed}");
	}
	assert!(scrubbed.contains("but eu stays"));
	let shown = shown_destination(url);
	assert!(!shown.contains("p%40ss") && !shown.contains("s3cr3t") && !shown.contains("tok123"));
	assert!(
		Secrets::from_url("s3:/bucket?region=eu&prefix=p").scrub("eu p bucket") == "eu p bucket"
	);
}

#[test]
fn a_destination_is_shown_without_credentials_in_any_spelling() {
	// What each destination shows, as the whole text
	for (url, shown) in [
		(
			"s3+http://AKIAEXAMPLE:p%40ssword@minio.internal:9000/exports/data?region=eu-west-1&\
			 prefix=copies&secret_key=actual-secret#fragment-secret",
			"s3+http://[REDACTED]@minio.internal:9000/exports/data?region=eu-west-1&prefix=copies&\
			 [REDACTED]",
		),
		("s3:/bucket?region=eu&anonymous", "s3:/bucket?region=eu&anonymous"),
		("s3://s3.amazonaws.com/bucket", "s3://s3.amazonaws.com/bucket"),
		("file:///var/exports", "file:///var/exports"),
		// A name is compared as a backend reads it: decoded, and in its own case, so a
		// name in another case is a setting no backend applies, and is hidden
		(
			"s3://host/bucket?Region=eu&PREFIX=p&Anonymous=true&use%5Femulator=true&reg%69on=eu",
			"s3://host/bucket?[REDACTED]&[REDACTED]&[REDACTED]&use%5Femulator=true&reg%69on=eu",
		),
		("s3:/bucket?PREFIX=copies", "s3:/bucket?[REDACTED]"),
		// A parameter nobody listed is hidden whole, name and value, since a credential can
		// be written as a name
		(
			"file:///var/exports?lowercase_paths=true&token",
			"file:///var/exports?lowercase_paths=true&[REDACTED]",
		),
		("s3:/bucket?topsecret-token", "s3:/bucket?[REDACTED]"),
		("s3:/bucket?region=eu&secret_key=x", "s3:/bucket?region=eu&[REDACTED]"),
		// Not a URL: nothing is known about it, so nothing is shown
		("not a url, even with ?secret_key=x", "[REDACTED]"),
		("memory", "[REDACTED]"),
		// The authority ends at the first `/`, as a backend reads it, so an `@` in the path is
		// the path's and the userinfo is only what the authority holds
		(
			"s3://AKIAEXAMPLE:SuperSecret@minio.internal:9000/exports/team@org",
			"s3://[REDACTED]@minio.internal:9000/exports/team@org",
		),
		(
			"s3://AKIAEXAMPLE@minio.internal/exports/team@org",
			"s3://[REDACTED]@minio.internal/exports/team@org",
		),
		("file:///var/exports/team@org", "file:///var/exports/team@org"),
		("s3:/bucket/team@org", "s3:/bucket/team@org"),
		// A secret that holds a `/`, or follows a forgotten `//`, leaves a URL no backend can
		// read: nothing is known about it, so nothing is shown
		("s3://AKIAEXAMPLE:wJalr/XUtn@host/bucket", "[REDACTED]"),
		("s3:AKIAEXAMPLE:secret@host/bucket", "[REDACTED]"),
		("s3://AKIAEXAMPLE:pa?ss@host/bucket", "[REDACTED]"),
		("s3://minio.internal:9000/bucket", "s3://minio.internal:9000/bucket"),
		// A second `:` outside the brackets of an IPv6 host is a password's, so the whole is
		// hidden
		("s3://access:secret:9000/bucket", "[REDACTED]"),
		("s3://[2001:db8::1]/bucket", "s3://[2001:db8::1]/bucket"),
		// What the brackets hold must be an IPv6 address, or it may be a credential
		("s3://[AKIA:secret]/bucket", "[REDACTED]"),
		("s3://[AKIAEXAMPLE]:9000/bucket", "[REDACTED]"),
		("s3://[]/bucket", "[REDACTED]"),
		// A host holds letters, digits, `-`, `.` and `_` and nothing else
		("s3://access-secret|more/bucket", "[REDACTED]"),
		("s3://AKIA!EXAMPLE:9000/bucket", "[REDACTED]"),
		("s3://my_host-1.example.com:9000/bucket", "s3://my_host-1.example.com:9000/bucket"),
		// A backend reads a numeric port and a path, so that is what is shown
		("s3://KEY:123/abc@host/b", "s3://KEY:123/abc@host/b"),
		("s3+http://[::1]:9000/bucket?region=eu", "s3+http://[::1]:9000/bucket?region=eu"),
	] {
		assert_eq!(shown_destination(url), shown, "{url}");
	}

	// What must not appear, whatever the spelling, and what must survive
	for (url, hidden, kept) in [
		(
			"s3+http://AKIAEXAMPLE:p%40ssword@minio:9000/bucket?region=eu&secret_key=a-secret",
			&["AKIAEXAMPLE", "p%40ssword", "p@ssword", "a-secret"][..],
			&["s3+http://", "minio:9000", "/bucket", "region=eu"][..],
		),
		(
			"s3://s3.amazonaws.com/my-bucket?s%65cret_%6bey=actual-secret&access%5Fkey=AKIA123&\
			 X%2DAmz%2DSignature=sig-value&Session_Token=tok-xyz&prefix=data",
			&[
				"actual-secret",
				"AKIA123",
				"sig-value",
				"tok-xyz",
				"s%65cret_%6bey",
				"access%5Fkey",
				"Signature",
				"Session_Token",
			][..],
			&[
				"s3://s3.amazonaws.com/my-bucket?[REDACTED]&[REDACTED]&[REDACTED]&[REDACTED]&prefix=data",
			][..],
		),
		(
			"gs://my-bucket/prefix?service_account=/etc/key.json&service_account_key=%7B%22k%22%7D&\
			 region=eu",
			&["/etc/key.json", "%7B%22k%22%7D", "service_account"][..],
			&["gs://my-bucket/prefix?[REDACTED]&[REDACTED]&region=eu"][..],
		),
		(
			"azure://acct/container?sas_token=sv%3D2022&unknown_setting=hide-me&prefix=data&secret+key=plus",
			&["sv%3D2022", "hide-me", "plus", "sas_token", "unknown_setting"][..],
			&["azure://acct/container?[REDACTED]&[REDACTED]&prefix=data&[REDACTED]"][..],
		),
		// Characters a URL parser drops cannot split a name it would then read as a secret
		(
			"s3:/bucket?sec\tret_k\ney=leaked-value&region=eu",
			&["leaked-value"][..],
			&["s3:/bucket", "region=eu"][..],
		),
		// The user is the access key id
		(
			"s3://AKIAKEYONLY@host/bucket",
			&["AKIAKEYONLY"][..],
			&["s3://[REDACTED]@host/bucket"][..],
		),
		(
			"s3://AKIAEXAMPLE:wJalr/XUtn@host/bucket?region=eu",
			&["AKIAEXAMPLE", "wJalr", "XUtn"][..],
			&["[REDACTED]"][..],
		),
		("s3:AKIAEXAMPLE:secret@host/bucket", &["AKIAEXAMPLE", "secret"][..], &["[REDACTED]"][..]),
		(
			"s3://AKIAEXAMPLE:SuperSecret@minio.internal:9000/exports/team@org?region=eu",
			&["AKIAEXAMPLE", "SuperSecret"][..],
			&["minio.internal:9000/exports/team@org", "region=eu"][..],
		),
	] {
		let shown = shown_destination(url);
		for secret in hidden {
			assert!(!shown.contains(secret), "{secret} is shown in {shown}");
		}
		for part in kept {
			assert!(shown.contains(part), "{part} is missing from {shown}");
		}
	}
}

#[test]
fn secrets_cover_encoded_parameter_names_and_userinfo() {
	let url = "s3+http://AKIA%2FEXAMPLE:p%40ss%2Bw%20rd@minio:9000/exports-bucket?region=eu&\
	           s%65cret_%6bey=s3cr3t%2Fkey+with+plus&service_account=/etc/key.json&token=a%2Bb+c\
	           #fragment-secret";
	let secrets = Secrets::from_url(url);
	// Each secret as it is written, as a percent decoding gives it, and as a
	// form decoding gives it
	let text = "AKIA%2FEXAMPLE AKIA/EXAMPLE p%40ss%2Bw%20rd p@ss+w rd \
	            s3cr3t%2Fkey+with+plus s3cr3t/key+with+plus s3cr3t/key with plus \
	            /etc/key.json a%2Bb+c a+b+c a+b c fragment-secret \
	            but eu, minio:9000 and exports-bucket stay";
	let scrubbed = secrets.scrub(text);
	for secret in [
		"AKIA%2FEXAMPLE",
		"AKIA/EXAMPLE",
		"p%40ss%2Bw%20rd",
		"p@ss+w rd",
		"s3cr3t",
		"with plus",
		"/etc/key.json",
		"a%2Bb",
		"a+b",
		"fragment-secret",
	] {
		assert!(!scrubbed.contains(secret), "{secret} survived in {scrubbed}");
	}
	assert!(scrubbed.ends_with("but eu, minio:9000 and exports-bucket stay"), "{scrubbed}");

	// What a message built from a destination that is not a URL may repeat
	assert_eq!(Secrets::from_url("not a url").scrub("is not a url here"), "is [REDACTED] here");

	// A destination that cannot be read is scrubbed whole
	let scrubbed = Secrets::from_url("s3://access:secret:9000/bucket")
		.scrub("failed for s3://access:secret:9000/bucket at host");
	assert_eq!(scrubbed, "failed for [REDACTED] at host");
	let scrubbed = Secrets::from_url("s3://[AKIA:secret]/bucket")
		.scrub("failed for s3://[AKIA:secret]/bucket at host");
	assert_eq!(scrubbed, "failed for [REDACTED] at host");
	let scrubbed = Secrets::from_url("s3://access-secret|more/bucket")
		.scrub("failed for s3://access-secret|more/bucket at host");
	assert_eq!(scrubbed, "failed for [REDACTED] at host");

	// A destination no backend can read, as one whose secret holds a `/` or follows a
	// forgotten `//`, is scrubbed whole and in every part between separators
	for url in ["s3://AKIAEXAMPLE:wJalr/XUtn@host/bucket", "s3:AKIAEXAMPLE:wJalr/XUtn@host/bucket"]
	{
		let scrubbed = Secrets::from_url(url)
			.scrub("failed: AKIAEXAMPLE:wJalr/XUtn, then wJalr/XUtn and AKIAEXAMPLE, so stop");
		for secret in ["AKIAEXAMPLE", "wJalr", "XUtn"] {
			assert!(!scrubbed.contains(secret), "{secret} survived in {scrubbed}");
		}
		assert!(scrubbed.ends_with(", so stop"), "{scrubbed}");
	}

	// The userinfo of a URL with an `@` in its path is only what its authority holds, so
	// each part of it is a secret on its own
	let url = "s3://AKIAEXAMPLE:SuperSecret@minio.internal:9000/exports/team@org";
	let scrubbed = Secrets::from_url(url).scrub(
		"denied AKIAEXAMPLE with SuperSecret (AKIAEXAMPLE:SuperSecret) at /exports/team@org",
	);
	assert_eq!(scrubbed, "denied [REDACTED] with [REDACTED] ([REDACTED]) at /exports/team@org");
	let url = "s3://AKIAEXAMPLE@minio.internal/exports/team@org";
	assert_eq!(
		Secrets::from_url(url).scrub("AKIAEXAMPLE at /exports/team@org"),
		"[REDACTED] at /exports/team@org"
	);
	assert!(Secrets::from_url("file:///var/exports/team@org").values().is_empty());

	// The name of a hidden parameter is a secret, with or without a value, since a
	// credential can be written as a name
	let secrets = Secrets::from_url("s3:/bucket?topsecret-token&region=eu");
	assert_eq!(secrets.scrub("refused topsecret-token in eu"), "refused [REDACTED] in eu");
	assert!(!shown_destination("s3:/bucket?topsecret-token").contains("topsecret"));

	// Equal values are held once, longest first, so a secret that contains another
	// is replaced whole
	let secrets = Secrets::from_url("s3://same:same@host/b?token=same&other=same-and-more");
	let values = secrets.values();
	let mut once = values.to_vec();
	once.sort_unstable();
	once.dedup();
	assert_eq!(once.len(), values.len(), "{values:?}");
	assert!(values.windows(2).all(|pair| pair[0].len() >= pair[1].len()), "{values:?}");
	assert_eq!(secrets.scrub("same-and-more same"), "[REDACTED] [REDACTED]");
}

#[test]
fn a_secret_that_is_part_of_the_marker_does_not_match_inside_it() {
	// Each of these is a letter of `[REDACTED]`, so a replacement that read its own
	// output again would find them inside the markers it had just written. The names
	// of hidden parameters are secrets too, so they are ones the text does not hold.
	let secrets = Secrets::from_url("s3://R:secret@host/b?x1=E&x2=D&x3=A&x4=C&x5=T");
	assert_eq!(
		secrets.scrub("R secret E D A C T, then host"),
		"[REDACTED] [REDACTED] [REDACTED] [REDACTED] [REDACTED] [REDACTED] [REDACTED], then host"
	);
	// At one place the longest secret wins, and a shorter one later still matches
	let secrets = Secrets::from_url("s3://host/b?a=ab&b=abc&c=c");
	assert_eq!(secrets.scrub("abcab c"), "[REDACTED][REDACTED] [REDACTED]");
}

// --------------------------------------------------
// The registry
// --------------------------------------------------

fn spec(id: &str) -> Spec {
	Spec {
		id: id.to_owned(),
		chunk_bytes: 64 * 1024,
		latest_only: false,
	}
}

/// The plan of an export of `ds` to `sink`. Its wind-down window is short, so
/// an export stopped behind a write that never ends gives up on it within a
/// second.
fn plan(ds: &Arc<Datastore>, sink: &Arc<MemSink>, lease: Duration) -> Plan {
	Plan {
		datastore: Arc::clone(ds),
		sink: Arc::clone(sink) as Arc<dyn Sink>,
		destination: "memory".to_owned(),
		secrets: Secrets::default(),
		began: common::time::Instant::now(),
		lease,
		retry: quick_retry(),
		wind_down: Duration::from_secs(2),
		cancel_wait: Duration::from_secs(2) + WIND_DOWN_GRACE,
	}
}

async fn settled(job: &super::jobs::Job) -> Result<()> {
	for _ in 0..1000 {
		if job.report().state != State::Running {
			return Ok(());
		}
		tokio::time::sleep(Duration::from_millis(10)).await;
	}
	bail!("the export did not end: {:?}", job.report())
}

fn created(start: Start) -> Arc<super::jobs::Job> {
	match start {
		Start::Created(job) => job,
		Start::Existing(_) => panic!("expected a new export, found an existing one"),
		Start::Busy(id) => panic!("expected a new export, found {id} running"),
		Start::Mismatch => panic!("expected a new export, found a mismatch"),
		Start::ShuttingDown => panic!("expected a new export, found the server stopping"),
	}
}

#[tokio::test]
async fn a_start_is_idempotent_by_id_and_one_export_runs_at_a_time() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.hang.store(true, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let first = created(jobs.start(spec("one"), plan(&ds, &sink, Duration::from_secs(60)), None));
	assert_eq!(first.report().state, State::Running);

	// The same id and request returns the export that exists
	match jobs.start(spec("one"), plan(&ds, &sink, Duration::from_secs(60)), None) {
		Start::Existing(job) => assert!(Arc::ptr_eq(&job, &first)),
		Start::Created(_) | Start::Busy(_) | Start::Mismatch | Start::ShuttingDown => {
			panic!("a repeated start did not return the existing export")
		}
	}
	assert!(matches!(jobs.find(&spec("one")), Some(Start::Existing(_))));
	// Another id while one runs is refused, naming the one that runs
	match jobs.start(spec("two"), plan(&ds, &sink, Duration::from_secs(60)), None) {
		Start::Busy(id) => assert_eq!(id, "one"),
		Start::Created(_) | Start::Existing(_) | Start::Mismatch | Start::ShuttingDown => {
			panic!("a second export started while one ran")
		}
	}
	assert!(matches!(jobs.find(&spec("two")), Some(Start::Busy(id)) if id == "one"));
	// The same id with another request is not the same export
	let mut other = spec("one");
	other.chunk_bytes = 128 * 1024;
	assert!(matches!(
		jobs.start(other, plan(&ds, &sink, Duration::from_secs(60)), None),
		Start::Mismatch
	));
	let mut other = spec("one");
	other.latest_only = true;
	assert!(matches!(jobs.find(&other), Some(Start::Mismatch)));
	// An id nobody started is not held
	assert!(jobs.get("three").is_none());
	assert!(jobs.get("one").is_some());

	assert!(first.cancel().await);
	Ok(())
}

#[tokio::test]
async fn cancelling_winds_the_export_down_and_frees_its_place() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.hang.store(true, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let first = created(jobs.start(spec("one"), plan(&ds, &sink, Duration::from_secs(60)), None));

	assert!(first.cancel().await, "the export did not wind down");
	let report = first.report();
	assert_eq!(report.state, State::Cancelled);
	assert!(
		report.finished_at.is_some() && report.error.is_none() && report.manifest_key.is_none()
	);
	assert!(sink.objects().is_empty(), "a cancelled export left objects behind");
	// Cancelling an export that has ended changes nothing
	assert!(first.cancel().await);
	assert_eq!(first.report().state, State::Cancelled);

	// The place is free: another export starts, and runs to the end
	sink.hang.store(false, Ordering::SeqCst);
	let second = created(jobs.start(spec("two"), plan(&ds, &sink, Duration::from_secs(60)), None));
	settled(&second).await?;
	let report = second.report();
	assert_eq!(report.state, State::Finished, "{report:?}");
	assert_eq!(report.manifest_key.as_deref(), Some("/two/manifest.json"));
	assert!(report.keys > 40 && report.chunks > 1 && report.bytes > 0);
	verify(&sink.objects(), "two")?;
	// The ended exports are still held
	assert_eq!(jobs.get("one").unwrap().report().state, State::Cancelled);
	Ok(())
}

#[tokio::test]
async fn a_removal_that_stalls_is_cut_off_and_the_cancel_sees_the_export_wound_down() -> Result<()>
{
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	// The first chunk's upload never completes, and every removal takes far longer
	// than the wind-down window
	sink.hang.store(true, Ordering::SeqCst);
	sink.delete_millis.store(30_000, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let stalling = Plan {
		wind_down: Duration::from_millis(300),
		cancel_wait: Duration::from_millis(300) + WIND_DOWN_GRACE,
		..plan(&ds, &sink, Duration::from_secs(60))
	};
	let job = created(jobs.start(spec("one"), stalling, None));
	// Let the export record its first chunk before it is cancelled
	while sink.puts.load(Ordering::SeqCst) == 0 {
		tokio::time::sleep(Duration::from_millis(5)).await;
	}

	let asked = tokio::time::Instant::now();
	assert!(job.cancel().await, "the cancel answered before the export wound down");
	assert!(asked.elapsed() < Duration::from_secs(5), "the wind-down took {:?}", asked.elapsed());
	assert_eq!(job.report().state, State::Cancelled);
	assert_eq!(sink.removals(), [chunk_key("one", 0)]);

	// The place is free, though the removal never finished
	sink.hang.store(false, Ordering::SeqCst);
	sink.delete_millis.store(0, Ordering::SeqCst);
	let next = created(jobs.start(spec("two"), plan(&ds, &sink, Duration::from_secs(60)), None));
	settled(&next).await?;
	assert_eq!(next.report().state, State::Finished);
	Ok(())
}

#[tokio::test]
async fn a_server_that_stops_winds_down_the_exports_it_started() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.hang.store(true, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let server = tokio_util::sync::CancellationToken::new();
	let shutdown = Shutdown::new(&server);
	let job = created(jobs.start(
		spec("one"),
		plan(&ds, &sink, Duration::from_secs(60)),
		Some(&shutdown),
	));
	while sink.puts.load(Ordering::SeqCst) == 0 {
		tokio::time::sleep(Duration::from_millis(5)).await;
	}

	// The server stops: its token alone ends the export, which releases its snapshot
	// and removes what it wrote
	server.cancel();
	settled(&job).await?;
	// And the hold, which the server waits on before it closes the datastore, has
	// nothing left to wait for
	tokio::time::timeout(Duration::from_secs(5), shutdown.wind_down())
		.await
		.context("the hold waited on an export that had ended")?;
	let report = job.report();
	assert_eq!(report.state, State::Cancelled, "{report:?}");
	assert_eq!(sink.removals(), [chunk_key("one", 0)]);
	assert!(jobs.find(&spec("two")).is_none(), "the export still holds its place");
	Ok(())
}

#[tokio::test]
async fn the_start_route_starts_its_export_under_the_servers_hold() -> Result<()> {
	// The export the route starts is held by the server's hold
	let server = serve().await?;
	let (code, started) = server.start("a", json!({})).await;
	assert_eq!(code, StatusCode::ACCEPTED, "{started}");
	assert_eq!(server.hold.held(), 1);
	assert_eq!(server.finished("a").await?["state"], "finished");

	// A server that has begun to stop starts no export
	server.hold.wind_down().await;
	let (code, reply) = server.start("b", json!({})).await;
	assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE, "{reply}");
	assert!(reply["error"].as_str().unwrap().contains("stopping"), "{reply}");
	assert_eq!(server.status("b").await.0, StatusCode::NOT_FOUND);
	Ok(())
}

#[tokio::test]
async fn a_second_wind_down_waits_for_the_exports_the_first_did() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.hang.store(true, Ordering::SeqCst);
	sink.delete_millis.store(30_000, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let hold = Shutdown::default();
	// A removal that stalls, so the export takes its whole window to wind down
	let slow = Plan {
		wind_down: Duration::from_millis(500),
		cancel_wait: Duration::from_millis(500) + WIND_DOWN_GRACE,
		..plan(&ds, &sink, Duration::from_secs(60))
	};
	let job = created(jobs.start(spec("one"), slow, Some(&hold)));
	while sink.puts.load(Ordering::SeqCst) == 0 {
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
	// The first wind-down is cut short, as a caller that times out does
	let _ = tokio::time::timeout(Duration::from_millis(20), hold.wind_down()).await;
	assert_eq!(job.report().state, State::Running);
	// A second one still waits for the export
	hold.wind_down().await;
	assert_eq!(job.report().state, State::Cancelled);
	assert_eq!(hold.held(), 0);
	// And no export starts under the hold after it
	assert!(matches!(
		jobs.start(spec("two"), plan(&ds, &sink, Duration::from_secs(60)), Some(&hold)),
		Start::ShuttingDown
	));
	Ok(())
}

#[tokio::test]
async fn a_cancel_that_outlasts_its_wait_reports_the_export_still_running() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.hang.store(true, Ordering::SeqCst);
	sink.delete_millis.store(30_000, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	// The removal may take its whole window, and the cancel waits far less
	let impatient = Plan {
		wind_down: Duration::from_secs(2),
		cancel_wait: Duration::from_millis(100),
		..plan(&ds, &sink, Duration::from_secs(60))
	};
	let job = created(jobs.start(spec("one"), impatient, None));
	while sink.puts.load(Ordering::SeqCst) == 0 {
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
	assert!(!job.cancel().await, "the cancel saw a wind-down that had not ended");
	assert_eq!(job.report().state, State::Running);
	// The export still ends, within its window
	settled(&job).await?;
	assert_eq!(job.report().state, State::Cancelled);
	Ok(())
}

#[tokio::test]
async fn a_forgotten_export_ends_when_its_lease_does() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.hang.store(true, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let job = created(jobs.start(spec("one"), plan(&ds, &sink, Duration::from_millis(200)), None));
	settled(&job).await?;
	let report = job.report();
	assert_eq!(report.state, State::Failed);
	assert!(report.error.as_deref().is_some_and(|e| e.contains("lease")), "{report:?}");
	assert!(report.manifest_key.is_none());
	// The place is free again
	sink.hang.store(false, Ordering::SeqCst);
	let next = created(jobs.start(spec("two"), plan(&ds, &sink, Duration::from_secs(60)), None));
	settled(&next).await?;
	assert_eq!(next.report().state, State::Finished);
	Ok(())
}

/// The plan of an export whose wind-down window outlasts the slow writes of a
/// test, so a stopped export waits for them rather than giving up on them.
fn patient_plan(ds: &Arc<Datastore>, sink: &Arc<MemSink>, lease: Duration) -> Plan {
	Plan {
		wind_down: Duration::from_secs(10),
		cancel_wait: Duration::from_secs(10) + WIND_DOWN_GRACE,
		..plan(ds, sink, lease)
	}
}

/// Waits for `ready` to hold, for up to ten seconds.
async fn until(what: &str, ready: &dyn Fn() -> bool) -> Result<()> {
	for _ in 0..2000 {
		if ready() {
			return Ok(());
		}
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
	bail!("{what} did not happen")
}

#[tokio::test]
async fn a_cancel_waits_for_the_write_in_flight_before_it_removes_what_was_written() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	// A write commits a while after its body is read whole, and commits whether or
	// not it is still awaited, as a request already sent does
	sink.commit_millis.store(500, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let job =
		created(jobs.start(spec("one"), patient_plan(&ds, &sink, Duration::from_secs(60)), None));
	until("the first chunk's commit", &|| sink.committing.load(Ordering::SeqCst) > 0).await?;

	assert!(job.cancel().await, "the export did not wind down");
	let report = job.report();
	assert_eq!(report.state, State::Cancelled, "{report:?}");
	// The commit in flight landed before the removal, which took it away: an export
	// that dropped the write would have removed nothing and seen the chunk land
	// after it had wound down
	tokio::time::sleep(Duration::from_millis(1_000)).await;
	assert!(sink.objects().is_empty(), "left behind: {:?}", sink.objects().keys());
	assert_eq!(sink.removals(), [chunk_key("one", 0)]);
	assert_eq!(sink.committing.load(Ordering::SeqCst), 1, "a chunk was written after the cancel");
	Ok(())
}

#[tokio::test]
async fn a_lease_that_ends_during_a_write_waits_for_it_before_it_removes_what_was_written()
-> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	// The first chunk's commit outlasts the lease
	sink.commit_millis.store(2_000, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let job =
		created(jobs.start(spec("one"), patient_plan(&ds, &sink, Duration::from_secs(1)), None));
	until("the first chunk's commit", &|| sink.committing.load(Ordering::SeqCst) > 0).await?;
	settled(&job).await?;
	let report = job.report();
	assert_eq!(report.state, State::Failed, "{report:?}");
	assert!(report.error.as_deref().is_some_and(|e| e.contains("lease")), "{report:?}");
	assert!(report.manifest_key.is_none());
	// Nothing lands after the export has wound down
	tokio::time::sleep(Duration::from_millis(1_500)).await;
	assert!(sink.objects().is_empty(), "left behind: {:?}", sink.objects().keys());
	assert_eq!(sink.removals(), [chunk_key("one", 0)]);
	assert_eq!(sink.committing.load(Ordering::SeqCst), 1, "a chunk was written after the lease");
	Ok(())
}

#[tokio::test]
async fn a_cancel_ends_the_body_of_the_chunk_being_written_with_an_error() -> Result<()> {
	// One chunk of many pieces, which the destination takes slowly
	let ds = rows_of(&[100_000; 100]).await?;
	let sink = Arc::new(MemSink::default());
	sink.read_millis.store(200, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let request = Spec {
		chunk_bytes: 64 << 20,
		..spec("one")
	};
	let job = created(jobs.start(request, patient_plan(&ds, &sink, Duration::from_secs(60)), None));
	until("the first piece's read", &|| sink.pieces_read.load(Ordering::SeqCst) > 0).await?;

	assert!(job.cancel().await, "the export did not wind down");
	assert_eq!(job.report().state, State::Cancelled);
	// The write saw its body end with an error, so it abandoned the object, and it
	// had ended by the time the export wound down. It was not tried again.
	assert_eq!(sink.abandoned(), [chunk_key("one", 0)]);
	assert_eq!(sink.puts.load(Ordering::SeqCst), 1);
	assert!(sink.objects().is_empty(), "left behind: {:?}", sink.objects().keys());
	assert_eq!(sink.removals(), [chunk_key("one", 0)]);
	Ok(())
}

#[tokio::test]
async fn a_write_that_stalls_past_its_bound_is_dropped_and_the_export_still_winds_down()
-> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	// The first chunk's write never ends, and never reads the error its body ends with
	sink.hang.store(true, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let window = Duration::from_secs(1);
	let stalled = Plan {
		wind_down: window,
		cancel_wait: window + WIND_DOWN_GRACE,
		..plan(&ds, &sink, Duration::from_secs(60))
	};
	let job = created(jobs.start(spec("one"), stalled, None));
	until("the first chunk's write", &|| sink.puts.load(Ordering::SeqCst) > 0).await?;

	let asked = tokio::time::Instant::now();
	assert!(job.cancel().await, "the export did not wind down within its window");
	let took = asked.elapsed();
	// It waited half the window for the write, then gave up on it
	assert!(took >= window / 2, "the export did not wait for its write: {took:?}");
	assert!(took < Duration::from_secs(5), "the wind-down took {took:?}");
	assert_eq!(job.report().state, State::Cancelled);
	assert_eq!(sink.removals(), [chunk_key("one", 0)]);
	assert!(jobs.find(&spec("two")).is_none(), "the export still holds its place");
	Ok(())
}

#[tokio::test]
async fn a_destination_that_refuses_fails_the_export_with_a_message_of_ours() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.fail_always.lock().unwrap().push("/one/chunks/".to_owned());
	let jobs = Arc::new(Jobs::default());
	let job = created(jobs.start(spec("one"), plan(&ds, &sink, Duration::from_secs(60)), None));
	settled(&job).await?;
	let report = job.report();
	assert_eq!(report.state, State::Failed);
	let error = report.error.unwrap();
	assert!(error.contains("chunk 00000000") && !error.contains("injected"), "{error}");
	assert!(sink.objects().is_empty());
	Ok(())
}

#[tokio::test]
async fn a_message_of_ours_is_not_scrubbed_of_a_parameter_that_matches_it() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.fail_always.lock().unwrap().push("/one/chunks/".to_owned());
	let jobs = Arc::new(Jobs::default());
	// Values of parameters that are not shown, and so are secrets, that are also
	// words and numbers of the message the failure carries
	let plan = Plan {
		secrets: Secrets::from_url("s3://host/bucket?tag=chunk&n=3"),
		..plan(&ds, &sink, Duration::from_secs(60))
	};
	let job = created(jobs.start(spec("one"), plan, None));
	settled(&job).await?;
	let error = job.report().error.unwrap();
	assert_eq!(error, "the destination did not accept chunk 00000000 after 3 attempts");
	Ok(())
}

#[tokio::test]
async fn a_manifest_that_may_have_been_written_is_removed_before_the_chunks() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	// Every write of the manifest commits and then reports a failure
	sink.store_then_fail.lock().unwrap().push("/one/manifest".to_owned());
	let jobs = Arc::new(Jobs::default());
	let job = created(jobs.start(spec("one"), plan(&ds, &sink, Duration::from_secs(60)), None));
	settled(&job).await?;
	let report = job.report();
	assert_eq!(report.state, State::Failed);
	assert!(report.error.as_deref().is_some_and(|e| e.contains("the manifest")), "{report:?}");
	assert!(report.manifest_key.is_none());
	assert_eq!(*sink.stored_then_failed.lock().unwrap(), vec![manifest_key("one"); 3]);

	// Neither the manifest nor a chunk remains, and the removals went in the reverse
	// of the order of writing: the manifest, then the chunks from the last
	assert!(sink.objects().is_empty(), "left behind: {:?}", sink.objects().keys());
	let removals = sink.removals();
	assert!(removals.len() > 2, "{removals:?}");
	let chunks = u32::try_from(removals.len() - 1)?;
	let expected: Vec<String> = [manifest_key("one")]
		.into_iter()
		.chain((0..chunks).rev().map(|n| chunk_key("one", n)))
		.collect();
	assert_eq!(removals, expected);
	Ok(())
}

#[tokio::test]
async fn a_manifest_that_cannot_be_removed_keeps_its_chunks() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.store_then_fail.lock().unwrap().push("/one/manifest".to_owned());
	sink.fail_delete.lock().unwrap().push("/one/manifest".to_owned());
	let jobs = Arc::new(Jobs::default());
	let job = created(jobs.start(spec("one"), plan(&ds, &sink, Duration::from_secs(60)), None));
	settled(&job).await?;
	assert_eq!(job.report().state, State::Failed);

	// Only the manifest's removal was tried, and what stays is a whole export
	assert_eq!(sink.removals(), [manifest_key("one")]);
	let kept = verify(&sink.objects(), "one")?;
	assert!(kept.chunks > 1);
	Ok(())
}

#[tokio::test]
async fn removal_of_written_chunks_runs_concurrently() -> Result<()> {
	let ds = rows_of(&[10_000; 120]).await?;
	let sink = Arc::new(MemSink::default());
	sink.delete_millis.store(20, Ordering::SeqCst);
	// The manifest is refused, so every chunk was written and all are removed
	sink.fail_always.lock().unwrap().push("/one/manifest".to_owned());
	let jobs = Arc::new(Jobs::default());
	let request = Spec {
		chunk_bytes: 16 * 1024,
		..spec("one")
	};
	let job = created(jobs.start(request, plan(&ds, &sink, Duration::from_secs(60)), None));
	settled(&job).await?;
	assert_eq!(job.report().state, State::Failed);

	let removals = sink.removals();
	assert!(removals.len() > 40, "only {} removals", removals.len());
	assert!(sink.objects().is_empty(), "left behind: {:?}", sink.objects().keys());
	let most = sink.most_deleting.load(Ordering::SeqCst);
	assert!((2..=16).contains(&most), "{most} removals were under way at once");
	Ok(())
}

#[tokio::test]
async fn an_export_that_would_overwrite_another_leaves_the_other_alone() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	let jobs = Arc::new(Jobs::default());
	let first = created(jobs.start(spec("one"), plan(&ds, &sink, Duration::from_secs(60)), None));
	settled(&first).await?;
	let before = sink.objects();
	// A process that has forgotten the id starts it again over the same destination
	let again = Arc::new(Jobs::default());
	let second = created(again.start(spec("one"), plan(&ds, &sink, Duration::from_secs(60)), None));
	settled(&second).await?;
	let report = second.report();
	assert_eq!(report.state, State::Failed);
	assert!(report.error.unwrap().contains("manifest"));
	assert_eq!(sink.objects(), before, "the earlier export was touched");
	Ok(())
}

#[tokio::test]
async fn ended_exports_are_kept_for_a_bounded_count_and_time() -> Result<()> {
	let ds = Datastore::builder().without_maintenance_tasks().build_with_path("memory").await?;
	ds.check_version().await?;
	let sink = Arc::new(MemSink::default());
	let jobs = Arc::new(Jobs::default());
	for n in 0..RETAINED + 3 {
		let job = created(jobs.start(
			spec(&format!("e{n}")),
			plan(&ds, &sink, Duration::from_secs(60)),
			None,
		));
		settled(&job).await?;
		assert_eq!(job.report().state, State::Finished);
	}
	assert!(jobs.get("e0").is_none(), "the oldest export was kept past the count");
	assert!(jobs.get("e2").is_none());
	assert!(jobs.get("e3").is_some());
	assert!(jobs.get(&format!("e{}", RETAINED + 2)).is_some());
	assert_eq!(RETAIN_FOR, Duration::from_secs(24 * 60 * 60));
	Ok(())
}

// --------------------------------------------------
// The routes
// --------------------------------------------------

struct Server {
	router: Router,
	/// The hold the routes start their exports under.
	hold: Shutdown,
	/// The gate the routes' starts prepare under.
	preparing: Arc<exports::Preparing>,
	ds: Arc<Datastore>,
	dir: tempfile::TempDir,
}

fn settings(destination: Option<String>) -> exports::Settings {
	exports::Settings {
		destination,
		chunk_bytes: 64 * 1024,
		lease: Duration::from_secs(60),
		retry: quick_retry(),
		wind_down: Duration::from_secs(60),
		cancel_wait: Duration::from_secs(61),
	}
}

async fn serve_with(
	caps: Capabilities,
	destination: impl Fn(&Path) -> Option<String>,
) -> Result<Server> {
	serve_configured(caps, destination, |config, _| config).await
}

/// As [`serve_with`], with the datastore's configuration amended by `configure`,
/// which is handed the folder the allowlist names.
async fn serve_configured(
	caps: Capabilities,
	destination: impl Fn(&Path) -> Option<String>,
	configure: impl FnOnce(ConfigMap, &Path) -> ConfigMap,
) -> Result<Server> {
	let dir = tempfile::tempdir()?;
	// The folder allowlist is compared with the path as the host resolves it
	let folder = std::fs::canonicalize(dir.path())?;
	let allowlist = folder.to_str().context("the temporary directory is not UTF-8")?.to_owned();
	let config = ConfigMap::empty().with_key_value("bucket_folder_allowlist", allowlist.clone());
	let ds = Datastore::builder()
		.without_maintenance_tasks()
		.with_capabilities(caps)
		.with_config(configure(config, &folder))
		.build_with_path("memory")
		.await?;
	ds.check_version().await?;
	let session = Session::owner().with_ns("t").with_db("t");
	let mut sql = String::from("DEFINE NAMESPACE t; DEFINE DATABASE t; DEFINE TABLE item;");
	for n in 0..40 {
		sql.push_str(&format!("CREATE item:{n} SET n = {n}, text = 'row {n}';"));
	}
	for result in ds.execute(&sql, &session, None).await? {
		result.result.map_err(|err| anyhow::anyhow!("seeding failed: {err}"))?;
	}
	let state = AppState {
		client_ip: ClientIp::None,
		datastore: Arc::clone(&ds),
		metrics_observer: None,
		readiness: Readiness {
			ready: Arc::new(AtomicBool::new(true)),
			max_heartbeat_age: None,
		},
	};
	let hold = Shutdown::default();
	let preparing = Arc::<exports::Preparing>::default();
	let router = router_gated::<Shutdown>(settings(destination(&folder)), Arc::clone(&preparing))
		.layer(Extension(state))
		.with_state(hold.clone());
	Ok(Server {
		router,
		hold,
		preparing,
		ds,
		dir,
	})
}

async fn serve() -> Result<Server> {
	serve_with(kvexport_allowed(), |dir| Some(format!("file://{}/out", dir.display()))).await
}

impl Server {
	async fn call(&self, method: Method, uri: &str, session: &Session, body: Body) -> Response {
		self.router
			.clone()
			.layer(Extension(session.clone()))
			.oneshot(Request::builder().method(method).uri(uri).body(body).unwrap())
			.await
			.unwrap()
	}

	async fn put(&self, id: &str, body: Body) -> Response {
		self.call(Method::PUT, &format!("/kvexport/exports/{id}"), &Session::owner(), body).await
	}

	async fn start(&self, id: &str, body: Value) -> (StatusCode, Value) {
		parse(self.put(id, Body::from(body.to_string())).await).await
	}

	async fn status(&self, id: &str) -> (StatusCode, Value) {
		parse(
			self.call(
				Method::GET,
				&format!("/kvexport/exports/{id}"),
				&Session::owner(),
				Body::empty(),
			)
			.await,
		)
		.await
	}

	async fn finished(&self, id: &str) -> Result<Value> {
		for _ in 0..1000 {
			let (code, status) = self.status(id).await;
			ensure!(code == StatusCode::OK, "status answered {code}");
			if status["state"] != "running" {
				return Ok(status);
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		bail!("the export did not end")
	}

	/// The objects the export left at the destination, keyed as the writer keys them.
	fn objects(&self) -> BTreeMap<String, Vec<u8>> {
		let root = self.dir.path().join("out");
		let mut objects = BTreeMap::new();
		let mut pending = vec![root.clone()];
		while let Some(dir) = pending.pop() {
			let Ok(entries) = std::fs::read_dir(&dir) else {
				continue;
			};
			for entry in entries {
				let path = entry.unwrap().path();
				if path.is_dir() {
					pending.push(path);
				} else {
					let key = path.strip_prefix(&root).unwrap().to_str().unwrap().to_owned();
					objects.insert(format!("/{key}"), std::fs::read(&path).unwrap());
				}
			}
		}
		objects
	}
}

async fn parse(response: Response) -> (StatusCode, Value) {
	let code = response.status();
	let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
	let value = serde_json::from_slice(&bytes)
		.unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
	(code, value)
}

#[tokio::test]
async fn an_export_goes_through_the_routes_to_a_file_destination() -> Result<()> {
	let server = serve().await?;
	let response = server
		.call(Method::PUT, "/kvexport/exports/nightly-1", &Session::owner(), Body::from("{}"))
		.await;
	assert_eq!(response.status(), StatusCode::ACCEPTED);
	assert_eq!(response.headers()["location"], "/kvexport/exports/nightly-1");
	let (_, started) = parse(response).await;
	assert_eq!(started["export_id"], "nightly-1");
	assert_eq!(started["chunk_bytes"], 64 * 1024);

	let status = server.finished("nightly-1").await?;
	assert_eq!(status["state"], "finished", "{status}");
	assert_eq!(status["manifest_key"], "/nightly-1/manifest.json");
	assert!(status["error"].is_null() && status["finished_at"].is_string());
	assert!(status["keys"].as_u64().unwrap() > 40 && status["chunks"].as_u64().unwrap() >= 1);
	assert!(status["destination"].as_str().unwrap().starts_with("file://"));

	// The objects are on disk, and verify
	let objects = server.objects();
	let verified = verify(&objects, "nightly-1")?;
	assert_eq!(verified.chunks as u64, status["chunks"].as_u64().unwrap());
	assert_eq!(verified.frames.len() as u64, status["keys"].as_u64().unwrap());
	assert_eq!(reconstructed(&verified), copied(whole_keyspace(&server.ds).await?));
	assert_eq!(verified.total_digest, stream_digest(&server.ds).await?.0);
	assert_eq!(
		objects.values().map(|bytes| bytes.len() as u64).sum::<u64>()
			- objects[&manifest_key("nightly-1")].len() as u64,
		status["bytes"].as_u64().unwrap()
	);

	// A repeated start returns the export, and so does cancelling it
	let (code, again) = server.start("nightly-1", json!({})).await;
	assert_eq!(code, StatusCode::OK);
	assert_eq!(again["state"], "finished");
	let response = server
		.call(Method::DELETE, "/kvexport/exports/nightly-1", &Session::owner(), Body::empty())
		.await;
	let (code, cancelled) = parse(response).await;
	assert_eq!(code, StatusCode::OK);
	assert_eq!(cancelled["state"], "finished");
	// Another request under the same id is a conflict, an unknown id is not found
	let (code, _) = server.start("nightly-1", json!({ "chunk_bytes": 2 * 1024 * 1024 })).await;
	assert_eq!(code, StatusCode::CONFLICT);
	assert_eq!(server.status("nope").await.0, StatusCode::NOT_FOUND);
	let response = server
		.call(Method::DELETE, "/kvexport/exports/nope", &Session::owner(), Body::empty())
		.await;
	assert_eq!(response.status(), StatusCode::NOT_FOUND);
	// A second export under a new id runs once the first has ended
	let (code, _) = server.start("nightly-2", json!({})).await;
	assert_eq!(code, StatusCode::ACCEPTED);
	assert_eq!(server.finished("nightly-2").await?["state"], "finished");
	Ok(())
}

#[tokio::test]
async fn a_request_names_only_a_chunk_size_and_latest_only_under_an_id_in_the_path() -> Result<()> {
	let server = serve().await?;
	let long = "a".repeat(129);
	for (id, body) in [
		("a", json!({"destination": "s3:/elsewhere"})),
		("a", json!({"options": {"aws_secret_access_key": "x"}})),
		("a", json!({"access_key": "x", "secret_key": "y"})),
		("a", json!({"session_token": "x"})),
		("a", json!({"export_id": "a"})),
		("a", json!(7)),
		("a", json!(["chunk_bytes"])),
		(".hidden", json!({})),
		("-dash", json!({})),
		("has%2Fslash", json!({})),
		("has%20space", json!({})),
		("Nightly-1", json!({})),
		("nightly-A", json!({})),
		(long.as_str(), json!({})),
		("a", json!({"chunk_bytes": MIN_CHUNK_BYTES - 1})),
		("a", json!({"chunk_bytes": 2u64 * 1024 * 1024 * 1024})),
		("a", json!({"chunk_bytes": "big"})),
		("a", json!({"latest_only": "yes"})),
	] {
		let (code, reply) = server.start(id, body.clone()).await;
		assert_eq!(code, StatusCode::BAD_REQUEST, "{id} {body}: {reply}");
	}
	assert_eq!(server.put("a", Body::from("not json")).await.status(), StatusCode::BAD_REQUEST);
	assert_eq!(
		server.put("a", Body::from(" ".repeat(8 * 1024))).await.status(),
		StatusCode::PAYLOAD_TOO_LARGE
	);
	// The collection is not a route, and neither is a method the id does not take
	let response =
		server.call(Method::POST, "/kvexport/exports", &Session::owner(), Body::from("{}")).await;
	assert_eq!(response.status(), StatusCode::NOT_FOUND);
	let response =
		server.call(Method::POST, "/kvexport/exports/a", &Session::owner(), Body::from("{}")).await;
	assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
	// Nothing started, so the place is free, and an empty body asks for the defaults
	let response = server.put("ok", Body::empty()).await;
	assert_eq!(response.status(), StatusCode::ACCEPTED);
	let (_, started) = parse(response).await;
	assert_eq!(started["chunk_bytes"], 64 * 1024);
	assert_eq!(server.finished("ok").await?["state"], "finished");
	let (code, _) =
		server.start("ok-too", json!({"chunk_bytes": MIN_CHUNK_BYTES, "latest_only": true})).await;
	assert_eq!(code, StatusCode::ACCEPTED);
	Ok(())
}

#[tokio::test]
async fn with_no_destination_the_start_is_not_implemented() -> Result<()> {
	let server = serve_with(kvexport_allowed(), |_| None).await?;
	let (code, reply) = server.start("a", json!({})).await;
	assert_eq!(code, StatusCode::NOT_IMPLEMENTED);
	assert!(reply["error"].as_str().unwrap().contains("SURREAL_KVEXPORT_DESTINATION"), "{reply}");
	assert_eq!(server.status("a").await.0, StatusCode::NOT_FOUND);
	Ok(())
}

#[tokio::test]
async fn a_destination_outside_the_folder_allowlist_cannot_be_opened() -> Result<()> {
	let server =
		serve_with(kvexport_allowed(), |_| Some("file:///var/outside-the-list".to_owned())).await?;
	let (code, reply) = server.start("a", json!({})).await;
	assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "{reply}");
	assert!(reply["error"].as_str().unwrap().contains("could not be opened"));
	// The place stays free
	assert_eq!(server.status("a").await.0, StatusCode::NOT_FOUND);
	Ok(())
}

#[tokio::test]
async fn an_in_memory_destination_is_refused_before_anything_is_opened() -> Result<()> {
	for destination in [
		"memory",
		" memory ",
		"memory:",
		"memory://",
		"MEMORY://",
		"Memory:",
		"memory://anything/at/all",
	] {
		let server = serve_with(kvexport_allowed(), |_| Some(destination.to_owned())).await?;
		let (code, reply) = server.start("a", json!({})).await;
		assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "{destination:?}: {reply}");
		let message = reply["error"].as_str().unwrap();
		assert!(
			message.contains("in memory") && message.contains("SURREAL_KVEXPORT_DESTINATION"),
			"{destination:?}: {message}"
		);
		// Nothing was started or registered
		assert_eq!(server.status("a").await.0, StatusCode::NOT_FOUND);
	}

	// A folder whose name starts with `memory` is a destination like any other
	for name in ["memory", "memory-exports"] {
		let server =
			serve_with(kvexport_allowed(), |dir| Some(format!("file://{}/{name}", dir.display())))
				.await?;
		let (code, started) = server.start("a", json!({})).await;
		assert_eq!(code, StatusCode::ACCEPTED, "{name}: {started}");
		assert_eq!(server.finished("a").await?["state"], "finished", "{name}");
	}
	Ok(())
}

#[tokio::test]
async fn a_destination_in_the_global_bucket_is_refused() -> Result<()> {
	// Every `global://` bucket a database defines is served by the same store, so
	// an export is not written there even when the global bucket is a folder
	let server = serve_configured(
		kvexport_allowed(),
		|_| Some("global://exports".to_owned()),
		|config, folder| {
			config.with_key_value("global_bucket", format!("file://{}/global", folder.display()))
		},
	)
	.await?;
	let (code, reply) = server.start("a", json!({})).await;
	assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "{reply}");
	assert!(reply["error"].as_str().unwrap().contains("names no backend"), "{reply}");
	assert_eq!(server.status("a").await.0, StatusCode::NOT_FOUND);
	assert!(
		!server.dir.path().join("global").exists(),
		"something was written to the global bucket"
	);
	Ok(())
}

#[tokio::test]
async fn the_status_shows_the_destination_without_its_credentials() -> Result<()> {
	let url = "s3+http://AKIAEXAMPLE:topsecretvalue@127.0.0.1:1/bucket?region=us-east-1&secret_key=shh-hush&\
	           access%5Fkey=encoded-name-secret";
	let server = serve_with(kvexport_allowed(), |_| Some(url.to_owned())).await?;
	let (code, started) = server.start("a", json!({})).await;
	assert_eq!(code, StatusCode::ACCEPTED, "{started}");
	let shown = started.to_string();
	for secret in ["AKIAEXAMPLE", "topsecretvalue", "shh-hush", "encoded-name-secret"] {
		assert!(!shown.contains(secret), "{secret} reached the status: {shown}");
	}
	assert!(shown.contains("[REDACTED]"));
	assert_eq!(
		started["destination"],
		"s3+http://[REDACTED]@127.0.0.1:1/bucket?region=us-east-1&[REDACTED]&[REDACTED]"
	);
	let (code, status) = parse(
		server.call(Method::DELETE, "/kvexport/exports/a", &Session::owner(), Body::empty()).await,
	)
	.await;
	assert_eq!(code, StatusCode::OK);
	assert_eq!(status["state"], "cancelled");
	for secret in ["AKIAEXAMPLE", "topsecretvalue", "shh-hush", "encoded-name-secret"] {
		assert!(!status.to_string().contains(secret), "{secret} reached the cancelled status");
	}
	Ok(())
}

#[tokio::test]
async fn the_routes_follow_the_capability_the_route_target_and_the_owner() -> Result<()> {
	let routes = [
		(Method::PUT, "/kvexport/exports/x"),
		(Method::GET, "/kvexport/exports/x"),
		(Method::DELETE, "/kvexport/exports/x"),
	];
	let dir_url = |dir: &Path| Some(format!("file://{}/out", dir.display()));
	// Off unless the experimental capability is enabled, and denied by its target
	let off = [
		Capabilities::default(),
		Capabilities::all(),
		kvexport_allowed().without_http_routes(Targets::Some([RouteTarget::KvExport].into())),
	];
	for caps in off {
		let server = serve_with(caps, dir_url).await?;
		for (method, uri) in &routes {
			for session in [Session::owner(), Session::default()] {
				let response = server.call(method.clone(), uri, &session, Body::from("{}")).await;
				assert_eq!(response.status(), StatusCode::FORBIDDEN, "{method} {uri}");
			}
		}
	}
	// Denying the SurrealQL export does not deny these
	let server = serve_with(
		kvexport_allowed().without_http_routes(Targets::Some([RouteTarget::Export].into())),
		dir_url,
	)
	.await?;
	assert_eq!(server.status("x").await.0, StatusCode::NOT_FOUND);

	// Only the root owner is served, and nobody else's body is read
	let server = serve_with(kvexport_allowed(), dir_url).await?;
	for (session, status) in [
		(Session::default(), StatusCode::UNAUTHORIZED),
		(Session::viewer(), StatusCode::FORBIDDEN),
		(Session::editor(), StatusCode::FORBIDDEN),
	] {
		for (method, uri) in &routes {
			let read = Arc::new(AtomicBool::new(false));
			let watched = Arc::clone(&read);
			let body = Body::from_stream(futures::stream::once(async move {
				watched.store(true, Ordering::SeqCst);
				Ok::<_, std::io::Error>(Bytes::from_static(b"{}"))
			}));
			let response = server.call(method.clone(), uri, &session, body).await;
			assert_eq!(response.status(), status, "{method} {uri}");
			assert!(!read.load(Ordering::SeqCst), "{method} {uri}: the body was read");
		}
	}
	// And a datastore that is not enabled never starts one
	assert!(server.objects().is_empty());
	Ok(())
}

#[tokio::test]
async fn a_second_export_while_one_runs_is_refused_naming_the_first() -> Result<()> {
	// A destination that is never reached holds the first export open
	let server = serve_with(kvexport_allowed(), |_| {
		Some("s3+http://127.0.0.1:1/bucket?region=us-east-1".to_owned())
	})
	.await?;
	let (code, _) = server.start("first", json!({})).await;
	assert_eq!(code, StatusCode::ACCEPTED);
	let (code, refused) = server.start("second", json!({})).await;
	assert_eq!(code, StatusCode::CONFLICT);
	assert_eq!(refused["running_export_id"], "first", "{refused}");
	let (code, status) = parse(
		server
			.call(Method::DELETE, "/kvexport/exports/first", &Session::owner(), Body::empty())
			.await,
	)
	.await;
	assert_eq!(code, StatusCode::OK);
	assert_eq!(status["state"], "cancelled");
	let (code, _) = server.start("second", json!({})).await;
	assert_eq!(code, StatusCode::ACCEPTED);
	// Cancelled again so no export outlives the test
	let _ = server
		.call(Method::DELETE, "/kvexport/exports/second", &Session::owner(), Body::empty())
		.await;
	Ok(())
}

#[cfg(feature = "storage-surrealkv")]
#[tokio::test]
async fn a_store_that_keeps_history_is_refused_unless_latest_only() -> Result<()> {
	let source = tempfile::tempdir()?;
	let out = tempfile::tempdir()?;
	let folder = std::fs::canonicalize(out.path())?;
	let allowlist = folder.to_str().context("not UTF-8")?.to_owned();
	let ds = Datastore::builder()
		.without_maintenance_tasks()
		.with_capabilities(kvexport_allowed())
		.with_config(ConfigMap::empty().with_key_value("bucket_folder_allowlist", allowlist))
		.build_with_path(&format!("surrealkv://{}?versioned=true", source.path().display()))
		.await?;
	ds.check_version().await?;
	let state = AppState {
		client_ip: ClientIp::None,
		datastore: Arc::clone(&ds),
		metrics_observer: None,
		readiness: Readiness {
			ready: Arc::new(AtomicBool::new(true)),
			max_heartbeat_age: None,
		},
	};
	let destination = format!("file://{}/out", folder.display());
	let hold = Shutdown::default();
	let router = router_with::<Shutdown>(settings(Some(destination)))
		.layer(Extension(state))
		.with_state(hold.clone());
	let server = Server {
		router,
		hold,
		preparing: Arc::default(),
		ds,
		dir: out,
	};
	let (code, reply) = server.start("a", json!({})).await;
	assert_eq!(code, StatusCode::CONFLICT);
	assert!(reply["error"].as_str().unwrap().contains("latest_only"), "{reply}");
	let (code, _) = server.start("a", json!({ "latest_only": true })).await;
	assert_eq!(code, StatusCode::ACCEPTED);
	assert_eq!(server.finished("a").await?["state"], "finished");
	verify(&server.objects(), "a")?;
	Ok(())
}

/// The state names are the ones the contract lists.
#[test]
fn the_states_are_named_as_documented() {
	for (state, name) in [
		(State::Running, "running"),
		(State::Finished, "finished"),
		(State::Failed, "failed"),
		(State::Cancelled, "cancelled"),
	] {
		assert_eq!(serde_json::to_value(state).unwrap(), name);
	}
}

/// A source of shutdown signals that yields one for each name sent on `names`.
fn signals(
	names: tokio::sync::mpsc::UnboundedReceiver<&'static str>,
) -> impl FnMut() -> futures::future::BoxFuture<'static, Result<String>> {
	let names = Arc::new(tokio::sync::Mutex::new(names));
	move || {
		let names = Arc::clone(&names);
		Box::pin(async move {
			match names.lock().await.recv().await {
				Some(name) => Ok(name.to_owned()),
				None => std::future::pending().await,
			}
		})
	}
}

/// A server state whose exports are held under `canceller`, as the server's are.
fn stopping_state(ds: &Arc<Datastore>, canceller: &CancellationToken) -> Arc<RpcState> {
	let mut state = RpcState::new(Arc::clone(ds));
	state.kvexports = Shutdown::new(canceller);
	Arc::new(state)
}

#[tokio::test]
async fn a_first_signal_winds_the_exports_down_before_the_server_stops() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.hang.store(true, Ordering::SeqCst);
	// A removal that takes a while, which the stop waits for
	sink.delete_millis.store(300, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let canceller = CancellationToken::new();
	let state = stopping_state(&ds, &canceller);
	let job = created(jobs.start(
		spec("one"),
		plan(&ds, &sink, Duration::from_secs(60)),
		Some(&state.kvexports),
	));
	while sink.puts.load(Ordering::SeqCst) == 0 {
		tokio::time::sleep(Duration::from_millis(5)).await;
	}

	let (send, names) = tokio::sync::mpsc::unbounded_channel();
	let stop = tokio::spawn(crate::ntw::signals::stop(
		Arc::clone(&state),
		canceller.clone(),
		axum_server::Handle::<std::net::SocketAddr>::new(),
		signals(names),
	));
	send.send("SIGTERM")?;
	tokio::time::timeout(Duration::from_secs(10), stop)
		.await
		.context("the graceful stop did not end")??;
	// By the time the server has stopped, the export has released its snapshot and
	// removed what it wrote
	let report = job.report();
	assert_eq!(report.state, State::Cancelled, "{report:?}");
	assert_eq!(sink.removals(), [chunk_key("one", 0)]);
	assert!(canceller.is_cancelled());
	Ok(())
}

#[tokio::test]
async fn a_second_signal_stops_the_server_without_waiting_for_an_export() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	sink.hang.store(true, Ordering::SeqCst);
	// A removal that stalls, so the export takes its whole window to wind down
	sink.delete_millis.store(30_000, Ordering::SeqCst);
	let jobs = Arc::new(Jobs::default());
	let canceller = CancellationToken::new();
	let state = stopping_state(&ds, &canceller);
	let job = created(jobs.start(
		spec("one"),
		plan(&ds, &sink, Duration::from_secs(60)),
		Some(&state.kvexports),
	));
	while sink.puts.load(Ordering::SeqCst) == 0 {
		tokio::time::sleep(Duration::from_millis(5)).await;
	}

	let (send, names) = tokio::sync::mpsc::unbounded_channel();
	let stop = tokio::spawn(crate::ntw::signals::stop(
		Arc::clone(&state),
		canceller.clone(),
		axum_server::Handle::<std::net::SocketAddr>::new(),
		signals(names),
	));
	send.send("SIGTERM")?;
	// The first signal refuses new exports at once, before any wait
	while !state.kvexports.is_stopping() {
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
	tokio::time::sleep(Duration::from_millis(50)).await;
	assert!(!stop.is_finished(), "the graceful stop did not wait for the export");
	// A second signal ends the stop without waiting for the stalled export
	send.send("SIGINT")?;
	tokio::time::timeout(Duration::from_secs(5), stop)
		.await
		.context("the second signal waited for the export to wind down")??;
	assert!(canceller.is_cancelled());
	assert_eq!(job.report().state, State::Running);
	Ok(())
}

#[tokio::test]
async fn an_export_has_only_what_its_start_left_of_the_lease() -> Result<()> {
	let ds = seeded().await?;
	let sink = Arc::new(MemSink::default());
	let jobs = Arc::new(Jobs::default());
	// A start that spent the whole lease probing and opening leaves the export none
	let spent = Plan {
		began: common::time::Instant::now() - Duration::from_secs(2),
		..plan(&ds, &sink, Duration::from_secs(1))
	};
	let job = created(jobs.start(spec("one"), spent, None));
	settled(&job).await?;
	let report = job.report();
	assert_eq!(report.state, State::Failed, "{report:?}");
	assert!(report.error.as_deref().is_some_and(|error| error.contains("lease")), "{report:?}");
	assert_eq!(sink.puts.load(Ordering::SeqCst), 0);
	Ok(())
}

#[tokio::test]
async fn a_start_waits_for_the_one_before_it_to_prepare() -> Result<()> {
	let server = serve().await?;
	// Another start is preparing
	let gate = server.preparing.lock().await;
	let mut first = Box::pin(server.start("a", json!({})));
	assert!(
		tokio::time::timeout(Duration::from_millis(200), &mut first).await.is_err(),
		"a start prepared while another did"
	);
	let mut repeat = Box::pin(server.start("a", json!({})));
	assert!(tokio::time::timeout(Duration::from_millis(50), &mut repeat).await.is_err());
	// Once it is done, they prepare in turn: the repeat of the request finds the
	// export the first started, rather than a conflict
	drop(gate);
	let ((first, _), (repeat, reply)) = tokio::join!(first, repeat);
	assert_eq!(first, StatusCode::ACCEPTED);
	assert_eq!(repeat, StatusCode::OK, "{reply}");
	assert_eq!(server.finished("a").await?["state"], "finished");
	Ok(())
}

#[tokio::test]
async fn a_destination_that_startup_warns_of_is_refused_before_anything_is_written() -> Result<()> {
	// A host in a file:// URL, which the folder backend would ignore and write to
	// the path alone, inside the allowlist
	let server =
		serve_with(kvexport_allowed(), |dir| Some(format!("file://var{}/out", dir.display())))
			.await?;
	let (code, reply) = server.start("a", json!({})).await;
	assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "{reply}");
	assert!(reply["error"].as_str().unwrap().contains("names a host"), "{reply}");
	assert!(!server.dir.path().join("out").exists(), "the export wrote to its folder");
	assert_eq!(server.status("a").await.0, StatusCode::NOT_FOUND);
	Ok(())
}
