//! `POST /kvexport`: the open datastore's keyspace, streamed from one snapshot.
//!
//! This process is the source. It serves its keyspace and does not pull another.
//! The target writes what it receives into its own datastore under the rules of
//! [`surrealdb_core::kvs::copy`].
//!
//! # Enabling
//!
//! The route is off unless the operator enables the experimental `kvexport`
//! capability (`--allow-experimental kvexport`). It also has an HTTP route target
//! of its own, so `--deny-http kvexport` turns it off without touching `/export`.
//! The caller must be the root user with the owner role.
//!
//! SECURITY: the frames are the stored bytes, so they carry everything a SurrealQL
//! export redacts: password hashes, each user's token-signing key and the keys of
//! access methods. A reader of them can mint tokens for this instance that outlive
//! a password change. That is why the route is opt-in, refuses every role below
//! owner, reads no request body until the caller is authorised, and never logs a
//! request or response body.
//!
//! # Request
//!
//! A JSON object of at most [`MAX_REQUEST_BYTES`]. Every field is optional, and
//! an empty body asks for the whole keyspace:
//!
//! - `after`: the hex of a key. The stream starts at the first key strictly after it. A caller
//!   resuming a copy passes the last key it wrote in key order.
//! - `latest_only`: `true` to copy a datastore that keeps version history. The stream carries each
//!   key's latest value only, so without it such a datastore is refused with `409` rather than
//!   copied without its history.
//!
//! # Response
//!
//! A [`CONTENT_TYPE`] body, streamed and never compressed:
//!
//! 1. The four bytes `SKVX` and a format byte, `1`.
//! 2. A `u32` length and that many bytes of JSON: the source's
//!    [`KeyspaceVersion`](surrealdb_core::kvs::copy::KeyspaceVersion), read in the same snapshot as
//!    the frames. A target checks it before writing anything.
//! 3. Frames, each the byte `1`, a `u32` key length, the key, a `u32` value length and the value.
//! 4. The byte `0`, then the 32-byte BLAKE3 digest of every byte before it.
//!
//! Lengths are little-endian. A body that stops before the digest, or whose
//! digest does not match, was cut short.
//!
//! # Order and scope
//!
//! Every frame is read in one transaction, so the stream is one snapshot of the
//! keyspace, whatever the source's own background work commits while it is
//! served. The source's storage keeps every version that snapshot can read for
//! as long as the stream runs. Frames come in key order, with one exception: the version key comes
//! last, after every other frame, and the bootstrap sentinel never comes at all
//! (see [`surrealdb_core::kvs::copy::KeyRole`]). A target writes the frames in the
//! order they arrive and the version key only once the digest has verified, so a
//! copy cut short is refused by the target's version gate rather than served.
//!
//! The stream covers [`surrealdb_core::kvs::copy::keyspace`], from `0x00` up to but
//! excluding `0xff`. A composer keeps state of its own at or above `0xff`, which
//! this route never serves.
//!
//! A caller that loses the connection resumes with `after`. The resumed stream is
//! a new snapshot, so a copy assembled from more than one response is not one cut
//! of the source; a caller that needs one starts again from an empty target.
//!
//! # Exporting to object storage
//!
//! A response that outlives an ingress's maximum stream duration cannot carry a
//! large keyspace. The routes below move the same snapshot through object
//! storage instead: the source writes it as chunk objects and a manifest, and the
//! caller starts the export, polls it and reads the objects from the bucket. No
//! response is long-lived, and the stream route above is unchanged.
//!
//! ## Enabling
//!
//! The routes answer to the same experimental capability, the same HTTP route
//! target (`kvexport`) and the same principal as `POST /kvexport`, on every method: a caller that
//! is not the root owner is refused before any body is read, and the `kvexport`
//! target is not scopable. They additionally need a destination, which is the
//! operator's and not the caller's: the environment variable
//! `SURREAL_KVEXPORT_DESTINATION` holds a bucket backend URL in the grammar of
//! `DEFINE BUCKET ... BACKEND`, for example `s3:/exports?region=eu-west-1&prefix=copies`
//! or `s3+http://minio.internal:9000/exports?region=us-east-1`. It is opened through
//! the datastore's bucket store provider, so a `file://` destination must sit under
//! `SURREAL_BUCKET_FOLDER_ALLOWLIST` and a build without the `files` feature opens none.
//! A `file://` destination names its folder in its path: the folder backend applies no
//! `prefix`, so a `file://` destination that names one is refused. More generally, each
//! backend reads only some of the settings the status shows (`lowercase_paths` for
//! `file://`; `prefix`, `region` and `anonymous` for S3; `prefix` and `anonymous` for Cloud
//! Storage; `prefix`, `anonymous` and `use_emulator` for Azure), and a destination that
//! names one its backend does not read is refused. `anonymous` sends unsigned requests, and
//! a destination that gives credentials as well is refused.
//! A `global://` destination is refused: every `global://` bucket a database defines is
//! served by the one global store, so an export there could be read by any principal
//! allowed to define a bucket, and the frames carry what it takes to become the root owner.
//! With no destination configured, `PUT /kvexport/exports/{id}` answers `501`. A destination
//! that names the in-memory backend (`memory`, or a URL whose scheme is `memory`) is refused
//! with `500` before anything is opened, and so is any whose store reports that it keeps its
//! objects in memory, once it is opened: its objects would be gone when the export ends and
//! no other process could read them.
//!
//! Credentials are the process's. The cloud clients resolve them as they do for a
//! bucket: the standard environment variables, web identity, container credentials
//! and the instance metadata service. A request carries neither a destination nor
//! a credential, and a request that names a field this route does not define is
//! refused. A credential written into the destination URL stays out of every
//! status, response body and log line: the URL is shown as the status describes, which
//! hides every part that is not known to be harmless, and the values of the hidden
//! parts are removed, as written and as decoded, from every message built from a
//! backend error.
//!
//! The remaining settings are `SURREAL_KVEXPORT_CHUNK_BYTES` (the default chunk size,
//! 64 MiB, held between [`MIN_CHUNK_BYTES`] and [`MAX_CHUNK_BYTES`]) and
//! `SURREAL_KVEXPORT_MAX_DURATION` (the lease, 6 hours by default).
//!
//! ## Routes
//!
//! - `PUT /kvexport/exports/{id}` starts the export the caller names `id`: 1 to 128 of `a-z 0-9 . _
//!   -`, the first a letter or a digit. Uppercase is refused, so no two ids name the same objects
//!   on a destination that folds case. The body is empty or a JSON object of at most
//!   [`MAX_START_BYTES`] with the optional fields `chunk_bytes` (the size a chunk closes at,
//!   between [`MIN_CHUNK_BYTES`] and [`MAX_CHUNK_BYTES`]) and `latest_only` (with the meaning it
//!   has above). It is idempotent: it answers `202` with the status and a `Location` for a new
//!   export, and `200` with the status for a repeat of the id and the request of an export this
//!   process holds. It answers `400` for a request it cannot read, `409` when the id belongs to an
//!   export with a different request, when another export is running (`running_export_id` names
//!   it), or when the datastore keeps version history and `latest_only` is absent, `500` for a
//!   destination that startup warned every export would refuse, or that cannot be opened, `501`
//!   when no destination is configured, and `503` once the server has begun to stop, or when
//!   probing the datastore or opening the destination does not end within the lease. Starts probe
//!   and open one at a time, so a start that arrives while another does waits for it, within its
//!   own lease, and then answers as it would once that one has started. An id whose manifest the
//!   destination already holds ends the export `failed`, as described below.
//! - `GET /kvexport/exports/{id}` answers `200` with the status, or `404` for an id this process
//!   does not hold.
//! - `DELETE /kvexport/exports/{id}` cancels a running export and answers `200` with its final
//!   status once it has wound down, or `202` if it has not within [`WIND_DOWN`] and
//!   [`WIND_DOWN_GRACE`]. Cancelling an export that has ended changes nothing. It answers `404` for
//!   an unknown id.
//!
//! Error bodies are JSON objects with an `error` string.
//!
//! ## Status
//!
//! A JSON object:
//!
//! - `export_id`, `chunk_bytes` and `latest_only`: the request, with the chunk size resolved.
//! - `state`: `running`, `finished`, `failed` or `cancelled`.
//! - `keys`, `chunks` and `bytes`: the data keys, the chunk objects and the chunk object bytes
//!   written so far. They count completed chunks, so they advance one chunk at a time.
//! - `destination`: the configured URL with everything that is not known to be harmless hidden: the
//!   scheme, the host and port, the path and the `region`, `prefix`, `anonymous`, `use_emulator`
//!   and `lowercase_paths` parameters are shown, the userinfo is `[REDACTED]`, every other
//!   parameter is `[REDACTED]` whole, its name as well as its value, and the fragment is dropped.
//! - `manifest_key`: once `finished`, the key of the manifest relative to the destination. Joined
//!   to the destination's `prefix`, if any (a `file://` destination has none), it is the object an
//!   importer reads.
//! - `error`: for a `failed` export, a message that names what failed and never carries a backend's
//!   own error text.
//! - `started_at` and `finished_at`: RFC 3339 timestamps.
//!
//! ## Lifecycle
//!
//! The registry is in memory and nothing is written to the source's datastore. At most
//! one export runs per process, so one snapshot is held at a time. A finished, failed
//! or cancelled export stays queryable for [`RETAIN_FOR`], and at most [`RETAINED`] of
//! them are kept. After a restart every id is unknown: the caller starts a new export
//! under a new id.
//!
//! An id is held by the process that started the export, not at the destination. Two
//! processes that write to one destination, such as the nodes of a cluster, or an old and
//! a new process that overlap while one replaces the other, can each run an export under
//! the same id. Their objects then overwrite one another, and one that ends without
//! finishing can remove objects of the other, including those of an export that has
//! finished. The digests of each chunk and of the whole make an importer refuse such an
//! export, but they do not restore it. So a destination is given to one process at a time,
//! and a caller that retries a start on another process, or after a restart, uses a new id.
//!
//! An export reads one transaction for the whole of its run, as the stream route does,
//! and the source's storage keeps the versions that snapshot can read until it ends. The
//! lease bounds that: an export that is still running when it has run for the configured
//! maximum duration ends `failed`, and so does one that cannot make progress. The lease
//! starts when the start request is accepted and covers probing the datastore and opening
//! the destination as well as the run, so a start whose probe or open does not end within
//! it answers `503`, and the export that follows has only what is left of it. A source that
//! stalls while opening the snapshot ends the export too, and a cancel ends an export that
//! is still opening it.
//!
//! Once the snapshot is open, a cancel, the end of the lease and the server's stop each
//! stop the export rather than abandon its work. The export starts no new request to the
//! destination; the chunk it is writing has its body ended with an error, so the
//! destination abandons the object, and a multipart upload is aborted, with the abort
//! answered, so no partial object is left billed; and a write whose body was already sent
//! whole, such as a chunk or a manifest small enough for one request, runs to its response.
//! The export waits for those requests before it removes anything, so none of them can
//! store an object after the removal or after the export reports that it has ended. A check
//! for an earlier manifest, which writes nothing, is abandoned. The wait is bounded at half
//! of a window of [`WIND_DOWN`] counted from the stop. A request still in flight then, one
//! stalled at the destination or in the object client's own retries, is abandoned: it may
//! still complete after the export has ended and leave an object the removal did not see,
//! and a multipart upload abandoned this way is aborted in the background without being
//! waited for. That is the one case the export cannot clean up after, and a lifecycle rule
//! on the destination covers it. A stopped export ends `cancelled`, or `failed` when the
//! lease stopped it, even if its last write completed the manifest.
//!
//! Cancelling, failing and running out of lease all release the transaction and remove the
//! objects already written, on a best effort, within one window of [`WIND_DOWN`], which
//! starts when the export is stopped or its work fails and which the wait above shares:
//! closing the transaction may take at most half of what is left of it, after which the
//! snapshot is released whether or not the source has confirmed it, and the removal has the
//! rest. A manifest write whose outcome is unknown, because its response was lost or the
//! export was stopped while it was in flight, may have stored the manifest, so removal goes
//! in the reverse of the order of writing: the manifest first, and the chunks it names only
//! once it is gone, at most sixteen at a time. A manifest that cannot be
//! removed leaves the chunks beside it, so a whole export may remain at the destination
//! for an export that did not end `finished`. A chunk is never removed while the manifest
//! that names it may still exist.
//!
//! A failed upload of a chunk is retried, with a delay that doubles from one second to
//! thirty, at most [`CHUNK_ATTEMPTS`] times and never past the lease or a stop. The chunk is read
//! again from the same snapshot, so a retry carries exactly the keys the first attempt
//! did. The source keeps no resume point: an export that ends is not continued, and a
//! caller that wants the keyspace starts again under a new id.
//!
//! ## Objects
//!
//! For an export `E`, relative to the destination:
//!
//! ```text
//! E/chunks/00000000
//! E/chunks/00000001
//! ...
//! E/manifest.json
//! ```
//!
//! The manifest is written last, after every chunk is complete, so its existence means
//! the export is whole. A start whose id already has a manifest at the destination ends
//! `failed` without writing, because chunks written beside a manifest would not be the
//! ones it describes.
//!
//! ## Chunk objects
//!
//! A chunk holds a run of consecutive data keys of the snapshot, in key order, in the
//! encoding of a stream's frames: each frame is the byte `1`, a `u32` key length, the
//! key, a `u32` value length and the value, lengths little-endian. The frames are
//! followed by the byte `0` and the 32-byte BLAKE3 digest of the frame bytes, which
//! are every byte of the object before that byte. A chunk has no header and no magic.
//!
//! The version key and the bootstrap sentinel are in no chunk, as in the stream, and
//! no key at or above `0xff` is. Chunk indices are consecutive from 0, and the keys of
//! chunk `n + 1` are all greater than those of chunk `n`.
//!
//! A chunk closes at the first frame boundary at or after the chunk size: it holds whole
//! frames and is at least the chunk size unless it is the last. A frame that is itself at
//! least the chunk size is in a chunk of its own. A chunk is therefore under twice the chunk
//! size unless it is one such frame, and the keyspace is cut into about `size / chunk_bytes`
//! chunks.
//!
//! ## Manifest
//!
//! `manifest.json` is a JSON object (format 1):
//!
//! - `format`: `1`.
//! - `export_id`: `E`.
//! - `keyspace_version`: the source's [`KeyspaceVersion`], read in the snapshot the chunks come
//!   from.
//! - `stream_header`: the hex of the JSON bytes the stream route sends as its header for this
//!   snapshot, which `keyspace_version` is the parse of.
//! - `version_key_value`: the hex of the value stored at the version key `!v`, or `null` when the
//!   snapshot holds none. It carries the one key no chunk holds, which an importer writes last.
//! - `chunks`: for each chunk, in order, `name` (`chunks/` and the 8-digit index), `first_key` and
//!   `last_key` (hex), `frames` (the count), `bytes` (the size of the chunk object, trailer
//!   included) and `blake3` (the hex of the digest in the chunk's trailer).
//! - `total_frames`: the sum of the chunks' `frames`.
//! - `total_bytes`: the sum of the chunks' `bytes`.
//! - `total_digest`: the hex of the digest `POST /kvexport` closes with for this snapshot. It is
//!   the BLAKE3 of, in order: the four bytes `SKVX`; the byte `1`; the `u32` little-endian length
//!   of `stream_header`; the bytes of `stream_header`; the frame bytes of every chunk, in order; if
//!   `version_key_value` is not `null`, the frame of the key `!v` with that value; and the byte
//!   `0`. An importer that compares it is comparing against the number a stream of the same source
//!   would have ended with.
//!
//! ## Verification
//!
//! An importer reads the manifest before any chunk, and accepts an export only if all of
//! the following hold. It writes nothing to its target until they do, and writes the
//! version key last.
//!
//! 1. The manifest parses, has `format` 1 and the `export_id` it was asked for, and
//!    `keyspace_version` passes [`KeyspaceVersion::check`].
//! 2. Each chunk, read whole, has the size in `bytes`, ends with the byte `0` and a digest, and the
//!    digest is the BLAKE3 of the bytes before the `0`; that digest, in hex, is `blake3`.
//! 3. The frames of each chunk are whole, number `frames`, run in strictly ascending key order from
//!    `first_key` to `last_key`, and no key is at or above `0xff` or is the version key or the
//!    bootstrap sentinel. Every key of a chunk is greater than the last key of the one before it.
//! 4. `total_frames` and `total_bytes` are the sums over the chunks, and recomputing `total_digest`
//!    from `stream_header`, the chunks' frame bytes and `version_key_value`, as above, gives the
//!    manifest's value.
//!
//! ## Memory and disk
//!
//! An export spools nothing to disk: the only local files are those of a `file://`
//! destination, which the operator chose. A chunk streams through a bounded buffer
//! to a multipart upload, so what an export holds for the chunk it is writing does
//! not depend on the chunk size or the keyspace: at most [`SEND_BYTES`] of unsent frames
//! and a channel of [`CHANNEL_DEPTH`] pieces, the object client's part buffer (parts of
//! 8 MiB, at most four in flight and one filling), and the frame being encoded. The
//! largest value in the keyspace is held a few times over while its frame is in
//! flight, so it bounds the rest.
//!
//! What grows with the keyspace is the list of chunks. The export keeps one record per
//! chunk for the manifest, about 300 bytes with short keys and more with wide ones, since
//! a record holds its chunk's first and last keys in hex, and counts the objects it has
//! written so that it can remove them if it does not finish. The count is bounded by
//! [`MAX_CHUNKS`] (262144), and the records by [`MAX_MANIFEST_BYTES`] (128 MiB, as they are
//! serialised). The manifest is serialised once from the records, as compact JSON, so the
//! export holds at most twice that while it writes it. An export that would exceed either
//! bound ends `failed` with a message that names `chunk_bytes`, and removes what it wrote
//! on a best effort, as any failed export does. The count is 16 TiB of frames at the
//! default chunk size and 256 GiB at [`MIN_CHUNK_BYTES`].

use std::future::Future;
use std::ops::ControlFlow;
use std::time::Duration;

use anyhow::{Result, anyhow};
use axum::Router;
use axum::body::Body;
use axum::extract::{Extension, FromRef};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use bytes::{BufMut, Bytes, BytesMut};
use serde::Deserialize;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_core::kvs::copy::{self, KeyRole, KeyspaceVersion};
use surrealdb_datastore::Transaction;
use surrealdb_iam::Role;
use surrealdb_kvs::key::{RawRange, Resumable};
use surrealdb_kvs::{Direction, Key, TransactionType};
use surrealdb_rpc::capabilities::{ExperimentalTarget, RouteTarget};

use super::AppState;
use super::error::ResponseError;
use crate::ntw::error::Error as NetError;

mod exports;
#[cfg(test)]
mod exports_tests;
mod jobs;
mod object;

pub use jobs::Shutdown;

/// The media type of a response. The compression layer leaves it alone: the
/// stored bytes are mostly compact already, and deflating them would cost the
/// source more CPU than the transfer saves.
pub(crate) const CONTENT_TYPE: &str = "application/vnd.surrealdb.kvexport";

/// The bytes that open a response.
pub(crate) const MAGIC: &[u8; 4] = b"SKVX";

/// The format byte that follows [`MAGIC`].
pub(crate) const FORMAT: u8 = 1;

/// Opens a frame.
pub(crate) const TAG_FRAME: u8 = 1;

/// Ends the frames; the digest follows.
pub(crate) const TAG_END: u8 = 0;

/// The length of the digest that closes a response.
pub(crate) const DIGEST_LEN: usize = 32;

/// The most request bytes the route reads, and only once the caller is
/// authorised. Sized for the hex of a cursor key of up to 64 MiB.
const MAX_REQUEST_BYTES: usize = 128 * 1024 * 1024 + 1024;

/// How many bytes of frames are buffered before they are handed to the
/// connection. A frame is never split, so a chunk holding one large value is
/// that value's size.
const CHUNK_BYTES: usize = 1024 * 1024;

/// Rows one cursor call may visit. The visitor ends a call early once a chunk
/// is full, and the cursor keeps its position between calls. A backend without
/// a cursor of its own reads a page of this many rows before visiting any of
/// them, so this also bounds the rows such a backend holds at once.
const SCAN_ROWS: u32 = 128;

/// Chunks the connection may lag behind the scan. Together with
/// [`CHUNK_BYTES`] this bounds what a response holds in memory, and what an
/// export holds ahead of its upload.
const CHANNEL_DEPTH: usize = 2;

/// How many bytes of frames an export buffers before it hands them to its
/// upload: the granularity a response is sent at.
const SEND_BYTES: usize = CHUNK_BYTES;

/// The smallest chunk size an export may ask for. Smaller chunks only multiply
/// the objects the destination holds and an importer fetches.
const MIN_CHUNK_BYTES: usize = crate::cnf::KVEXPORT_MIN_CHUNK_BYTES;

/// The largest chunk size an export may ask for. A chunk streams to a multipart
/// upload, so its size does not bound memory; the ceiling bounds how much a
/// failed chunk repeats and how long a single object is in flight.
const MAX_CHUNK_BYTES: usize = crate::cnf::KVEXPORT_MAX_CHUNK_BYTES;

/// The most chunks one export writes. The export keeps a record of every chunk,
/// about 300 bytes each with short keys, until it writes the manifest. It is 16 TiB
/// of frames at the default chunk size and 256 GiB at [`MIN_CHUNK_BYTES`].
const MAX_CHUNKS: usize = 262_144;

/// The most bytes the chunk records of one export take, as they are serialised
/// into the manifest. A record holds its chunk's first and last keys, so the count
/// of chunks alone does not bound the records; this does, and the manifest
/// serialised from them is as large again while it is written.
const MAX_MANIFEST_BYTES: usize = 128 << 20;

/// The most request bytes `PUT /kvexport/exports/{id}` reads, and only once the
/// caller is authorised. The body names two options.
const MAX_START_BYTES: usize = 4 * 1024;

/// How often an upload of one chunk, or of the manifest, is attempted before the
/// export fails. The object client retries transient failures inside an attempt,
/// so an attempt that fails has already outlasted those.
const CHUNK_ATTEMPTS: u32 = 5;

/// How long a finished, failed or cancelled export stays queryable.
const RETAIN_FOR: Duration = Duration::from_secs(24 * 60 * 60);

/// How many ended exports are kept. The oldest are forgotten first.
const RETAINED: usize = 16;

/// How long an export that ends without finishing spends winding down: waiting
/// for the requests of a stopped export to end (at most half of it), closing its
/// transaction and then removing what it wrote share this one window.
const WIND_DOWN: Duration = Duration::from_secs(60);

/// How much longer than its wind-down `DELETE /kvexport/exports/{id}` waits for
/// an export to have wound down before it answers with the export still running,
/// so that an export that uses its whole window is still seen to have ended.
const WIND_DOWN_GRACE: Duration = Duration::from_secs(1);

/// Body of `POST /kvexport`.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExportRequest {
	#[serde(default)]
	after: Option<String>,
	#[serde(default)]
	latest_only: bool,
}

/// The routes. The exports they start are held by the [`Shutdown`] the router
/// state carries, which the server winds down before it closes the datastore.
pub fn router<S>() -> Router<S>
where
	S: Clone + Send + Sync + 'static,
	Shutdown: FromRef<S>,
{
	router_with(exports::Settings::from_env())
}

/// The routes, with the export settings given rather than read from the
/// environment.
fn router_with<S>(settings: exports::Settings) -> Router<S>
where
	S: Clone + Send + Sync + 'static,
	Shutdown: FromRef<S>,
{
	Router::new().route("/kvexport", post(handler)).merge(exports::router(settings))
}

/// As [`router_with`], with the export starts preparing under `preparing`.
#[cfg(test)]
fn router_gated<S>(
	settings: exports::Settings,
	preparing: std::sync::Arc<exports::Preparing>,
) -> Router<S>
where
	S: Clone + Send + Sync + 'static,
	Shutdown: FromRef<S>,
{
	Router::new()
		.route("/kvexport", post(handler))
		.merge(exports::router_gated(settings, preparing))
}

/// Who may read the stored bytes: the root user with the owner role.
fn authorise(session: &Session) -> Result<(), StatusCode> {
	if session.au.is_anon() {
		Err(StatusCode::UNAUTHORIZED)
	} else if session.au.is_root() && session.au.has_role(Role::Owner) {
		Ok(())
	} else {
		Err(StatusCode::FORBIDDEN)
	}
}

/// Whether this process serves the route at all.
fn enabled(datastore: &Datastore) -> bool {
	datastore.get_capabilities().allows_experimental(&ExperimentalTarget::KvExport)
		&& datastore.allows_http_route(&RouteTarget::KvExport)
}

/// Why a request may not be served, decided before any of its body is read.
enum Refusal {
	/// The route is off: the capability is not enabled or the route target is denied.
	Route,
	/// The caller is not the root owner.
	Caller(StatusCode),
}

impl Refusal {
	/// The response that refuses the request.
	fn respond(self) -> Result<Response, ResponseError> {
		match self {
			Self::Route => Err(NetError::ForbiddenRoute(RouteTarget::KvExport.to_string()).into()),
			Self::Caller(status) => Ok(status.into_response()),
		}
	}
}

/// Whether `session` may use the routes of this module on `datastore`, which
/// is decided before a request body is read.
fn admit(datastore: &Datastore, session: &Session) -> Result<(), Refusal> {
	if !enabled(datastore) {
		warn!(
			"Capabilities denied HTTP route request attempt, target: '{}'",
			&RouteTarget::KvExport
		);
		return Err(Refusal::Route);
	}
	authorise(session).map_err(Refusal::Caller)
}

async fn handler(
	Extension(state): Extension<AppState>,
	Extension(session): Extension<Session>,
	body: Body,
) -> Result<Response, ResponseError> {
	let db = &state.datastore;
	if let Err(refusal) = admit(db, &session) {
		return refusal.respond();
	}
	let Ok(body) = axum::body::to_bytes(body, MAX_REQUEST_BYTES).await else {
		return Ok((StatusCode::PAYLOAD_TOO_LARGE, "the request body is too large").into_response());
	};
	let request = if body.is_empty() {
		ExportRequest::default()
	} else {
		match serde_json::from_slice::<ExportRequest>(&body) {
			Ok(request) => request,
			Err(err) => return Ok((StatusCode::BAD_REQUEST, err.to_string()).into_response()),
		}
	};
	let after = match request.after.as_deref().map(decode_hex).transpose() {
		Ok(after) => after,
		Err(err) => return Ok((StatusCode::BAD_REQUEST, err.to_string()).into_response()),
	};
	match open(db, after, request.latest_only).await {
		Ok(Opened::Stream(body)) => {
			Ok(([(axum::http::header::CONTENT_TYPE, CONTENT_TYPE)], body).into_response())
		}
		Ok(Opened::KeepsHistory) => Ok((
			StatusCode::CONFLICT,
			"this datastore keeps version history, which the stream does not carry; \
			 send `latest_only: true` to copy each key's latest value",
		)
			.into_response()),
		Err(err) => {
			warn!(error = %err, "kvexport could not start");
			Ok(StatusCode::INTERNAL_SERVER_ERROR.into_response())
		}
	}
}

/// What a request opens.
pub(crate) enum Opened {
	/// The response body, streaming.
	Stream(Body),
	/// The datastore keeps history and the caller did not accept losing it.
	KeepsHistory,
}

/// Opens the snapshot the response is read from and starts streaming it.
pub(crate) async fn open(
	datastore: &Datastore,
	after: Option<Vec<u8>>,
	latest_only: bool,
) -> Result<Opened> {
	if !latest_only && copy::keeps_history(datastore).await? {
		return Ok(Opened::KeepsHistory);
	}
	let tx = datastore.transaction(TransactionType::Read).await?;
	let version = match KeyspaceVersion::read(&tx).await {
		Ok(version) => version,
		Err(err) => {
			let _ = tx.cancel().await;
			return Err(err);
		}
	};
	let (sender, receiver) = surrealdb::channel::bounded::<Result<Bytes>>(CHANNEL_DEPTH);
	tokio::spawn(async move {
		let mut out = Writer::new(sender);
		let streamed = stream(&tx, after, &version, &mut out).await;
		if let Err(err) = tx.cancel().await {
			warn!(error = %err, "kvexport could not close its transaction");
		}
		if let Err(err) = streamed {
			// The connection ends without the digest, which is how the caller
			// learns the stream was cut short.
			if !out.sender.is_closed() {
				warn!(error = %err, "kvexport stream failed");
				let _ = out.sender.send(Err(err)).await;
			}
		}
	});
	Ok(Opened::Stream(Body::from_stream(receiver)))
}

/// Writes the whole response for the snapshot `tx` reads.
async fn stream(
	tx: &Transaction,
	after: Option<Vec<u8>>,
	version: &KeyspaceVersion,
	out: &mut Writer,
) -> Result<()> {
	out.header(version)?;
	out.flush().await?;
	if let Some(range) = range_after(after.as_deref()) {
		scan(tx, range, out).await?;
	}
	if let Some(value) = tx.get(Key::from(copy::VERSION_KEY), None).await? {
		out.frame(copy::VERSION_KEY, &value)?;
	}
	out.finish().await
}

/// The part of the copied keyspace that follows `after`, or the whole of it for
/// `None`. A key at or past the end of the range has nothing after it, so it
/// yields no range.
fn range_after(after: Option<&[u8]>) -> Option<RawRange> {
	let keyspace = copy::keyspace();
	match after {
		Some(key) if key >= &**keyspace.end() => None,
		Some(key) => Some(keyspace.resume_after(key, Direction::Forward)),
		None => Some(keyspace),
	}
}

/// What a [`Frames`] sink asks of the scan after it has been handed a frame.
enum Flow {
	/// Hand over the next frame.
	Continue,
	/// Flush, then hand over the next frame.
	Flush,
	/// The sink holds all it wants: flush, then end the scan. The frame was taken.
	Stop,
	/// The sink did not take the frame: flush, then end the scan.
	Decline,
}

/// Where the frames of a scan go: a response's writer, or the chunk of an export.
///
/// Both read their frames through [`scan`], so a stream and an export of one
/// snapshot are handed the same frames in the same order.
trait Frames: Send {
	/// Takes the data frame `key`, `value`, or declines it.
	///
	/// # Errors
	///
	/// Fails when the frame cannot be encoded, which ends the scan.
	fn take_frame(&mut self, key: &[u8], value: &[u8]) -> Result<Flow>;

	/// Hands what the sink has buffered on to its destination.
	fn flush_frames(&mut self) -> impl Future<Output = Result<()>> + Send;
}

/// Walks the data frames of `range` in key order, handing each to `sink`.
///
/// A key that [`copy::key_role`] does not place in key order, the version key
/// and the bootstrap sentinel, is skipped. The scan ends when the range is
/// exhausted or the sink says [`Flow::Stop`] or [`Flow::Decline`], after one
/// last flush.
///
/// # Errors
///
/// Fails when the cursor does, when the sink does, or when its flush does.
async fn scan<S: Frames>(tx: &Transaction, range: RawRange, sink: &mut S) -> Result<()> {
	let mut cursor = tx.open_vals_cursor_raw(range, Direction::Forward, 0, None).await?;
	loop {
		let mut visited = 0u32;
		let mut flow = Flow::Continue;
		let mut failed = None;
		let mut visit = |key: &[u8], value: &[u8]| -> surrealdb_kvs::Result<ControlFlow<()>> {
			visited += 1;
			if copy::key_role(key) != KeyRole::Data {
				return Ok(ControlFlow::Continue(()));
			}
			// A row the visitor breaks on is consumed, so a frame is always
			// taken or declined before the visitor stops.
			match sink.take_frame(key, value) {
				Ok(Flow::Continue) => Ok(ControlFlow::Continue(())),
				Ok(next) => {
					flow = next;
					Ok(ControlFlow::Break(()))
				}
				Err(err) => {
					failed = Some(err);
					Ok(ControlFlow::Break(()))
				}
			}
		};
		cursor.for_each(SCAN_ROWS, &mut visit).await?;
		if let Some(err) = failed {
			return Err(err);
		}
		match flow {
			Flow::Continue if visited == 0 => {
				sink.flush_frames().await?;
				break;
			}
			Flow::Continue => {}
			Flow::Flush => sink.flush_frames().await?,
			Flow::Stop | Flow::Decline => {
				sink.flush_frames().await?;
				break;
			}
		}
	}
	Ok(())
}

/// The encoded header: the magic, the format byte and the length-prefixed JSON
/// of the keyspace description. `json` is the description as
/// [`header_json`] encodes it.
///
/// # Errors
///
/// Fails when `json` is longer than a `u32` length can state.
fn put_header(buffer: &mut BytesMut, json: &[u8]) -> Result<()> {
	buffer.put_slice(MAGIC);
	buffer.put_u8(FORMAT);
	buffer.put_u32_le(u32::try_from(json.len())?);
	buffer.put_slice(json);
	Ok(())
}

/// The JSON a header carries for the keyspace description `version`.
fn header_json(version: &KeyspaceVersion) -> Result<Vec<u8>> {
	Ok(serde_json::to_vec(version)?)
}

/// The bytes one frame takes: the tag, two lengths, the key and the value.
fn frame_len(key: &[u8], value: &[u8]) -> usize {
	1 + 4 + key.len() + 4 + value.len()
}

/// Appends one frame.
///
/// # Errors
///
/// Fails when the key or the value is longer than a `u32` length can state.
/// Truncating the length would hand the caller a frame that decodes into the
/// wrong bytes.
fn put_frame(buffer: &mut BytesMut, key: &[u8], value: &[u8]) -> Result<()> {
	let key_len = u32::try_from(key.len())?;
	let value_len = u32::try_from(value.len())?;
	buffer.reserve(frame_len(key, value));
	buffer.put_u8(TAG_FRAME);
	buffer.put_u32_le(key_len);
	buffer.put_slice(key);
	buffer.put_u32_le(value_len);
	buffer.put_slice(value);
	Ok(())
}

/// The response as it is encoded: a buffer that is hashed and handed to the
/// connection one chunk at a time.
struct Writer {
	sender: surrealdb::channel::Sender<Result<Bytes>>,
	buffer: BytesMut,
	hasher: blake3::Hasher,
}

impl Writer {
	fn new(sender: surrealdb::channel::Sender<Result<Bytes>>) -> Self {
		Self {
			sender,
			buffer: BytesMut::with_capacity(CHUNK_BYTES),
			hasher: blake3::Hasher::new(),
		}
	}

	/// Appends the magic, the format byte and the keyspace description.
	fn header(&mut self, version: &KeyspaceVersion) -> Result<()> {
		put_header(&mut self.buffer, &header_json(version)?)
	}

	/// Appends one frame.
	///
	/// # Errors
	///
	/// Fails when the key or the value is longer than a `u32` length can state.
	fn frame(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
		put_frame(&mut self.buffer, key, value)
	}

	fn is_full(&self) -> bool {
		self.buffer.len() >= CHUNK_BYTES
	}

	/// Hashes the buffered bytes and hands them to the connection.
	async fn flush(&mut self) -> Result<()> {
		if self.buffer.is_empty() {
			return Ok(());
		}
		let chunk = self.buffer.split().freeze();
		// The chunk keeps the buffer it was split from until it is sent, so the
		// next one gets a buffer of its own now rather than by growing one.
		self.buffer.reserve(CHUNK_BYTES);
		self.hasher.update(&chunk);
		self.send(chunk).await
	}

	/// Ends the frames and sends the digest of everything before it.
	async fn finish(&mut self) -> Result<()> {
		self.buffer.put_u8(TAG_END);
		self.flush().await?;
		let digest: [u8; DIGEST_LEN] = *self.hasher.finalize().as_bytes();
		self.send(Bytes::copy_from_slice(&digest)).await
	}

	async fn send(&self, chunk: Bytes) -> Result<()> {
		self.sender.send(Ok(chunk)).await.map_err(|_| anyhow!("the client closed the connection"))
	}
}

impl Frames for Writer {
	fn take_frame(&mut self, key: &[u8], value: &[u8]) -> Result<Flow> {
		self.frame(key, value)?;
		Ok(if self.is_full() {
			Flow::Flush
		} else {
			Flow::Continue
		})
	}

	fn flush_frames(&mut self) -> impl Future<Output = Result<()>> + Send {
		self.flush()
	}
}

/// The lowercase hex of `bytes`.
fn encode_hex(bytes: &[u8]) -> String {
	const DIGITS: &[u8; 16] = b"0123456789abcdef";
	let mut out = String::with_capacity(bytes.len() * 2);
	for byte in bytes {
		out.push(char::from(DIGITS[usize::from(byte >> 4)]));
		out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
	}
	out
}

fn decode_hex(text: &str) -> Result<Vec<u8>> {
	if !text.len().is_multiple_of(2) {
		anyhow::bail!("hex length is odd");
	}
	let bytes = text.as_bytes();
	let mut out = Vec::with_capacity(bytes.len() / 2);
	for pair in bytes.chunks_exact(2) {
		out.push((hex_value(pair[0])? << 4) | hex_value(pair[1])?);
	}
	Ok(out)
}

fn hex_value(byte: u8) -> Result<u8> {
	match byte {
		b'0'..=b'9' => Ok(byte - b'0'),
		b'a'..=b'f' => Ok(byte - b'a' + 10),
		b'A'..=b'F' => Ok(byte - b'A' + 10),
		_ => anyhow::bail!("not a hex digit"),
	}
}

/// A reader for the response format, for the tests in this crate that play the
/// part of a target. It accepts a body only if every byte of it is accounted
/// for: the digest matches everything before it, the header and every frame are
/// whole, the end tag is present, and nothing follows it.
#[cfg(test)]
pub(crate) mod wire {
	use anyhow::{Result, bail, ensure};
	use surrealdb_core::kvs::copy::KeyspaceVersion;

	use super::{DIGEST_LEN, FORMAT, MAGIC, TAG_END, TAG_FRAME};

	/// A whole response, taken apart and checked against its digest.
	pub(crate) struct Response {
		pub(crate) version: KeyspaceVersion,
		pub(crate) frames: Vec<(Vec<u8>, Vec<u8>)>,
	}

	pub(crate) fn decode(bytes: &[u8]) -> Result<Response> {
		ensure!(bytes.len() > DIGEST_LEN, "the body is shorter than a digest");
		let (body, digest) = bytes.split_at(bytes.len() - DIGEST_LEN);
		ensure!(blake3::hash(body).as_bytes() == digest, "the digest does not match the body");
		let Some(rest) = body.strip_prefix(MAGIC.as_slice()) else {
			bail!("the body does not open with the magic bytes");
		};
		let Some((&format, rest)) = rest.split_first() else {
			bail!("the format byte is missing");
		};
		ensure!(format == FORMAT, "unknown format {format}");
		let (header, mut rest) = take(rest)?;
		let version = serde_json::from_slice(header)?;
		let mut frames = Vec::new();
		loop {
			let Some((&tag, next)) = rest.split_first() else {
				bail!("the frames end without an end tag");
			};
			match tag {
				TAG_END => {
					ensure!(next.is_empty(), "bytes follow the end tag");
					break;
				}
				TAG_FRAME => {
					let (key, next) = take(next)?;
					let (value, next) = take(next)?;
					frames.push((key.to_vec(), value.to_vec()));
					rest = next;
				}
				other => bail!("unknown tag {other}"),
			}
		}
		Ok(Response {
			version,
			frames,
		})
	}

	fn take(input: &[u8]) -> Result<(&[u8], &[u8])> {
		let Some((len, rest)) = input.split_first_chunk::<4>() else {
			bail!("a length is truncated");
		};
		let len = u32::from_le_bytes(*len) as usize;
		ensure!(rest.len() >= len, "a field is truncated");
		Ok(rest.split_at(len))
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;
	use std::sync::atomic::{AtomicBool, Ordering};

	use axum::http::Request;
	use futures::StreamExt;
	use surrealdb_core::dbs::Session;
	use surrealdb_core::kvs::copy::VERSION_KEY;
	use surrealdb_rpc::capabilities::{Capabilities, Targets};
	use tower::ServiceExt;

	use super::*;
	use crate::ntw::Readiness;
	use crate::ntw::client_ip::ClientIp;

	/// Runs a request against `ds` the way the handler does once the caller is
	/// authorised, and collects the body.
	pub(super) async fn request(
		ds: &Datastore,
		after: Option<Vec<u8>>,
		latest_only: bool,
	) -> Result<Option<Vec<u8>>> {
		let Opened::Stream(body) = open(ds, after, latest_only).await? else {
			return Ok(None);
		};
		Ok(Some(collect(body).await?))
	}

	pub(super) async fn collect(body: Body) -> Result<Vec<u8>> {
		let mut stream = body.into_data_stream();
		let mut bytes = Vec::new();
		while let Some(chunk) = stream.next().await {
			bytes.extend_from_slice(&chunk.map_err(|err| anyhow!("{err}"))?);
		}
		Ok(bytes)
	}

	async fn pull(ds: &Datastore, after: Option<Vec<u8>>) -> Result<wire::Response> {
		let body = request(ds, after, false).await?.expect("a memory store keeps no history");
		wire::decode(&body)
	}

	/// Writes raw keys and values in one transaction.
	pub(super) async fn write(ds: &Datastore, rows: &[(&[u8], Vec<u8>)]) -> Result<()> {
		let tx = ds.transaction(TransactionType::Write).await?;
		set_all(&tx, rows.iter().map(|(key, value)| (key.to_vec(), value.clone()))).await?;
		tx.commit().await?;
		Ok(())
	}

	/// Writes raw keys and values in `tx`.
	pub(super) async fn set_all(
		tx: &Transaction,
		rows: impl IntoIterator<Item = (Vec<u8>, Vec<u8>)>,
	) -> Result<()> {
		for (key, value) in rows {
			tx.set(Key::from(key), value).await?;
		}
		Ok(())
	}

	/// A memory datastore holding real catalog and record keys, a value larger
	/// than one chunk, and the bootstrap sentinel a store can carry as residue.
	pub(super) async fn seeded() -> Result<Arc<Datastore>> {
		let ds = Datastore::builder().without_maintenance_tasks().build_with_path("memory").await?;
		ds.check_version().await?;
		let session = Session::owner().with_ns("t").with_db("t");
		let mut sql = String::from("DEFINE NAMESPACE t; DEFINE DATABASE t; DEFINE TABLE item;");
		for n in 0..40 {
			sql.push_str(&format!("CREATE item:{n} SET n = {n}, text = 'row {n}';"));
		}
		sql.push_str(&format!("CREATE item:big SET text = '{}';", "x".repeat(CHUNK_BYTES + 10)));
		for result in ds.execute(&sql, &session, None).await? {
			result.result.map_err(|err| anyhow!("seeding failed: {err}"))?;
		}
		let tx = ds.transaction(TransactionType::Write).await?;
		tx.set_key(
			&surrealdb_datastore::key::schema::BootstrapKey {},
			&surrealdb_datastore::version::MajorVersion::latest(),
		)
		.await?;
		tx.commit().await?;
		Ok(ds)
	}

	/// Every key and value the store holds below `0xff`, read in one scan.
	pub(super) async fn whole_keyspace(ds: &Datastore) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
		let tx = ds.transaction(TransactionType::Read).await?;
		let all = tx.scan_raw(copy::keyspace(), u32::MAX, 0, None).await;
		tx.cancel().await?;
		all
	}

	/// What a copy must carry: every key but the sentinel, with the version key
	/// moved to the end.
	pub(super) fn copied(mut keyspace: Vec<(Vec<u8>, Vec<u8>)>) -> Vec<(Vec<u8>, Vec<u8>)> {
		let at = keyspace.iter().position(|(key, _)| key == VERSION_KEY);
		let version = at.map(|at| keyspace.remove(at));
		keyspace.retain(|(key, _)| key != copy::BOOTSTRAP_KEY);
		keyspace.extend(version);
		keyspace
	}

	#[tokio::test]
	async fn a_stream_carries_the_keyspace_with_the_version_key_last() -> Result<()> {
		let ds = seeded().await?;
		let keyspace = whole_keyspace(&ds).await?;
		assert!(keyspace.len() > 40, "the seed did not write a keyspace worth streaming");
		assert!(keyspace.iter().any(|(key, _)| key == copy::BOOTSTRAP_KEY));
		assert!(keyspace.iter().any(|(_, value)| value.len() > CHUNK_BYTES));
		let outside_the_root: Vec<&[u8]> = keyspace
			.iter()
			.map(|(key, _)| key.as_slice())
			.take_while(|key| !key.starts_with(b"/"))
			.collect();
		assert!(
			outside_the_root.contains(&copy::BOOTSTRAP_KEY)
				&& outside_the_root.contains(&VERSION_KEY),
			"the sentinel and the version key open the keyspace, so a stream in key order would \
			 send them first"
		);

		let response = pull(&ds, None).await?;
		assert_eq!(response.frames, copied(keyspace));
		assert_eq!(response.frames.last().map(|(key, _)| key.as_slice()), Some(VERSION_KEY));
		assert_eq!(
			response.frames.iter().filter(|(key, _)| key == VERSION_KEY).count(),
			1,
			"the version key was sent more than once"
		);
		assert!(response.frames.iter().all(|(key, _)| key != copy::BOOTSTRAP_KEY));
		response.version.check()?;
		Ok(())
	}

	#[tokio::test]
	async fn a_resumed_stream_carries_what_follows_the_cursor_and_the_version_key() -> Result<()> {
		let ds = seeded().await?;
		let expected = copied(whole_keyspace(&ds).await?);
		let (ordered, version) = expected.split_at(expected.len() - 1);
		for cut in [0, 1, ordered.len() / 2, ordered.len() - 1] {
			let after = ordered[cut].0.clone();
			let response = pull(&ds, Some(after)).await?;
			let mut resumed = ordered[cut + 1..].to_vec();
			resumed.extend_from_slice(version);
			assert_eq!(response.frames, resumed, "resumed after frame {cut}");
		}
		Ok(())
	}

	/// A cursor names a position, not a stored key: one that no row carries still
	/// resumes at the next key in order, and the version key is not skipped when
	/// the cursor stands on or before it.
	#[tokio::test]
	async fn a_cursor_between_keys_resumes_at_the_next_key() -> Result<()> {
		let ds = seeded().await?;
		let expected = copied(whole_keyspace(&ds).await?);
		let (ordered, version) = expected.split_at(expected.len() - 1);
		let mut after = ordered[3].0.clone();
		after.extend_from_slice(&[0x00; 7]);
		let mut resumed = ordered[4..].to_vec();
		resumed.extend_from_slice(version);
		assert_eq!(pull(&ds, Some(after)).await?.frames, resumed);
		for after in [VERSION_KEY.to_vec(), copy::BOOTSTRAP_KEY.to_vec(), vec![0x00]] {
			let response = pull(&ds, Some(after.clone())).await?;
			assert_eq!(
				response.frames.last().map(|(key, _)| key.as_slice()),
				Some(VERSION_KEY),
				"after {after:?}"
			);
		}
		Ok(())
	}

	#[tokio::test]
	async fn a_cursor_past_the_copied_range_yields_only_the_version_key() -> Result<()> {
		let ds = seeded().await?;
		for after in [vec![0xff], vec![0xff, 0x01]] {
			let response = pull(&ds, Some(after)).await?;
			let keys: Vec<&[u8]> = response.frames.iter().map(|(key, _)| key.as_slice()).collect();
			assert_eq!(keys, [VERSION_KEY]);
		}
		Ok(())
	}

	/// State a composer keeps at or above `0xff` is stored but never served, so it
	/// cannot be exported into a second copy.
	#[tokio::test]
	async fn keys_at_or_above_the_ceiling_are_stored_and_never_served() -> Result<()> {
		let ds = seeded().await?;
		let expected = copied(whole_keyspace(&ds).await?);
		let tx = ds.transaction(TransactionType::Write).await?;
		for key in [&b"\xffmigrate/done"[..], &[0xff][..], &[0xff, 0xff][..]] {
			tx.set(Key::from(key.to_vec()), b"state".to_vec()).await?;
		}
		tx.commit().await?;
		let response = pull(&ds, None).await?;
		assert_eq!(response.frames, expected);
		Ok(())
	}

	/// The stream reads one snapshot: a write committed after it opened is not in
	/// it, wherever in key order the write lands, and neither is an overwrite of a
	/// value the stream has yet to reach. The source holds more than the response
	/// buffers, so the stream is still being read when the writes commit.
	#[tokio::test]
	async fn a_write_after_the_stream_opens_is_not_in_it() -> Result<()> {
		let ds = seeded().await?;
		let big = vec![b'y'; CHUNK_BYTES + 10];
		let tx = ds.transaction(TransactionType::Write).await?;
		set_all(&tx, (0..6).map(|n| (format!("/zz-big-{n}").into_bytes(), big.clone()))).await?;
		tx.commit().await?;
		let expected = copied(whole_keyspace(&ds).await?);

		let Opened::Stream(body) = open(&ds, None, false).await? else {
			panic!("a memory store keeps no history");
		};
		write(
			&ds,
			&[
				(b"/zz-late", b"late".to_vec()),
				(b"/zz-big-5", b"overwritten".to_vec()),
				(VERSION_KEY, vec![0, 9]),
			],
		)
		.await?;
		assert_eq!(wire::decode(&collect(body).await?)?.frames, expected);
		Ok(())
	}

	/// A keyspace of many more rows than one cursor call visits, in values small
	/// enough that no chunk fills until the end, is carried whole and in order,
	/// from the start and from a cursor inside it.
	#[tokio::test]
	async fn a_keyspace_larger_than_a_scan_page_is_carried_whole() -> Result<()> {
		let ds = seeded().await?;
		let tx = ds.transaction(TransactionType::Write).await?;
		let rows = (0..4 * SCAN_ROWS as usize + 17)
			.map(|n| (format!("/zz-row-{n:05}").into_bytes(), format!("value {n}").into_bytes()));
		set_all(&tx, rows).await?;
		tx.commit().await?;
		let expected = copied(whole_keyspace(&ds).await?);
		assert!(expected.len() > 4 * SCAN_ROWS as usize);
		assert_eq!(pull(&ds, None).await?.frames, expected);
		let (ordered, version) = expected.split_at(expected.len() - 1);
		for cut in [SCAN_ROWS as usize - 1, SCAN_ROWS as usize, 2 * SCAN_ROWS as usize + 1] {
			let mut resumed = ordered[cut + 1..].to_vec();
			resumed.extend_from_slice(version);
			let response = pull(&ds, Some(ordered[cut].0.clone())).await?;
			assert_eq!(response.frames, resumed, "resumed after frame {cut}");
		}
		Ok(())
	}

	/// A response is cut into chunks of about [`CHUNK_BYTES`], so what it holds
	/// in memory is bounded by the chunk size and not by the keyspace.
	#[tokio::test]
	async fn a_response_is_cut_into_bounded_chunks() -> Result<()> {
		let ds = seeded().await?;
		let big = vec![b'y'; CHUNK_BYTES + 10];
		let tx = ds.transaction(TransactionType::Write).await?;
		set_all(&tx, (0..12).map(|n| (format!("/zz-big-{n:02}").into_bytes(), big.clone())))
			.await?;
		tx.commit().await?;
		let Opened::Stream(body) = open(&ds, None, false).await? else {
			panic!("a memory store keeps no history");
		};
		let mut stream = body.into_data_stream();
		let mut chunks = 0;
		let mut bytes = Vec::new();
		while let Some(chunk) = stream.next().await {
			let chunk = chunk.map_err(|err| anyhow!("{err}"))?;
			assert!(
				chunk.len() < CHUNK_BYTES + big.len() + 64,
				"a chunk held {} bytes",
				chunk.len()
			);
			bytes.extend_from_slice(&chunk);
			chunks += 1;
		}
		assert!(chunks > 12, "the response came in {chunks} chunks");
		assert_eq!(wire::decode(&bytes)?.frames.len(), copied(whole_keyspace(&ds).await?).len());
		Ok(())
	}

	/// A reader that stops reading ends the scan and releases its transaction.
	#[tokio::test]
	async fn a_dropped_stream_releases_its_transaction() -> Result<()> {
		let ds = seeded().await?;
		let Opened::Stream(body) = open(&ds, None, false).await? else {
			panic!("a memory store keeps no history");
		};
		let mut stream = body.into_data_stream();
		assert!(stream.next().await.is_some());
		drop(stream);
		tokio::time::sleep(std::time::Duration::from_millis(100)).await;
		// The datastore still answers, and serves the whole keyspace again
		assert_eq!(pull(&ds, None).await?.frames, copied(whole_keyspace(&ds).await?));
		Ok(())
	}

	#[tokio::test]
	async fn a_body_cut_short_or_changed_does_not_verify() -> Result<()> {
		let ds = seeded().await?;
		let body = request(&ds, None, false).await?.unwrap();
		wire::decode(&body)?;
		assert!(wire::decode(&body[..body.len() - 1]).is_err(), "a truncated body verified");
		assert!(
			wire::decode(&body[..body.len() - DIGEST_LEN - 1]).is_err(),
			"a body without its end tag verified"
		);
		let mut changed = body;
		changed[MAGIC.len() + 10] ^= 0x01;
		assert!(wire::decode(&changed).is_err(), "a changed byte verified");
		Ok(())
	}

	/// A reader of the format accepts a body only when all of it is there and
	/// unchanged. Every proper prefix of a response is refused, and so is every
	/// response with a byte changed, among them the end tag the digest follows.
	#[tokio::test]
	async fn a_truncated_or_changed_body_is_not_accepted() -> Result<()> {
		let ds = Datastore::builder().without_maintenance_tasks().build_with_path("memory").await?;
		ds.check_version().await?;
		write(&ds, &[(b"/a", b"one".to_vec()), (b"/b", vec![0xff, 0x00, 0xff])]).await?;
		let body = request(&ds, None, false).await?.expect("a memory store keeps no history");
		assert!(wire::decode(&body)?.frames.len() >= 3);
		for len in 0..body.len() {
			assert!(wire::decode(&body[..len]).is_err(), "a body cut to {len} bytes verified");
		}
		for at in 0..body.len() {
			let mut changed = body.clone();
			changed[at] ^= 0x01;
			assert!(wire::decode(&changed).is_err(), "a body with byte {at} changed verified");
		}
		let mut extended = body;
		extended.push(0);
		assert!(wire::decode(&extended).is_err(), "a body with a byte added verified");
		Ok(())
	}

	/// The digest is the BLAKE3 of the framed bytes exactly as sent, so the byte
	/// that ends the frames is covered and a frame boundary cannot be moved.
	#[tokio::test]
	async fn the_digest_covers_the_framed_bytes() -> Result<()> {
		let ds = seeded().await?;
		let body = request(&ds, None, false).await?.expect("a memory store keeps no history");
		let (framed, digest) = body.split_at(body.len() - DIGEST_LEN);
		assert_eq!(blake3::hash(framed).as_bytes(), digest);
		assert_eq!(framed.last(), Some(&TAG_END), "the end tag is the last byte hashed");
		assert!(framed.starts_with(MAGIC));
		assert_eq!(framed[MAGIC.len()], FORMAT);
		// The same bytes with the end tag altered are a different digest
		let mut moved = framed.to_vec();
		let tag = moved.len() - 1;
		moved[tag] = TAG_FRAME;
		assert_ne!(blake3::hash(&moved).as_bytes(), digest);
		Ok(())
	}

	/// The header describes the source in the snapshot the frames come from, so a
	/// target can refuse a source it could not start from before writing a key.
	#[tokio::test]
	async fn the_header_names_a_migration_this_build_lacks() -> Result<()> {
		use surrealdb_datastore::key::schema::MigrationKey;
		use surrealdb_kvs::key::KVKey;

		let ds = seeded().await?;
		pull(&ds, None).await?.version.check()?;
		let tx = ds.transaction(TransactionType::Write).await?;
		tx.set(MigrationKey::new(u32::MAX).encode_key()?, Vec::new()).await?;
		tx.commit().await?;
		let response = pull(&ds, None).await?;
		assert!(response.version.migrations.contains(&u32::MAX));
		let err = response.version.check().unwrap_err();
		assert!(err.to_string().contains("cannot be read by this one"), "{err}");
		// A ledger entry is a key like any other, so it is also carried
		let entry = MigrationKey::new(u32::MAX).encode_key()?;
		assert!(response.frames.iter().any(|(key, _)| key.as_slice() == &*entry));
		Ok(())
	}

	/// The header is the JSON of the keyspace description, length-prefixed right
	/// after the format byte, with the first frame behind it.
	#[tokio::test]
	async fn the_header_is_length_prefixed_json() -> Result<()> {
		let ds = seeded().await?;
		let body = request(&ds, None, false).await?.expect("a memory store keeps no history");
		let described = wire::decode(&body)?.version;
		let rest = &body[MAGIC.len() + 1..];
		let len = u32::from_le_bytes(rest[..4].try_into()?) as usize;
		assert_eq!(&rest[4..4 + len], serde_json::to_vec(&described)?.as_slice());
		assert_eq!(rest[4 + len], TAG_FRAME, "the first frame follows the header");
		Ok(())
	}

	#[tokio::test]
	async fn an_empty_store_streams_a_header_and_no_frames() -> Result<()> {
		// Built without startup transactions, which would record a feature level
		let ds =
			Datastore::builder().without_startup_transactions().build_with_path("memory").await?;
		let response = pull(&ds, None).await?;
		assert!(response.frames.is_empty());
		assert_eq!(response.version, KeyspaceVersion::default());
		Ok(())
	}

	#[test]
	fn hex_cursors_decode_in_either_case_and_bad_ones_are_refused() {
		assert_eq!(decode_hex("00ff2Ab1").unwrap(), [0x00, 0xff, 0x2a, 0xb1]);
		assert_eq!(decode_hex("").unwrap(), Vec::<u8>::new());
		assert!(decode_hex("abc").is_err());
		assert!(decode_hex("zz").is_err());
		assert!(decode_hex("0g").is_err());
	}

	#[test]
	fn only_the_root_owner_may_read_the_stored_bytes() {
		assert_eq!(authorise(&Session::owner()), Ok(()));
		assert_eq!(authorise(&Session::editor()), Err(StatusCode::FORBIDDEN));
		assert_eq!(authorise(&Session::viewer()), Err(StatusCode::FORBIDDEN));
		assert_eq!(authorise(&Session::default()), Err(StatusCode::UNAUTHORIZED));
	}

	pub(super) async fn datastore_with(caps: Capabilities) -> Result<Arc<Datastore>> {
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_capabilities(caps)
			.build_with_path("memory")
			.await?;
		ds.check_version().await?;
		Ok(ds)
	}

	pub(super) fn kvexport_allowed() -> Capabilities {
		Capabilities::default()
			.with_experimental(Targets::Some([ExperimentalTarget::KvExport].into()))
	}

	#[tokio::test]
	async fn the_route_is_off_unless_its_capability_is_enabled() -> Result<()> {
		let ds = Datastore::builder().without_maintenance_tasks().build_with_path("memory").await?;
		assert!(!enabled(&ds), "the route answered with the default capabilities");
		ds.set_capabilities(
			Capabilities::default()
				.with_experimental(Targets::Some([ExperimentalTarget::KvExport].into())),
		)?;
		assert!(enabled(&ds));
		ds.set_capabilities(
			Capabilities::default()
				.with_experimental(Targets::Some([ExperimentalTarget::KvExport].into()))
				.without_http_routes(Targets::Some([RouteTarget::KvExport].into())),
		)?;
		assert!(!enabled(&ds), "denying the route target did not turn the route off");
		Ok(())
	}

	/// Whether a datastore opened with `caps` serves the route.
	async fn enabled_with(caps: Capabilities) -> Result<bool> {
		let ds = datastore_with(caps).await?;
		Ok(enabled(&ds))
	}

	/// Nothing but the capability for this route turns it on, and nothing but its
	/// own route target turns it off.
	#[tokio::test]
	async fn no_other_capability_turns_the_route_on_or_off() -> Result<()> {
		assert!(!enabled_with(Capabilities::all()).await?, "`all` enabled the route");
		let other = Capabilities::default()
			.with_experimental(Targets::Some([ExperimentalTarget::Surrealism].into()));
		assert!(!enabled_with(other).await?, "another experimental target enabled it");
		let denied_experimental = kvexport_allowed()
			.without_experimental(Targets::Some([ExperimentalTarget::KvExport].into()));
		assert!(!enabled_with(denied_experimental).await?, "denying the capability left it on");
		// Denying the SurrealQL export does not deny this route
		let export_denied =
			kvexport_allowed().without_http_routes(Targets::Some([RouteTarget::Export].into()));
		assert!(enabled_with(export_denied).await?);
		Ok(())
	}

	/// Answers a request as the route does once the layers that authenticate it
	/// have named its session.
	async fn respond(ds: &Arc<Datastore>, session: &Session, body: Body) -> Response {
		let state = AppState {
			client_ip: ClientIp::None,
			datastore: Arc::clone(ds),
			metrics_observer: None,
			readiness: Readiness {
				ready: Arc::new(AtomicBool::new(true)),
				max_heartbeat_age: None,
			},
		};
		router::<Shutdown>()
			.with_state(Shutdown::default())
			.layer(Extension(state))
			.layer(Extension(session.clone()))
			.oneshot(Request::post("/kvexport").body(body).unwrap())
			.await
			.unwrap()
	}

	/// A body that reports when it is read.
	fn watched_body(read: &Arc<AtomicBool>) -> Body {
		let read = Arc::clone(read);
		Body::from_stream(futures::stream::once(async move {
			read.store(true, Ordering::SeqCst);
			Ok::<_, std::io::Error>(Bytes::from_static(b"{}"))
		}))
	}

	/// The request body is read only for a caller whose request may be served.
	#[tokio::test]
	async fn the_body_is_not_read_before_the_caller_is_authorised() -> Result<()> {
		let enabled_ds = datastore_with(kvexport_allowed()).await?;
		let disabled_ds = datastore_with(Capabilities::default()).await?;
		for (ds, session, status) in [
			(&enabled_ds, Session::default(), StatusCode::UNAUTHORIZED),
			(&enabled_ds, Session::viewer(), StatusCode::FORBIDDEN),
			(&enabled_ds, Session::editor(), StatusCode::FORBIDDEN),
			(&disabled_ds, Session::owner(), StatusCode::FORBIDDEN),
			(&disabled_ds, Session::default(), StatusCode::FORBIDDEN),
		] {
			let read = Arc::new(AtomicBool::new(false));
			let response = respond(ds, &session, watched_body(&read)).await;
			assert_eq!(response.status(), status);
			assert!(!read.load(Ordering::SeqCst), "the body was read for a refused caller");
		}
		let read = Arc::new(AtomicBool::new(false));
		let response = respond(&enabled_ds, &Session::owner(), watched_body(&read)).await;
		assert_eq!(response.status(), StatusCode::OK);
		assert!(read.load(Ordering::SeqCst));
		Ok(())
	}

	/// A body over the route's own limit is refused, and a cursor longer than the
	/// 2 MiB default body limit is not.
	#[tokio::test]
	async fn the_request_is_bounded_by_the_route_and_not_by_the_default_limit() -> Result<()> {
		let ds = datastore_with(kvexport_allowed()).await?;
		let session = Session::owner();
		let long = format!(r#"{{"after":"{}"}}"#, "ab".repeat(3 * 1024 * 1024));
		assert!(long.len() > 2 * 1024 * 1024, "the request is under the default body limit");
		assert!(long.len() < MAX_REQUEST_BYTES);
		let response = respond(&ds, &session, Body::from(long)).await;
		assert_eq!(response.status(), StatusCode::OK);

		// One chunk, shared, sent until the limit is passed
		let chunk = Bytes::from(vec![b' '; 1024 * 1024]);
		let chunks = MAX_REQUEST_BYTES / chunk.len() + 1;
		let body = Body::from_stream(futures::stream::iter(
			(0..chunks).map(move |_| Ok::<_, std::io::Error>(chunk.clone())),
		));
		let response = respond(&ds, &session, body).await;
		assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
		Ok(())
	}

	#[tokio::test]
	async fn a_request_that_cannot_name_a_cursor_is_refused_whole() -> Result<()> {
		let ds = datastore_with(kvexport_allowed()).await?;
		let session = Session::owner();
		for body in [
			r#"{"after":"abc"}"#,
			r#"{"after":"zz"}"#,
			r#"{"after":7}"#,
			r#"{"latest_only":"yes"}"#,
			r#"{"limit_keys":10}"#,
			r#"["after"]"#,
			"not json",
		] {
			let response = respond(&ds, &session, Body::from(body)).await;
			assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
		}
		for body in ["", "{}", r#"{"after":null}"#, r#"{"after":"","latest_only":false}"#] {
			let response = respond(&ds, &session, Body::from(body)).await;
			assert_eq!(response.status(), StatusCode::OK, "{body}");
		}
		Ok(())
	}

	/// A datastore on disk that keeps every version of a key, which is what a copy
	/// of its latest values drops. Backends that keep no history, the memory one
	/// among them, refuse to be opened as one.
	#[cfg(feature = "storage-surrealkv")]
	async fn versioned() -> Result<(tempfile::TempDir, Arc<Datastore>)> {
		let dir = tempfile::tempdir()?;
		let path = format!("surrealkv://{}?versioned=true", dir.path().display());
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_capabilities(kvexport_allowed())
			.build_with_path(&path)
			.await?;
		ds.check_version().await?;
		Ok((dir, ds))
	}

	#[cfg(feature = "storage-surrealkv")]
	#[tokio::test]
	async fn a_store_that_keeps_history_is_refused_unless_the_caller_accepts_its_loss() -> Result<()>
	{
		let (_dir, ds) = versioned().await?;
		assert!(copy::keeps_history(&ds).await?);
		assert!(matches!(open(&ds, None, false).await?, Opened::KeepsHistory));
		let body = request(&ds, None, true).await?.expect("latest_only was sent");
		let response = wire::decode(&body)?;
		assert_eq!(response.frames.last().map(|(key, _)| key.as_slice()), Some(VERSION_KEY));
		response.version.check()?;
		Ok(())
	}

	/// With `latest_only` the stream is what a store that keeps no history would
	/// serve for the same latest values: one frame per live key, holding its
	/// newest value, and none for a key that was written and then deleted.
	#[cfg(feature = "storage-surrealkv")]
	#[tokio::test]
	async fn latest_only_carries_each_keys_newest_value_and_nothing_older() -> Result<()> {
		let (_dir, ds) = versioned().await?;
		write(&ds, &[(b"/zz-kept", b"first".to_vec()), (b"/zz-gone", b"first".to_vec())]).await?;
		write(&ds, &[(b"/zz-kept", b"second".to_vec())]).await?;
		let pause = std::time::Duration::from_millis(20);
		tokio::time::sleep(pause).await;
		let before = web_time::SystemTime::now().duration_since(web_time::UNIX_EPOCH)?;
		tokio::time::sleep(pause).await;
		let tx = ds.transaction(TransactionType::Write).await?;
		tx.del(Key::from(b"/zz-gone".to_vec())).await?;
		tx.set(Key::from(b"/zz-kept".to_vec()), b"third".to_vec()).await?;
		tx.commit().await?;

		// The history is there for the stream to drop: at a moment before the
		// last write, the deleted key is still stored, and so is the older value.
		// A version is a count of nanoseconds since the Unix epoch.
		let version = u64::try_from(before.as_nanos())?;
		let tx = ds.transaction(TransactionType::Read).await?;
		let past_gone = tx.get(Key::from(b"/zz-gone".to_vec()), Some(version)).await;
		let past_kept = tx.get(Key::from(b"/zz-kept".to_vec()), Some(version)).await;
		tx.cancel().await?;
		assert_eq!(past_gone?.as_deref(), Some(b"first".as_slice()));
		assert_eq!(past_kept?.as_deref(), Some(b"second".as_slice()));

		let body = request(&ds, None, true).await?.expect("latest_only was sent");
		let response = wire::decode(&body)?;
		let kept: Vec<&[u8]> = response
			.frames
			.iter()
			.filter(|(key, _)| key == b"/zz-kept")
			.map(|(_, value)| value.as_slice())
			.collect();
		assert_eq!(kept, [b"third".as_slice()]);
		assert!(response.frames.iter().all(|(key, _)| key != b"/zz-gone"));
		assert_eq!(response.frames, copied(whole_keyspace(&ds).await?));
		let mut ordered: Vec<&[u8]> =
			response.frames.iter().map(|(key, _)| key.as_slice()).collect();
		ordered.pop();
		assert!(ordered.windows(2).all(|pair| pair[0] < pair[1]), "a key was sent twice");
		Ok(())
	}

	#[cfg(feature = "storage-surrealkv")]
	#[tokio::test]
	async fn the_route_answers_a_store_that_keeps_history_with_a_conflict_unless_latest_only()
	-> Result<()> {
		let (_dir, ds) = versioned().await?;
		let session = Session::owner();
		for body in ["", "{}", r#"{"latest_only":false}"#, r#"{"after":"00"}"#] {
			let response = respond(&ds, &session, Body::from(body)).await;
			assert_eq!(response.status(), StatusCode::CONFLICT, "{body}");
			let text = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
			assert!(String::from_utf8_lossy(&text).contains("latest_only"), "{body}");
		}
		let latest = Body::from(r#"{"latest_only":true}"#);
		let response = respond(&ds, &session, latest).await;
		assert_eq!(response.status(), StatusCode::OK);
		assert_eq!(response.headers()[axum::http::header::CONTENT_TYPE], CONTENT_TYPE);
		let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
		let response = wire::decode(&body)?;
		assert_eq!(response.frames.last().map(|(key, _)| key.as_slice()), Some(VERSION_KEY));
		Ok(())
	}
}
