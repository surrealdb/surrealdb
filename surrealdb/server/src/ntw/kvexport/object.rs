//! The objects an export writes: chunks of consecutive frames and the manifest
//! that describes them. The parent module documents the format.
//!
//! [`Export::run`] reads one snapshot through the same [`scan`] a response is
//! written from, cuts it into chunks, streams each chunk to the destination as it
//! is read, and writes the manifest last. Nothing is spooled to disk and a chunk
//! is never held whole: a chunk's frames flow through a bounded channel into the
//! destination's streamed put, so what a chunk holds does not depend on the chunk
//! size. What does grow is the list of chunk records, which [`super::MAX_CHUNKS`]
//! bounds in number and [`super::MAX_MANIFEST_BYTES`] in size.
//!
//! A chunk that fails to upload is read again from the same snapshot, starting
//! after the last key of the chunk before it, which carries exactly the keys the
//! first attempt did.
//!
//! An export is stopped through its [`Export::stop`] token, never by dropping
//! it, so that every write it has made to the destination has ended when it
//! returns. It looks at the token before each step, and while a chunk is being
//! written the chunk's body ends with an error once the token is cancelled, which
//! makes the destination abandon the object (a multipart upload is aborted, and
//! the abort answered) rather than complete it. A request whose body has been
//! sent whole, such as an object small enough for one request, runs to its
//! response. The check for an earlier manifest writes nothing, and a stop
//! abandons it. The export then ends with [`Failure::Stopped`].

use std::cmp::Reverse;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use common::time::sleep;
use futures::StreamExt;
use futures::stream::BoxStream;
use serde::Serialize;
use surrealdb_core::buc::backend_url::BackendUrl;
use surrealdb_core::buc::store::{ObjectKey, ObjectStore, PutCondition};
use surrealdb_core::kvs::copy::{self, KeyRole, KeyspaceVersion};
use surrealdb_datastore::Transaction;
use surrealdb_kvs::Key;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use super::{
	CHANNEL_DEPTH, CHUNK_ATTEMPTS, DIGEST_LEN, Flow, Frames, SEND_BYTES, TAG_END, encode_hex,
	frame_len, header_json, put_frame, put_header, range_after, scan,
};

/// The `format` the manifest declares.
pub(super) const MANIFEST_FORMAT: u32 = 1;

/// The text that stands where a secret was.
pub(super) const REDACTED: &str = "[REDACTED]";

/// Where an export's objects go.
///
/// The three operations an export needs of an object store, so the pipeline is
/// written against what it uses and a test can fail or stall them one by one.
#[async_trait]
pub(super) trait Sink: Send + Sync {
	/// Writes `body` as the object `key`, replacing any object there. The object
	/// becomes visible only when the whole body has been written; a body that
	/// yields an error writes nothing.
	async fn put(
		&self,
		key: &str,
		body: BoxStream<'static, Result<Bytes, String>>,
	) -> Result<(), String>;

	/// Whether an object exists at `key`.
	async fn exists(&self, key: &str) -> Result<bool, String>;

	/// Removes the object at `key`. A missing object is not an error.
	async fn delete(&self, key: &str) -> Result<(), String>;
}

/// A [`Sink`] over a bucket backend's object store.
pub(super) struct StoreSink(Arc<dyn ObjectStore>);

impl StoreSink {
	pub(super) fn new(store: Arc<dyn ObjectStore>) -> Self {
		Self(store)
	}
}

#[async_trait]
impl Sink for StoreSink {
	async fn put(
		&self,
		key: &str,
		body: BoxStream<'static, Result<Bytes, String>>,
	) -> Result<(), String> {
		let key = ObjectKey::new(key);
		self.0
			.put_streamed(&key, body, PutCondition::Overwrite.into())
			.await
			.map(|_| ())
			.map_err(|err| err.to_string())
	}

	async fn exists(&self, key: &str) -> Result<bool, String> {
		self.0.exists(&ObjectKey::new(key)).await
	}

	async fn delete(&self, key: &str) -> Result<(), String> {
		self.0.delete(&ObjectKey::new(key)).await
	}
}

/// The query parameters of a destination URL that are shown as written. They
/// name where the objects go and carry no credential. Every other parameter is
/// treated as a secret, so a parameter a backend learns later is hidden until it
/// is listed here.
const SHOWN_PARAMETERS: [&str; 5] =
	["region", "prefix", "anonymous", "use_emulator", "lowercase_paths"];

/// One `name=value` pair of a destination URL's query, as written.
struct Pair {
	name: String,
	value: Option<String>,
}

impl Pair {
	/// Whether the pair is shown as written: the name, read as the backend reads
	/// it, is one of [`SHOWN_PARAMETERS`]. A backend decodes a name and then
	/// compares it exactly, so the comparison is made on the decoded name, case
	/// and all: a name in another case is a parameter no backend applies, and is
	/// hidden like any other.
	fn is_shown(&self) -> bool {
		SHOWN_PARAMETERS.contains(&decoded_name(&self.name).as_str())
	}
}

/// A destination URL taken apart by the parser the bucket backends read it with
/// ([`BackendUrl`]), so the display of a destination and the set of its secrets
/// cannot disagree with a backend about where the authority ends or what is the
/// userinfo: an `@` in the path is the path's. A URL the parser refuses, one with
/// neither an authority nor an absolute path, and one whose host is not a host
/// name, an IPv4 address or a bracketed IPv6 address cannot be told from a
/// credential written in the wrong place, and is not read.
struct Destination {
	/// The scheme and its colon, then `//` when the URL has an authority.
	head: String,
	/// The user name and password, when the authority has a userinfo.
	userinfo: Option<(String, Option<String>)>,
	/// The host and port, then the path.
	location: String,
	query: Vec<Pair>,
	fragment: Option<String>,
}

impl Destination {
	/// Takes `url` apart, or yields `None` when it cannot be read as described on
	/// [`Destination`].
	fn parse(url: &str) -> Option<Self> {
		let url = BackendUrl::parse(url)?;
		let mut head = format!("{}:", url.scheme);
		let mut location = String::new();
		if let Some(host) = &url.host {
			if !is_host(host) {
				return None;
			}
			head.push_str("//");
			location.push_str(host);
			if let Some(port) = url.port {
				location.push(':');
				location.push_str(&port.to_string());
			}
		}
		location.push_str(&url.path);
		let userinfo = url.has_userinfo().then(|| (url.username.clone(), url.password.clone()));
		let query = url
			.query
			.as_deref()
			.unwrap_or_default()
			.split('&')
			.filter(|pair| !pair.is_empty())
			.map(|pair| match pair.split_once('=') {
				Some((name, value)) => Pair {
					name: name.to_owned(),
					value: Some(value.to_owned()),
				},
				None => Pair {
					name: pair.to_owned(),
					value: None,
				},
			})
			.collect();
		Some(Self {
			head,
			userinfo,
			location,
			query,
			fragment: url.fragment,
		})
	}
}

/// Whether `host`, as the URL parser holds it, is empty, a bracketed IPv6
/// address (which the parser has checked), or a host name or IPv4 address:
/// letters, digits, `-`, `.` and `_`. The parser accepts other characters in the
/// host of a URL whose scheme it does not know, and text with one in it is more
/// likely a credential written in the wrong place than a host.
fn is_host(host: &str) -> bool {
	host.starts_with('[')
		|| host
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_'))
}

/// `url` as a URL parser reads it: without the control characters and spaces
/// around it, and without the tabs and line breaks inside it.
fn clean(url: &str) -> String {
	url.trim_matches(|c: char| c <= ' ')
		.chars()
		.filter(|c| !matches!(c, '\t' | '\n' | '\r'))
		.collect()
}

/// Whether `url` names the in-memory backend of the bucket providers: the text
/// `memory`, or a URL whose scheme is `memory` in any case. A path, a bucket or a
/// host that merely starts with or contains `memory` does not.
pub(super) fn names_memory_backend(url: &str) -> bool {
	let url = clean(url);
	url == "memory"
		|| url.split_once(':').is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("memory"))
}

/// The destination URL as the status and the logs show it: the scheme, the host
/// and port, the path, and the parameters in [`SHOWN_PARAMETERS`] as written.
/// The userinfo is `[REDACTED]`, and so is every other parameter, name and value
/// alike, since an operator can write a credential as a parameter's name as well
/// as its value. The fragment is dropped. A string that
/// cannot be read as described on [`Destination`] is shown as `[REDACTED]` whole.
pub(super) fn shown_destination(url: &str) -> String {
	let Some(parts) = Destination::parse(url) else {
		return REDACTED.to_owned();
	};
	let mut shown = parts.head;
	if parts.userinfo.is_some() {
		shown.push_str(REDACTED);
		shown.push('@');
	}
	shown.push_str(&parts.location);
	for (n, pair) in parts.query.iter().enumerate() {
		shown.push(if n == 0 {
			'?'
		} else {
			'&'
		});
		if !pair.is_shown() {
			shown.push_str(REDACTED);
			continue;
		}
		shown.push_str(&pair.name);
		if let Some(value) = &pair.value {
			shown.push('=');
			shown.push_str(value);
		}
	}
	shown
}

/// The secrets an operator wrote into the destination URL, so that no message
/// built from a backend's error can repeat them.
#[derive(Clone, Debug, Default)]
pub(super) struct Secrets(Vec<String>);

impl Secrets {
	/// Collects what [`shown_destination`] hides: the userinfo and its parts, the
	/// fragment, and the name and the value of every parameter not in [`SHOWN_PARAMETERS`],
	/// each as written and as a backend decodes it. A string that
	/// [`shown_destination`] shows as `[REDACTED]` whole is a secret whole, and so
	/// is each run of it between the characters that separate the parts of a URL,
	/// since any of them may be a credential.
	pub(super) fn from_url(url: &str) -> Self {
		let mut values = Vec::new();
		let mut hide = |text: &str| {
			values.push(text.to_owned());
			values.push(percent_decode(text));
			values.push(percent_decode(&text.replace('+', " ")));
		};
		match Destination::parse(url) {
			None => {
				let url = clean(url);
				hide(&url);
				url.split([':', '@', '/', '?', '&', '=', '#']).for_each(&mut hide);
			}
			Some(parts) => {
				if let Some((username, password)) = &parts.userinfo {
					hide(username);
					if let Some(password) = password {
						hide(password);
						hide(&format!("{username}:{password}"));
					}
				}
				if let Some(fragment) = &parts.fragment {
					hide(fragment);
				}
				for pair in parts.query.iter().filter(|pair| !pair.is_shown()) {
					hide(&pair.name);
					if let Some(value) = &pair.value {
						hide(value);
					}
				}
			}
		}
		values.retain(|value| !value.is_empty());
		// Equal values must be adjacent for `dedup` to see them, and a secret that
		// contains another is replaced first, so the shorter one cannot leave
		// the rest of the longer one behind.
		values.sort_unstable();
		values.dedup();
		values.sort_by_key(|value| Reverse(value.len()));
		Self(values)
	}

	/// The secrets, longest first and each once.
	#[cfg(test)]
	pub(super) fn values(&self) -> &[String] {
		&self.0
	}

	/// `text` with every secret replaced.
	///
	/// The text is read once, left to right. At each place, the longest secret
	/// that starts there is replaced, and what replaced it is never read again,
	/// so a secret that is part of `[REDACTED]` cannot match inside a marker.
	pub(super) fn scrub(&self, text: &str) -> String {
		let mut out = String::with_capacity(text.len());
		let mut rest = text;
		loop {
			// Every secret is non-empty, so each match moves past at least one byte.
			let next = self
				.0
				.iter()
				.filter_map(|secret| rest.find(secret.as_str()).map(|at| (at, secret.len())))
				.min_by_key(|&(at, len)| (at, Reverse(len)));
			let Some((at, len)) = next else {
				out.push_str(rest);
				return out;
			};
			out.push_str(&rest[..at]);
			out.push_str(REDACTED);
			rest = &rest[at + len..];
		}
	}
}

/// Whether the query `query` holds a parameter named `name`, with the name read
/// as a backend reads it: `+` as a space and percent escapes decoded. Case is
/// ignored, so no spelling of the name slips past.
pub(super) fn query_names(query: &str, name: &str) -> bool {
	query_parameter_names(query).any(|decoded| decoded.eq_ignore_ascii_case(name))
}

/// Whether the query `query` names one of [`SHOWN_PARAMETERS`] in a case the
/// backends do not read: equal to it when ASCII case is ignored, but not
/// spelled as it is. A backend compares a decoded name exactly, so it ignores
/// such a parameter, while an operator who wrote it means the setting.
pub(super) fn names_miscased_setting(query: &str) -> bool {
	query_parameter_names(query).any(|decoded| {
		!SHOWN_PARAMETERS.contains(&decoded.as_str())
			&& SHOWN_PARAMETERS.iter().any(|shown| shown.eq_ignore_ascii_case(&decoded))
	})
}

/// The settings a backend reads as a flag: on for an empty value, `true` or `1`,
/// and off for anything else.
const FLAG_PARAMETERS: [&str; 2] = ["anonymous", "use_emulator"];

/// Whether the query `query` gives a flag setting among `read` a value the
/// backend would not read as written: one other than empty, `true`, `1`, `false`
/// or `0`, such as `TRUE` or `yes`, which the backend silently takes for off.
pub(super) fn names_unread_flag(query: &str, read: &[&str]) -> bool {
	query.split('&').any(|pair| {
		let (raw_name, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
		let name = decoded_name(raw_name);
		FLAG_PARAMETERS.contains(&name.as_str())
			&& read.contains(&name.as_str())
			&& !matches!(decoded_name(raw_value).as_str(), "" | "true" | "1" | "false" | "0")
	})
}

/// The settings of [`SHOWN_PARAMETERS`] that the backend of `scheme` reads: the
/// folder backend reads only `lowercase_paths`, S3 `prefix`, `region` and
/// `anonymous`, Cloud Storage `prefix` and `anonymous`, and Azure `prefix`,
/// `anonymous` and `use_emulator`. Any other scheme reads none.
pub(super) fn settings_read_by(scheme: &str) -> &'static [&'static str] {
	match scheme {
		"file" => &["lowercase_paths"],
		"s3" | "s3+http" | "s3+https" => &["prefix", "region", "anonymous"],
		"gs" | "gcs" => &["prefix", "anonymous"],
		"az" | "azure" => &["prefix", "anonymous", "use_emulator"],
		_ => &[],
	}
}

/// Whether the query `query` names one of [`SHOWN_PARAMETERS`], decoded and in
/// the spelling a backend reads, that is not among `read`. A backend ignores a
/// setting it does not read, while the status would show it as if it applied.
pub(super) fn names_unread_setting(query: &str, read: &[&str]) -> bool {
	query_parameter_names(query).any(|decoded| {
		SHOWN_PARAMETERS.contains(&decoded.as_str()) && !read.contains(&decoded.as_str())
	})
}

/// Whether the query `query` gives `lowercase_paths` a value the folder backend
/// refuses when it opens the store: it reads only empty, `true` and `false`.
pub(super) fn names_unread_folder_flag(query: &str) -> bool {
	query.split('&').any(|pair| {
		let (raw_name, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
		decoded_name(raw_name) == "lowercase_paths"
			&& !matches!(decoded_name(raw_value).as_str(), "" | "true" | "false")
	})
}

/// Whether the query `query` names, as a backend reads the name, one of
/// [`SHOWN_PARAMETERS`] more than once: the backend reads one of them, while
/// the status shows them all.
pub(super) fn repeats_setting(query: &str) -> bool {
	let mut named = Vec::new();
	query_parameter_names(query).filter(|decoded| SHOWN_PARAMETERS.contains(&decoded.as_str())).any(
		|decoded| {
			let repeated = named.contains(&decoded);
			named.push(decoded);
			repeated
		},
	)
}

/// Whether the query `query` names `name`, as a backend reads the name, with
/// no value: `?name` or `?name=`.
pub(super) fn names_empty(query: &str, name: &str) -> bool {
	query.split('&').any(|pair| {
		let (raw_name, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
		decoded_name(raw_name) == name && raw_value.is_empty()
	})
}

/// Whether the URL path `path` of a `file://` destination starts with a root a
/// folder on Windows is named from: a drive, as in `/C:/exports`
/// (`file:///C:/exports`), or a UNC share, as in `//server/share/exports`
/// (`file:////server/share/exports`).
pub(super) fn names_windows_root(path: &str) -> bool {
	let bytes = path.as_bytes();
	let drive = bytes.len() >= 4
		&& bytes[0] == b'/'
		&& bytes[1].is_ascii_alphabetic()
		&& bytes[2] == b':'
		&& bytes[3] == b'/';
	let share = path.strip_prefix("//").and_then(|rest| rest.split_once('/')).is_some_and(
		|(server, rest)| !server.is_empty() && !rest.split('/').next().unwrap_or("").is_empty(),
	);
	drive || share
}

/// The names of the parameters of the query `query`, each read as a backend
/// reads it.
fn query_parameter_names(query: &str) -> impl Iterator<Item = String> + '_ {
	query.split('&').map(|pair| decoded_name(pair.split_once('=').map_or(pair, |(raw, _)| raw)))
}

/// A parameter name as a backend reads it: `+` as a space and percent escapes
/// decoded.
fn decoded_name(raw: &str) -> String {
	percent_decode(&raw.replace('+', " "))
}

/// The decoding of percent-encoded text, with undecodable escapes left as written.
fn percent_decode(text: &str) -> String {
	let bytes = text.as_bytes();
	let mut out = Vec::with_capacity(bytes.len());
	let mut at = 0;
	while at < bytes.len() {
		let escaped = bytes
			.get(at + 1..at + 3)
			.filter(|_| bytes[at] == b'%')
			.and_then(|hex| std::str::from_utf8(hex).ok())
			.and_then(|hex| u8::from_str_radix(hex, 16).ok());
		match escaped {
			Some(byte) => {
				out.push(byte);
				at += 3;
			}
			None => {
				out.push(bytes[at]);
				at += 1;
			}
		}
	}
	String::from_utf8_lossy(&out).into_owned()
}

/// How an upload that fails is tried again.
#[derive(Clone, Copy, Debug)]
pub(super) struct Retry {
	/// How many times one upload is attempted before the export fails.
	pub(super) attempts: u32,
	/// The delay after the first failure, doubled after each.
	pub(super) base: Duration,
	/// The longest delay.
	pub(super) cap: Duration,
}

impl Default for Retry {
	fn default() -> Self {
		Self {
			attempts: CHUNK_ATTEMPTS,
			base: Duration::from_secs(1),
			cap: Duration::from_secs(30),
		}
	}
}

impl Retry {
	/// The delay that follows the failed attempt `attempt`, counted from 1.
	fn delay(&self, attempt: u32) -> Duration {
		let doublings = attempt.saturating_sub(1).min(16);
		self.base.saturating_mul(1 << doublings).min(self.cap)
	}
}

/// Why an export ended `failed`.
#[derive(Debug)]
pub(super) enum Failure {
	/// The destination already holds a manifest under the export's id.
	Exists,
	/// The destination did not accept an object after every attempt.
	Destination {
		/// What was being written.
		what: String,
		/// How many attempts were made.
		attempts: u32,
	},
	/// The keyspace needs more chunks than an export records.
	TooManyChunks {
		/// The most chunks the export may write.
		limit: usize,
	},
	/// The records of the chunks would take more bytes than an export holds.
	ManifestTooLarge {
		/// The most bytes the records may take.
		limit: usize,
	},
	/// The source could not be read or encoded.
	Source(anyhow::Error),
	/// The export's stop token was cancelled. Whoever cancelled it knows why, and
	/// reports the export's outcome.
	Stopped,
}

impl Failure {
	/// The message the status carries, with `secrets` removed from the source's
	/// error text, which is the one part not written here. The rest is fixed text
	/// and numbers, which a secret that happens to match them must not mangle.
	pub(super) fn scrubbed_message(&self, secrets: &Secrets) -> String {
		match self {
			Self::Source(err) => {
				format!("the source could not be read: {}", secrets.scrub(&err.to_string()))
			}
			Self::Exists
			| Self::Stopped
			| Self::Destination {
				..
			}
			| Self::TooManyChunks {
				..
			}
			| Self::ManifestTooLarge {
				..
			} => self.message(),
		}
	}

	/// The message the status carries. It names what failed and carries none of
	/// the destination's own error text.
	pub(super) fn message(&self) -> String {
		match self {
			Self::Exists => "the destination already holds a manifest for this export id; \
				start a new export under a new id"
				.to_owned(),
			Self::Destination {
				what,
				attempts,
			} => format!("the destination did not accept {what} after {attempts} attempts"),
			Self::TooManyChunks {
				limit,
			} => format!(
				"the export needs more than {limit} chunks; start it again with a larger \
				 chunk_bytes"
			),
			Self::ManifestTooLarge {
				limit,
			} => format!(
				"the manifest of the export would hold more than {limit} bytes of chunk records; \
				 start it again with a larger chunk_bytes"
			),
			Self::Source(err) => format!("the source could not be read: {err}"),
			Self::Stopped => "the export was stopped".to_owned(),
		}
	}
}

/// The outcome of one try of an upload.
enum Attempt {
	/// The destination failed; the upload may be tried again. What the
	/// destination said is not kept: a backend's error can carry its response
	/// body, which may echo a credential the client signed with.
	Retry,
	/// The export cannot go on.
	Fatal(Failure),
}

/// The upload ended before the chunk being read was complete.
#[derive(Debug, Error)]
#[error("the upload ended before the chunk was complete")]
struct UploadEnded;

/// The error a chunk's body ends with when the chunk is abandoned.
const ABANDONED: &str = "the chunk was abandoned";

/// How long an attempt whose read failed waits for its upload to abandon the
/// object before it drops the upload. An upload that reads its body sees the
/// error at once and ends; one that has stopped reading it is not waited on
/// longer than this.
const SOURCE_FAILURE_WAIT: Duration = Duration::from_secs(5);

/// The body of a chunk's upload: the pieces of `pieces` until `stop` is
/// cancelled, then an error, after which it ends.
///
/// The token is cancelled when the export is stopped or the chunk's read fails.
/// It is looked at before each piece, so once it is cancelled the upload's next
/// read is the error, whatever pieces are still queued and whether or not the
/// read that fed them is still running or has dropped its sender. An upload
/// therefore never sees the body end without its trailer once the chunk is
/// abandoned: it sees the error, and abandons the object.
fn until_stopped(
	pieces: BoxStream<'static, Result<Bytes, String>>,
	stop: CancellationToken,
) -> BoxStream<'static, Result<Bytes, String>> {
	futures::stream::unfold(Some((pieces, stop)), |state| async move {
		let (mut pieces, stop) = state?;
		let next = tokio::select! {
			biased;
			() = stop.cancelled() => None,
			piece = pieces.next() => Some(piece),
		};
		match next {
			None => Some((Err(ABANDONED.to_owned()), None)),
			Some(Some(piece)) => Some((piece, Some((pieces, stop)))),
			Some(None) => None,
		}
	})
	.fuse()
	.boxed()
}

/// What an export has written, as of its last completed chunk.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Progress {
	pub(super) keys: u64,
	pub(super) chunks: u64,
	pub(super) bytes: u64,
}

/// The objects an export may have written: the chunks it attempted, which are
/// numbered from 0 with no gap, and the manifest once it attempted that. An
/// attempt is recorded before it starts, since an upload whose acknowledgement
/// is lost may still have stored its object.
#[derive(Debug, Default)]
pub(super) struct Written {
	chunks: AtomicU32,
	manifest: AtomicBool,
}

impl Written {
	fn chunk(&self, index: u32) {
		self.chunks.fetch_max(index.saturating_add(1), Ordering::Relaxed);
	}

	fn manifest(&self) {
		self.manifest.store(true, Ordering::Relaxed);
	}

	/// How many chunks were attempted: chunks `0` to this, exclusive.
	pub(super) fn chunks(&self) -> u32 {
		self.chunks.load(Ordering::Relaxed)
	}

	/// Whether the manifest was attempted.
	pub(super) fn has_manifest(&self) -> bool {
		self.manifest.load(Ordering::Relaxed)
	}

	/// The keys of export `id` that were attempted, in the order they were.
	#[cfg(test)]
	pub(super) fn keys(&self, id: &str) -> Vec<String> {
		let mut keys: Vec<String> = (0..self.chunks()).map(|index| chunk_key(id, index)).collect();
		if self.has_manifest() {
			keys.push(manifest_key(id));
		}
		keys
	}
}

/// A writer that keeps nothing and counts the bytes written to it, which is the
/// serialised size of what is written without holding it.
#[derive(Default)]
struct ByteCount(usize);

impl std::io::Write for ByteCount {
	fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
		self.0 = self.0.saturating_add(buf.len());
		Ok(buf.len())
	}

	fn flush(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}

/// The key of chunk `index` of export `id`, relative to the destination.
pub(super) fn chunk_key(id: &str, index: u32) -> String {
	format!("/{id}/chunks/{index:08}")
}

/// The key of the manifest of export `id`, relative to the destination.
pub(super) fn manifest_key(id: &str) -> String {
	format!("/{id}/manifest.json")
}

/// The manifest of a whole export.
#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(serde::Deserialize))]
pub(super) struct Manifest {
	pub(super) format: u32,
	pub(super) export_id: String,
	pub(super) keyspace_version: KeyspaceVersion,
	pub(super) stream_header: String,
	pub(super) version_key_value: Option<String>,
	pub(super) chunks: Vec<ChunkRecord>,
	pub(super) total_frames: u64,
	pub(super) total_bytes: u64,
	pub(super) total_digest: String,
}

/// The manifest's description of one chunk.
#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(serde::Deserialize))]
pub(super) struct ChunkRecord {
	pub(super) name: String,
	pub(super) first_key: String,
	pub(super) last_key: String,
	pub(super) frames: u64,
	pub(super) bytes: u64,
	pub(super) blake3: String,
}

/// A completed chunk: its record, the key it ended at, and the digest of the
/// whole export as far as it has been written.
struct Chunk {
	first_key: Vec<u8>,
	last_key: Vec<u8>,
	frames: u64,
	/// The size of the chunk object, trailer included.
	bytes: u64,
	/// The digest in the chunk's trailer.
	digest: [u8; DIGEST_LEN],
	/// Whether the scan ended because the chunk closed, rather than because the
	/// keyspace did. Nothing follows a chunk that was not closed.
	closed: bool,
	total: blake3::Hasher,
}

/// The chunk being read: it encodes the frames the scan hands over, hashes them,
/// and streams them to the upload.
///
/// A chunk closes at the first frame boundary at or after `target`, and a frame
/// that is itself at least `target` is a chunk of its own.
struct ChunkSink {
	target: u64,
	sender: surrealdb::channel::Sender<Result<Bytes, String>>,
	buffer: BytesMut,
	chunk_hash: blake3::Hasher,
	total_hash: blake3::Hasher,
	frames: u64,
	frame_bytes: u64,
	first_key: Option<Vec<u8>>,
	last_key: Vec<u8>,
	closed: bool,
	/// The read fails at the first frame after this many pieces were sent.
	#[cfg(test)]
	fail_after_pieces: Option<u64>,
	#[cfg(test)]
	pieces: u64,
}

impl ChunkSink {
	/// A chunk that closes at `target` bytes, continuing the digest `total`.
	fn new(
		target: u64,
		sender: surrealdb::channel::Sender<Result<Bytes, String>>,
		total: blake3::Hasher,
	) -> Self {
		Self {
			target,
			sender,
			buffer: BytesMut::with_capacity(SEND_BYTES),
			chunk_hash: blake3::Hasher::new(),
			total_hash: total,
			frames: 0,
			frame_bytes: 0,
			first_key: None,
			last_key: Vec::new(),
			closed: false,
			#[cfg(test)]
			fail_after_pieces: None,
			#[cfg(test)]
			pieces: 0,
		}
	}

	async fn send(&self, piece: Result<Bytes, String>) -> Result<()> {
		self.sender.send(piece).await.map_err(|_| anyhow!(UploadEnded))
	}

	/// Tells the upload to abandon the object, so a partial one is never completed.
	async fn abort(&self, why: &str) {
		// The send fails only when the receiver is gone, which means the upload has
		// already ended or failed and has nothing left to abandon, so there is no
		// one to tell and nothing to handle.
		let _ = self.sender.send(Err(why.to_owned())).await;
	}

	/// Ends the chunk: the frames still buffered, then the byte `0` and the
	/// digest of the frame bytes. A chunk of no frames is abandoned and yields
	/// `None`.
	async fn finish(mut self) -> Result<Option<Chunk>> {
		let Some(first_key) = self.first_key.take() else {
			self.abort("the chunk holds no frames").await;
			return Ok(None);
		};
		self.flush_frames().await?;
		let digest = *self.chunk_hash.finalize().as_bytes();
		let mut trailer = Vec::with_capacity(1 + DIGEST_LEN);
		trailer.push(TAG_END);
		trailer.extend_from_slice(&digest);
		self.send(Ok(Bytes::from(trailer))).await?;
		Ok(Some(Chunk {
			first_key,
			last_key: self.last_key,
			frames: self.frames,
			bytes: self.frame_bytes + 1 + DIGEST_LEN as u64,
			digest,
			closed: self.closed,
			total: self.total_hash,
		}))
	}
}

impl Frames for ChunkSink {
	fn take_frame(&mut self, key: &[u8], value: &[u8]) -> Result<Flow> {
		#[cfg(test)]
		if self.fail_after_pieces.is_some_and(|after| self.pieces >= after) {
			anyhow::bail!("injected: the source failed in the middle of a chunk");
		}
		let len = frame_len(key, value) as u64;
		if self.frames > 0 && len >= self.target {
			self.closed = true;
			return Ok(Flow::Decline);
		}
		put_frame(&mut self.buffer, key, value)?;
		if self.first_key.is_none() {
			self.first_key = Some(key.to_vec());
		}
		self.last_key.clear();
		self.last_key.extend_from_slice(key);
		self.frames += 1;
		self.frame_bytes += len;
		Ok(if self.frame_bytes >= self.target {
			self.closed = true;
			Flow::Stop
		} else if self.buffer.len() >= SEND_BYTES {
			Flow::Flush
		} else {
			Flow::Continue
		})
	}

	async fn flush_frames(&mut self) -> Result<()> {
		if self.buffer.is_empty() {
			return Ok(());
		}
		let piece = self.buffer.split().freeze();
		// The piece keeps the buffer it was split from until it is uploaded, so the
		// next piece gets a buffer of its own now rather than by growing one.
		self.buffer.reserve(SEND_BYTES);
		self.chunk_hash.update(&piece);
		self.total_hash.update(&piece);
		#[cfg(test)]
		{
			self.pieces += 1;
		}
		self.send(Ok(piece)).await
	}
}

/// Whether the snapshot `tx` reads holds a data frame after the key `after`, or
/// any frame at all for `None`.
///
/// Only keys are read. [`copy::key_role`] places two keys outside the data, so
/// among the first three keys of the range is a data key if there is one at all.
async fn frame_follows(tx: &Transaction, after: Option<&[u8]>) -> Result<bool, Failure> {
	let Some(range) = range_after(after) else {
		return Ok(false);
	};
	let keys = tx.keys_raw(range, 3, 0, None).await.map_err(Failure::Source)?;
	Ok(keys.iter().any(|key| copy::key_role(key) == KeyRole::Data))
}

/// One export: the snapshot to write, where, and how.
pub(super) struct Export<'a> {
	/// The export's id, which is the first segment of every key it writes.
	pub(super) id: &'a str,
	/// The size a chunk closes at.
	pub(super) chunk_bytes: usize,
	/// The destination.
	pub(super) sink: &'a dyn Sink,
	/// How an upload that fails is tried again.
	pub(super) retry: Retry,
	/// The most chunks the export may write, [`super::MAX_CHUNKS`] for an export a
	/// request starts. The export keeps a record of each chunk until it writes
	/// the manifest, so this bounds what it holds.
	pub(super) max_chunks: usize,
	/// The most bytes the chunk records may take serialised,
	/// [`super::MAX_MANIFEST_BYTES`] for an export a request starts. A record
	/// holds its chunk's first and last keys, so wide keys make records large, and
	/// the count of chunks alone does not bound them.
	pub(super) max_manifest_bytes: usize,
	/// Stops the export when cancelled. The export ends with
	/// [`Failure::Stopped`] once every write it has made has ended, as the module
	/// describes.
	pub(super) stop: &'a CancellationToken,
	/// Fails the read of a chunk at its first frame after this many pieces of it
	/// were sent, as a source does that fails in the middle of a scan.
	#[cfg(test)]
	pub(super) fail_read_after_pieces: Option<u64>,
}

impl Export<'_> {
	/// Writes the snapshot `tx` reads and returns the key of its manifest.
	///
	/// Every object the export may write is recorded in `written` before it is
	/// attempted: each chunk, then the manifest. A manifest that was written but
	/// whose acknowledgement was lost is therefore recorded, and a caller that
	/// abandons the export removes what it may have left, the manifest first. A
	/// chunk is attempted only when a data frame follows the one before it, so no
	/// object that would hold nothing is attempted. `progress` is called after
	/// each completed chunk.
	///
	/// # Errors
	///
	/// Fails with [`Failure::Exists`] when the destination already holds this
	/// id's manifest, before anything is written; with [`Failure::TooManyChunks`]
	/// when a data frame follows the last of `max_chunks` chunks, before another
	/// chunk is attempted; with [`Failure::ManifestTooLarge`] when the records of
	/// the chunks written would take more than `max_manifest_bytes` serialised;
	/// with [`Failure::Source`] when the snapshot cannot be
	/// read, which is not retried; with [`Failure::Destination`] when an
	/// upload fails every attempt; and with [`Failure::Stopped`] when the stop
	/// token is cancelled, which is not retried either. A stopped export has
	/// started no write it has not seen to an end: it looks at the token before
	/// each chunk and before the manifest, and the chunk being written when the
	/// token is cancelled is abandoned or, if its body was already sent whole,
	/// written, before this returns.
	pub(super) async fn run(
		&self,
		tx: &Transaction,
		written: &Written,
		progress: &(dyn Fn(Progress) + Send + Sync),
	) -> Result<String, Failure> {
		let manifest_at = manifest_key(self.id);
		let (sink, stop) = (self.sink, self.stop);
		let at = manifest_at.as_str();
		let exists = self
			.retrying("the check for an earlier manifest", move || async move {
				// The check writes nothing, so a stop abandons it rather than
				// waiting for its answer.
				tokio::select! {
					biased;
					() = stop.cancelled() => Err(Attempt::Fatal(Failure::Stopped)),
					exists = sink.exists(at) => exists.map_err(|_| Attempt::Retry),
				}
			})
			.await?;
		if exists {
			return Err(Failure::Exists);
		}

		let version = KeyspaceVersion::read(tx).await.map_err(Failure::Source)?;
		let json = header_json(&version).map_err(Failure::Source)?;
		let mut preamble = BytesMut::new();
		put_header(&mut preamble, &json).map_err(Failure::Source)?;
		let mut total = blake3::Hasher::new();
		total.update(&preamble);

		let mut chunks: Vec<ChunkRecord> = Vec::new();
		let mut record_bytes = 0usize;
		let mut done = Progress::default();
		let mut after: Option<Vec<u8>> = None;
		loop {
			self.go_on()?;
			if !frame_follows(tx, after.as_deref()).await? {
				break;
			}
			if chunks.len() >= self.max_chunks {
				return Err(Failure::TooManyChunks {
					limit: self.max_chunks,
				});
			}
			let index = u32::try_from(chunks.len())
				.map_err(|err| Failure::Source(anyhow!("too many chunks: {err}")))?;
			let key = chunk_key(self.id, index);
			written.chunk(index);
			let (this, at, resume, so_far) = (self, key.as_str(), after.as_deref(), &total);
			let chunk = self
				.retrying(&format!("chunk {index:08}"), move || {
					this.attempt(tx, at, resume, so_far)
				})
				.await?;
			let Some(chunk) = chunk else {
				break;
			};
			// The keys take twice their length in hex, so a record that cannot fit
			// is refused before its keys are encoded.
			let hex = chunk.first_key.len().saturating_add(chunk.last_key.len()).saturating_mul(2);
			if record_bytes.saturating_add(hex) > self.max_manifest_bytes {
				return Err(Failure::ManifestTooLarge {
					limit: self.max_manifest_bytes,
				});
			}
			let record = ChunkRecord {
				name: format!("chunks/{index:08}"),
				first_key: encode_hex(&chunk.first_key),
				last_key: encode_hex(&chunk.last_key),
				frames: chunk.frames,
				bytes: chunk.bytes,
				blake3: encode_hex(&chunk.digest),
			};
			let mut size = ByteCount::default();
			serde_json::to_writer(&mut size, &record).map_err(|err| Failure::Source(err.into()))?;
			record_bytes = record_bytes.saturating_add(size.0);
			if record_bytes > self.max_manifest_bytes {
				return Err(Failure::ManifestTooLarge {
					limit: self.max_manifest_bytes,
				});
			}
			done.keys += chunk.frames;
			done.chunks += 1;
			done.bytes += chunk.bytes;
			total = chunk.total;
			after = Some(chunk.last_key);
			let closed = chunk.closed;
			chunks.push(record);
			progress(done);
			if !closed {
				break;
			}
		}

		let version_key_value =
			tx.get(Key::from(copy::VERSION_KEY), None).await.map_err(Failure::Source)?;
		if let Some(value) = &version_key_value {
			let mut frame = BytesMut::new();
			put_frame(&mut frame, copy::VERSION_KEY, value).map_err(Failure::Source)?;
			total.update(&frame);
		}
		total.update(&[TAG_END]);

		let manifest = Manifest {
			format: MANIFEST_FORMAT,
			export_id: self.id.to_owned(),
			keyspace_version: version,
			stream_header: encode_hex(&json),
			version_key_value: version_key_value.as_deref().map(encode_hex),
			chunks,
			total_frames: done.keys,
			total_bytes: done.bytes,
			total_digest: encode_hex(total.finalize().as_bytes()),
		};
		let body =
			Bytes::from(serde_json::to_vec(&manifest).map_err(|err| Failure::Source(err.into()))?);
		drop(manifest);
		let body = &body;
		self.go_on()?;
		written.manifest();
		self.retrying("the manifest", move || async move {
			let body = futures::stream::once(std::future::ready(Ok(body.clone())));
			sink.put(at, Box::pin(body)).await.map_err(|_| Attempt::Retry)
		})
		.await?;
		Ok(manifest_at)
	}

	/// Reads the chunk that follows the key `after` and uploads it as `key`.
	///
	/// Yields `None` when no frame follows `after`.
	async fn attempt(
		&self,
		tx: &Transaction,
		key: &str,
		after: Option<&[u8]>,
		total: &blake3::Hasher,
	) -> Result<Option<Chunk>, Attempt> {
		let Some(range) = range_after(after) else {
			return Ok(None);
		};
		let (sender, receiver) =
			surrealdb::channel::bounded::<Result<Bytes, String>>(CHANNEL_DEPTH);
		let mut chunk = ChunkSink::new(self.chunk_bytes as u64, sender, total.clone());
		#[cfg(test)]
		{
			chunk.fail_after_pieces = self.fail_read_after_pieces;
		}
		// Cancelled with the export's stop, or when the read fails, so either way the
		// upload's next read of the body is an error.
		let abandon = self.stop.child_token();
		let body = until_stopped(Box::pin(receiver), abandon.clone());
		let upload = self.sink.put(key, body);
		let produce = async {
			scan(tx, range, &mut chunk).await?;
			chunk.finish().await
		};
		// The upload and the read run together until the read ends or the export
		// is stopped. The upload is polled first, so it has started before the read
		// can fill the channel, and an upload that fails ends the attempt there,
		// without reading further. The upload is polled only while the read holds
		// the sender or the export is stopped, so it never sees the body end
		// without the trailer or an error: a chunk the read could not finish is
		// never completed.
		let mut upload = std::pin::pin!(upload);
		let mut uploaded = None;
		let produced = {
			let mut produce = std::pin::pin!(produce);
			loop {
				tokio::select! {
					biased;
					result = &mut upload, if uploaded.is_none() => match result {
						Ok(()) => uploaded = Some(Ok(())),
						Err(_) => return Err(Attempt::Retry),
					},
					() = self.stop.cancelled() => break None,
					produced = &mut produce => break Some(produced),
				}
			}
		};
		// Stopped: the read is dropped, and the body's next piece is the error, so
		// the upload abandons the object, or, if it had the whole body already,
		// completes its request. Either way it has ended before the attempt does.
		let Some(produced) = produced else {
			if uploaded.is_none() {
				let _ = upload.await;
			}
			return Err(Attempt::Fatal(Failure::Stopped));
		};
		match produced {
			// The read failed. The body's next piece is the error, so the upload
			// abandons the object (a multipart upload is released, and its abort
			// answered) before the attempt ends. An upload that has stopped reading
			// its body is waited on for `SOURCE_FAILURE_WAIT` at most and then
			// dropped, which leaves a multipart upload to its guard's own abort.
			Err(err) if !err.is::<UploadEnded>() => {
				abandon.cancel();
				if uploaded.is_none() {
					let _ = tokio::time::timeout(SOURCE_FAILURE_WAIT, upload).await;
				}
				Err(Attempt::Fatal(Failure::Source(err)))
			}
			// The chunk was abandoned with an error sent; nothing of it is kept.
			Ok(None) => Ok(None),
			Ok(Some(chunk)) => {
				let uploaded = match uploaded {
					Some(uploaded) => uploaded,
					None => upload.await,
				};
				uploaded.map(|()| Some(chunk)).map_err(|_| Attempt::Retry)
			}
			// The upload ended before it took the whole chunk.
			Err(_) => {
				if uploaded.is_none() {
					let _ = upload.await;
				}
				Err(Attempt::Retry)
			}
		}
	}

	/// Fails with [`Failure::Stopped`] once the stop token is cancelled.
	fn go_on(&self) -> Result<(), Failure> {
		if self.stop.is_cancelled() {
			Err(Failure::Stopped)
		} else {
			Ok(())
		}
	}

	/// Runs `op` until it succeeds, waiting between attempts, and fails with the
	/// destination's refusal after the last. A stop ends it before an attempt, in
	/// the wait between two, or with the attempt it ended. What a failed attempt's
	/// destination said is neither logged nor reported (see [`Attempt::Retry`]).
	async fn retrying<T, F, Fut>(&self, what: &str, mut op: F) -> Result<T, Failure>
	where
		F: FnMut() -> Fut,
		Fut: Future<Output = Result<T, Attempt>>,
	{
		let mut attempt = 1;
		loop {
			self.go_on()?;
			match op().await {
				Ok(value) => return Ok(value),
				Err(Attempt::Fatal(failure)) => return Err(failure),
				// An upload that a stop ended reports the stop's error as its own.
				Err(Attempt::Retry) if self.stop.is_cancelled() => {
					return Err(Failure::Stopped);
				}
				Err(Attempt::Retry) => {
					if attempt >= self.retry.attempts {
						warn!(
							export_id = self.id,
							what, attempt, "kvexport gave up writing to its destination"
						);
						return Err(Failure::Destination {
							what: what.to_owned(),
							attempts: attempt,
						});
					}
					warn!(
						export_id = self.id,
						what,
						attempt,
						"kvexport could not write to its destination and will try again"
					);
					tokio::select! {
						biased;
						() = self.stop.cancelled() => return Err(Failure::Stopped),
						() = sleep(self.retry.delay(attempt)) => {}
					}
					attempt += 1;
				}
			}
		}
	}
}
