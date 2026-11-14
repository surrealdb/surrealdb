//! The HTTP surface of the export jobs: `PUT`, `GET` and `DELETE` of
//! `/kvexport/exports/{id}`. The parent module documents the contract.
//!
//! Each handler admits a request exactly as `POST /kvexport` does, before it
//! reads a body: the capability, the route target and the root owner. The
//! destination is the operator's setting and no request names one.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Extension, FromRef, Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::put;
use axum::{Json, Router};
use common::time::{Instant, timeout_at};
use serde::Deserialize;
use serde_json::json;
use surrealdb_core::buc::backend_url::BackendUrl;
use surrealdb_core::buc::store::refuses_settings;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::copy;

use super::jobs::{Jobs, Plan, Shutdown, Spec, Start};
use super::object::{
	Retry, Secrets, StoreSink, names_empty, names_memory_backend, names_miscased_setting,
	names_unread_flag, names_unread_folder_flag, names_unread_setting, names_windows_root,
	query_names, repeats_setting, settings_read_by, shown_destination,
};
use super::{
	AppState, MAX_CHUNK_BYTES, MAX_START_BYTES, MIN_CHUNK_BYTES, ResponseError, WIND_DOWN,
	WIND_DOWN_GRACE, admit,
};
use crate::cnf;

/// The operator's settings for exports.
#[derive(Clone, Debug)]
pub(super) struct Settings {
	/// The bucket backend URL exports are written to, if one is configured.
	pub(super) destination: Option<String>,
	/// The size a chunk closes at when a request names none.
	pub(super) chunk_bytes: usize,
	/// How long an export may run.
	pub(super) lease: Duration,
	/// How an upload that fails is tried again.
	pub(super) retry: Retry,
	/// How long an export that ends without finishing spends winding down.
	pub(super) wind_down: Duration,
	/// How long `DELETE` waits for an export to wind down before it answers with
	/// the export still running.
	pub(super) cancel_wait: Duration,
}

impl Settings {
	/// The settings the environment gives. The configuration holds the default
	/// chunk size between the smallest and the largest a request may ask for,
	/// and the lease between a second and thirty days.
	///
	/// A destination that every start would refuse, or that no backend can read,
	/// is reported when the settings are read, at startup, rather than first when
	/// an export is asked for.
	pub(super) fn from_env() -> Self {
		if let Some(problem) = cnf::KVEXPORT_DESTINATION.as_deref().and_then(destination_problem) {
			warn!("SURREAL_KVEXPORT_DESTINATION {problem}; every export will be refused");
		}
		Self {
			destination: cnf::KVEXPORT_DESTINATION.clone(),
			chunk_bytes: *cnf::KVEXPORT_CHUNK_BYTES,
			lease: *cnf::KVEXPORT_MAX_DURATION,
			retry: Retry::default(),
			wind_down: WIND_DOWN,
			cancel_wait: WIND_DOWN.saturating_add(WIND_DOWN_GRACE),
		}
	}
}

/// What is wrong with the destination `url` before it is opened, if anything a
/// start would refuse it for or its backend would refuse to open it for.
///
/// It reads the URL as the backends do, and names what each needs: a `file://`
/// URL a local path, and neither a host nor a `prefix` parameter, which the
/// folder backend would ignore, writing elsewhere than the URL shows; an S3
/// URL a bucket as its only path segment; a GCS URL a bucket as its host and no
/// path; and an Azure URL an account as its host and a container as its only
/// path segment, with neither a userinfo nor a port, which those two backends
/// do not read. A key prefix is the `prefix` query parameter on every cloud
/// scheme, so a path beyond the bucket or container is refused: the backends
/// ignore it, and the export would be written to the root of the bucket under a
/// destination that shows the path. The bucket of an S3 URL and the container
/// of an Azure URL must be names their service accepts, read as the backend
/// reads them, undecoded: a credential written after a single slash
/// (`s3:/KEY:SECRET@host`) is otherwise read as a bucket and shown as one. A
/// setting the destination shows, such as `prefix` or `region`, is read only in
/// lowercase, so one written in another case is refused rather than ignored, and
/// each backend reads only some of them (see [`settings_read_by`]), so one its
/// backend does not read is refused too.
fn destination_problem(url: &str) -> Option<&'static str> {
	if names_memory_backend(url) {
		return Some(
			"keeps its objects in memory, where nothing can read them once the export ends",
		);
	}
	let Some(parsed) = BackendUrl::parse(url) else {
		return Some("cannot be read as a bucket backend URL");
	};
	if parsed.query.as_deref().is_some_and(names_miscased_setting) {
		return Some(
			"names a setting in a case the backend does not read; write its name in lowercase",
		);
	}
	if parsed.query.as_deref().is_some_and(repeats_setting) {
		return Some("names a setting more than once, of which its backend reads only one");
	}
	let read = settings_read_by(&parsed.scheme);
	if parsed.query.as_deref().is_some_and(|query| names_unread_flag(query, read)) {
		return Some("gives a flag setting a value the backend does not read; write true or false");
	}
	let has_host = parsed.host.as_deref().is_some_and(|host| !host.is_empty());
	let host = parsed.host.as_deref().unwrap_or("");
	let segments = parsed.path.split('/').filter(|segment| !segment.is_empty()).count();
	let first_segment = parsed.path.split('/').find(|segment| !segment.is_empty()).unwrap_or("");
	match parsed.scheme.as_str() {
		"file" if has_host => {
			Some("names a host in a file:// URL; use file:///path for a local folder")
		}
		"file" if parsed.query.as_deref().is_some_and(|query| query_names(query, "prefix")) => {
			Some(
				"names a prefix, which a file:// destination does not apply; put the folder in the path",
			)
		}
		"file" if parsed.query.as_deref().is_some_and(names_unread_folder_flag) => Some(
			"gives lowercase_paths a value the folder backend does not read; write true or false",
		),
		"file" if cfg!(windows) && !names_windows_root(&parsed.path) => Some(
			"names no drive or share, which a folder on Windows needs; use file:///C:/path or file:////server/share/path",
		),
		"s3" | "s3+http" | "s3+https"
			if parsed.query.as_deref().is_some_and(|query| names_empty(query, "region")) =>
		{
			Some("gives region no value; name a region or leave the setting out")
		}
		"s3" | "s3+http" | "s3+https" if parsed.host.as_deref() == Some("") => {
			Some("names an empty host; use s3:/bucket for AWS, or name the endpoint's host")
		}
		"s3" | "s3+http" | "s3+https" if segments == 0 => Some("names no bucket in its path"),
		"s3" | "s3+http" | "s3+https" if segments > 1 => {
			Some("names a path after the bucket; pass a key prefix with ?prefix=...")
		}
		"s3" | "s3+http" | "s3+https" if !is_s3_bucket_name(first_segment) => {
			Some("names a bucket that is not a valid bucket name")
		}
		"gs" | "gcs" | "az" | "azure" if parsed.has_userinfo() => Some(
			"names credentials before its host, which its backend does not read; pass them as query parameters",
		),
		"gs" | "gcs" | "az" | "azure" if parsed.port.is_some() => {
			Some("names a port, which its backend does not read")
		}
		"gs" | "gcs" if !has_host => Some("names no bucket as its host"),
		"gs" | "gcs" if segments > 0 => {
			Some("names a path in a GCS URL; pass a key prefix with ?prefix=...")
		}
		"gs" | "gcs" if !is_gcs_bucket_name(host) => {
			Some("names a bucket that is not a valid bucket name")
		}
		"az" | "azure" if !has_host || segments == 0 => {
			Some("must name an account as its host and a container in its path")
		}
		"az" | "azure" if segments > 1 => {
			Some("names a path after the container; pass a key prefix with ?prefix=...")
		}
		"az" | "azure" if !is_azure_account_name(host) => {
			Some("names an account that is not a valid storage account name")
		}
		"az" | "azure" if !is_azure_container_name(first_segment) => {
			Some("names a container that is not a valid container name")
		}
		scheme
			if DESTINATION_SCHEMES.contains(&scheme)
				&& parsed
					.query
					.as_deref()
					.is_some_and(|query| names_unread_setting(query, read)) =>
		{
			Some("names a setting its backend does not read")
		}
		_ if refuses_settings(url) => Some(
			"gives credentials its backend refuses, such as half a key pair or one with anonymous",
		),
		scheme if DESTINATION_SCHEMES.contains(&scheme) => None,
		_ => Some("names no backend an export can write to"),
	}
}

/// Whether `name`, as written, can name an S3 bucket: 3 to 255 ASCII letters,
/// digits, `.`, `_` and `-`. That is the widest set any S3 service accepts,
/// legacy AWS buckets and S3-compatible stores included, so no bucket that
/// exists is refused; what it refuses is text no bucket can be, such as
/// credentials written after a single slash (`s3:/ACCESS:SECRET@host`). The
/// backend does not decode the name, so an escape such as `my%2Dbucket` is
/// refused.
fn is_s3_bucket_name(name: &str) -> bool {
	(3..=255).contains(&name.len())
		&& name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// Whether `name` is a container name Azure accepts: 3 to 63 lowercase
/// letters, digits and `-`, starting and ending with a letter or a digit, with
/// no two hyphens in a row.
/// `$root`, an account's root container, and `$web`, the container its static
/// website is served from, are ones too.
fn is_azure_container_name(name: &str) -> bool {
	if matches!(name, "$root" | "$web") {
		return true;
	}
	(3..=63).contains(&name.len())
		&& name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
		&& name.chars().next().is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
		&& name.chars().last().is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
		&& !name.contains("--")
}

/// Whether `name` is a bucket name Cloud Storage accepts: lowercase letters,
/// digits, `-`, `_` and `.`, starting and ending with a letter or a digit, 3 to
/// 63 characters, or up to 222 when it holds periods with no part empty or
/// longer than 63, not in the form of an IP address, and not one the service
/// reserves: starting with `goog`, or holding `google` or its misspelling
/// `g00gle`.
fn is_gcs_bucket_name(name: &str) -> bool {
	let alphanumeric = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
	let longest = if name.contains('.') {
		222
	} else {
		63
	};
	(3..=longest).contains(&name.len())
		&& name.chars().all(|c| alphanumeric(c) || matches!(c, '-' | '_' | '.'))
		&& name.starts_with(alphanumeric)
		&& name.ends_with(alphanumeric)
		&& name.split('.').all(|part| !part.is_empty() && part.len() <= 63)
		&& name.parse::<std::net::Ipv4Addr>().is_err()
		&& !name.starts_with("goog")
		&& !name.contains("google")
		&& !name.contains("g00gle")
}

/// Whether `name` is a storage account name Azure accepts: 3 to 24 lowercase
/// letters and digits.
fn is_azure_account_name(name: &str) -> bool {
	(3..=24).contains(&name.len())
		&& name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
}

/// The schemes of the backends an export can write to: a folder and the cloud
/// object stores. The global bucket is not one: every `global://` bucket a
/// database defines is served by the same store, so an export there could be
/// read by anyone allowed to define a bucket.
const DESTINATION_SCHEMES: [&str; 8] =
	["file", "s3", "s3+http", "s3+https", "gs", "gcs", "az", "azure"];

/// What the export routes share.
struct Exports {
	settings: Settings,
	jobs: Arc<Jobs>,
	/// Held by a start while it reads and opens what its export needs, so starts
	/// prepare one at a time and those that wait hold no snapshot. It keeps
	/// whether the datastore keeps version history once a start has probed it,
	/// which the datastore's storage fixes for as long as it is open.
	preparing: Arc<Preparing>,
}

/// The gate starts prepare under, holding whether the datastore keeps version
/// history once a start has probed it.
pub(super) type Preparing = tokio::sync::Mutex<Option<bool>>;

/// The routes of the export jobs. Each router holds its own registry, so one
/// process serves one set of exports and one running at a time.
pub(super) fn router<S>(settings: Settings) -> Router<S>
where
	S: Clone + Send + Sync + 'static,
	Shutdown: FromRef<S>,
{
	router_gated(settings, Arc::default())
}

/// As [`router`], with the starts preparing under `preparing`.
pub(super) fn router_gated<S>(settings: Settings, preparing: Arc<Preparing>) -> Router<S>
where
	S: Clone + Send + Sync + 'static,
	Shutdown: FromRef<S>,
{
	let exports = Arc::new(Exports {
		settings,
		jobs: Arc::new(Jobs::default()),
		preparing,
	});
	Router::new()
		.route("/kvexport/exports/{id}", put(start).get(status).delete(cancel))
		.layer(Extension(exports))
}

/// Body of `PUT /kvexport/exports/{id}`. The id is in the path, and an empty
/// body asks for the defaults.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartRequest {
	#[serde(default)]
	chunk_bytes: Option<u64>,
	#[serde(default)]
	latest_only: bool,
}

/// A JSON error body.
fn error(status: StatusCode, message: &str) -> Response {
	(status, Json(json!({ "error": message }))).into_response()
}

/// Whether `id` is an export id: 1 to 128 of `a-z 0-9 . _ -`, the first
/// alphanumeric, so it is one safe segment of an object key.
fn valid_id(id: &str) -> bool {
	(1..=128).contains(&id.len())
		&& id.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
		&& id
			.chars()
			.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-'))
}

async fn start(
	Extension(app): Extension<AppState>,
	Extension(session): Extension<Session>,
	Extension(exports): Extension<Arc<Exports>>,
	State(shutdown): State<Shutdown>,
	Path(id): Path<String>,
	body: Body,
) -> Result<Response, ResponseError> {
	let db = &app.datastore;
	if let Err(refusal) = admit(db, &session) {
		return refusal.respond();
	}
	let Ok(body) = axum::body::to_bytes(body, MAX_START_BYTES).await else {
		return Ok(error(StatusCode::PAYLOAD_TOO_LARGE, "the request body is too large"));
	};
	let request = if body.is_empty() {
		StartRequest::default()
	} else {
		match serde_json::from_slice::<StartRequest>(&body) {
			Ok(request) => request,
			Err(err) => return Ok(error(StatusCode::BAD_REQUEST, &err.to_string())),
		}
	};
	if !valid_id(&id) {
		return Ok(error(
			StatusCode::BAD_REQUEST,
			"the export id must be 1 to 128 of a-z 0-9 . _ -, starting with a letter or a digit",
		));
	}
	let settings = &exports.settings;
	let chunk_bytes = match request.chunk_bytes {
		None => settings.chunk_bytes,
		Some(bytes) => match usize::try_from(bytes) {
			Ok(bytes) if (MIN_CHUNK_BYTES..=MAX_CHUNK_BYTES).contains(&bytes) => bytes,
			_ => {
				return Ok(error(
					StatusCode::BAD_REQUEST,
					&format!(
						"`chunk_bytes` must be between {MIN_CHUNK_BYTES} and {MAX_CHUNK_BYTES}"
					),
				));
			}
		},
	};
	let Some(destination) = settings.destination.as_deref() else {
		return Ok(error(
			StatusCode::NOT_IMPLEMENTED,
			"this server has no export destination; the operator sets SURREAL_KVEXPORT_DESTINATION",
		));
	};
	// What startup warned of is refused here, before anything is opened
	if let Some(problem) = destination_problem(destination) {
		if names_memory_backend(destination) {
			return Ok(refuse_ephemeral());
		}
		// The destination is not logged: a part the check refused, such as a path
		// after the bucket, is shown by the allowlist and may hold what the
		// operator did not mean to publish.
		warn!(problem, "kvexport refused its destination");
		return Ok(error(
			StatusCode::INTERNAL_SERVER_ERROR,
			&format!("the configured export destination {problem}"),
		));
	}
	let spec = Spec {
		id,
		chunk_bytes,
		latest_only: request.latest_only,
	};

	// An id the process holds, or an export that is running, settles the
	// request before anything is opened.
	if let Some(found) = exports.jobs.find(&spec) {
		return Ok(reply(found));
	}
	// A server that has begun to stop opens nothing for an export it would refuse
	if shutdown.is_stopping() {
		return Ok(stopping());
	}
	// The lease starts here and bounds the whole of the export, from what the
	// start reads and opens before the export exists to the export's own run.
	// What the start reads and opens also ends when the server begins to stop.
	let began = Instant::now();
	// Starts prepare one at a time. One that waited finds what the start before
	// it started, so a repeat of that request answers with its export, and
	// another answers that one is running.
	let mut keeps_history =
		match opening(&shutdown, began, settings.lease, exports.preparing.lock()).await {
			Ok(guard) => guard,
			Err(refusal) => return Ok(refusal),
		};
	if let Some(found) = exports.jobs.find(&spec) {
		return Ok(reply(found));
	}
	if !spec.latest_only {
		let keeps = match *keeps_history {
			Some(keeps) => keeps,
			None => {
				let probe = match opening(&shutdown, began, settings.lease, copy::keeps_history(db))
					.await
				{
					Ok(probe) => probe,
					Err(refusal) => return Ok(refusal),
				};
				match probe {
					Ok(keeps) => *keeps_history.insert(keeps),
					Err(err) => {
						warn!(error = %err, "kvexport could not start");
						return Ok(error(
							StatusCode::INTERNAL_SERVER_ERROR,
							"the export could not start",
						));
					}
				}
			}
		};
		if keeps {
			return Ok(error(
				StatusCode::CONFLICT,
				"this datastore keeps version history, which an export does not carry; \
				 send `latest_only: true` to export each key's latest value",
			));
		}
	}
	let secrets = Secrets::from_url(destination);
	let shown = shown_destination(destination);
	let connected =
		match opening(&shutdown, began, settings.lease, db.connect_bucket_backend(destination))
			.await
		{
			Ok(connected) => connected,
			Err(refusal) => return Ok(refusal),
		};
	let store = match connected {
		Ok(store) => store,
		Err(err) => {
			warn!(destination = %shown, error = %secrets.scrub(&err.to_string()), "kvexport could not open its destination");
			return Ok(error(
				StatusCode::INTERNAL_SERVER_ERROR,
				"the configured export destination could not be opened",
			));
		}
	};
	// A store that keeps its objects in memory is refused whatever its URL looks
	// like, which only the store it opens can tell.
	if store.is_ephemeral() {
		return Ok(refuse_ephemeral());
	}
	let plan = Plan {
		datastore: Arc::clone(db),
		sink: Arc::new(StoreSink::new(store)),
		destination: shown,
		secrets,
		began,
		lease: settings.lease,
		retry: settings.retry,
		wind_down: settings.wind_down,
		cancel_wait: settings.cancel_wait,
	};
	// The server holds every export these routes start, and ends them before it
	// closes the datastore. The export starts before the next start may prepare.
	let started = exports.jobs.start(spec, plan, Some(&shutdown));
	drop(keeps_history);
	Ok(reply(started))
}

/// Runs `step`, a read or an open a start makes before its export exists, to
/// its end, or answers instead once the server begins to stop or the lease that
/// began at `began` has passed. Either way `step` is dropped, with any
/// transaction it holds.
async fn opening<T>(
	shutdown: &Shutdown,
	began: Instant,
	lease: Duration,
	step: impl Future<Output = T>,
) -> Result<T, Response> {
	// A step that is ready at once would win a timeout that has already passed,
	// so a spent lease is refused before the step runs.
	let Some(deadline) = began.checked_add(lease).filter(|deadline| *deadline > Instant::now())
	else {
		return Err(out_of_lease());
	};
	tokio::select! {
		biased;
		() = shutdown.stopped() => Err(stopping()),
		ended = timeout_at(deadline, step) => ended.map_err(|_| out_of_lease()),
	}
}

fn out_of_lease() -> Response {
	warn!("kvexport could not start within its lease");
	error(StatusCode::SERVICE_UNAVAILABLE, "the export could not start within its lease")
}

fn stopping() -> Response {
	error(StatusCode::SERVICE_UNAVAILABLE, "the server is stopping and starts no export")
}

/// The refusal of a destination that keeps its objects in memory.
fn refuse_ephemeral() -> Response {
	warn!("kvexport refused a destination that keeps its objects in memory");
	error(
		StatusCode::INTERNAL_SERVER_ERROR,
		"the configured export destination keeps its objects in memory, where nothing can read \
		 them once the export ends; set SURREAL_KVEXPORT_DESTINATION to a bucket or a folder",
	)
}

/// The response to a request to start an export: `202` for a new one, `200` for
/// the one the id already names.
fn reply(start: Start) -> Response {
	match start {
		Start::Created(job) => {
			let report = job.report();
			let location = format!("/kvexport/exports/{}", report.export_id);
			(StatusCode::ACCEPTED, [(header::LOCATION, location)], Json(report)).into_response()
		}
		Start::Existing(job) => Json(job.report()).into_response(),
		Start::Busy(running) => (
			StatusCode::CONFLICT,
			Json(json!({
				"error": "another export is running; one runs at a time",
				"running_export_id": running,
			})),
		)
			.into_response(),
		Start::Mismatch => error(
			StatusCode::CONFLICT,
			"this export id belongs to an export with a different request; use a new id",
		),
		Start::ShuttingDown => stopping(),
	}
}

async fn status(
	Extension(app): Extension<AppState>,
	Extension(session): Extension<Session>,
	Extension(exports): Extension<Arc<Exports>>,
	Path(id): Path<String>,
) -> Result<Response, ResponseError> {
	if let Err(refusal) = admit(&app.datastore, &session) {
		return refusal.respond();
	}
	Ok(match exports.jobs.get(&id) {
		Some(job) => Json(job.report()).into_response(),
		None => error(StatusCode::NOT_FOUND, "this server holds no export with this id"),
	})
}

async fn cancel(
	Extension(app): Extension<AppState>,
	Extension(session): Extension<Session>,
	Extension(exports): Extension<Arc<Exports>>,
	Path(id): Path<String>,
) -> Result<Response, ResponseError> {
	if let Err(refusal) = admit(&app.datastore, &session) {
		return refusal.respond();
	}
	let Some(job) = exports.jobs.get(&id) else {
		return Ok(error(StatusCode::NOT_FOUND, "this server holds no export with this id"));
	};
	let wound_down = job.cancel().await;
	let code = if wound_down {
		StatusCode::OK
	} else {
		StatusCode::ACCEPTED
	};
	Ok((code, Json(job.report())).into_response())
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use axum::http::StatusCode;
	use common::time::Instant;

	use super::{Shutdown, destination_problem, opening};

	#[tokio::test]
	async fn a_start_that_stalls_before_its_export_exists_ends_with_the_lease_or_the_server() {
		// The lease runs out
		let hold = Shutdown::default();
		let ended = tokio::time::timeout(
			Duration::from_secs(5),
			opening(&hold, Instant::now(), Duration::from_millis(50), std::future::pending::<()>()),
		)
		.await
		.expect("a stalled step outlasted its lease");
		assert_eq!(ended.unwrap_err().status(), StatusCode::SERVICE_UNAVAILABLE);

		// The server begins to stop
		let hold = Shutdown::default();
		let step =
			opening(&hold, Instant::now(), Duration::from_secs(3600), std::future::pending::<()>());
		let stop = async {
			tokio::time::sleep(Duration::from_millis(20)).await;
			hold.cancel();
		};
		let (ended, ()) =
			tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(step, stop) })
				.await
				.expect("a stalled step outlasted the server's stop");
		assert_eq!(ended.unwrap_err().status(), StatusCode::SERVICE_UNAVAILABLE);

		// A lease spent before the step starts leaves the step none of it
		let hold = Shutdown::default();
		let began = Instant::now() - Duration::from_secs(2);
		let ended = opening(&hold, began, Duration::from_secs(1), async { 7 }).await;
		assert_eq!(ended.unwrap_err().status(), StatusCode::SERVICE_UNAVAILABLE);

		// A step that ends is answered with its own outcome
		let hold = Shutdown::default();
		assert_eq!(
			opening(&hold, Instant::now(), Duration::from_secs(1), async { 7 }).await.ok(),
			Some(7)
		);
	}

	#[test]
	fn a_destination_every_start_would_refuse_is_named_at_startup() {
		for url in [
			"memory",
			"MEMORY://",
			"s3://AKIA:wJalr/XUtn@host/bucket",
			"not a url",
			"https://example.com/exports",
			"global://exports",
			// What a backend refuses to open: no bucket, account or container
			"s3://minio.internal:9000",
			"s3://minio.internal:9000/",
			"s3+http://minio.internal:9000//",
			"gs:///bucket",
			"gcs:///bucket",
			"az://account",
			"az://account/",
			"az:///container",
			// An authority part the GCS or Azure backend does not read
			"gs://user:secret@bucket",
			"gs://bucket:444",
			"gcs://user@bucket",
			"az://user:secret@account/container",
			"az://account:444/container",
			"azure://user@account/container",
			// A path the backend would ignore, writing to the root of the bucket
			"s3:/bucket/exports",
			"s3://minio.internal:9000/bucket/exports",
			"s3+http://minio.internal:9000/bucket/a/b",
			"gs://bucket/prefix",
			"gcs://bucket/a/b",
			"az://account/container/prefix",
			"azure://account/container/a/b",
			// A host the folder backend would ignore, writing to `/exports`
			"file://var/exports",
			// A prefix the folder backend would ignore, in any spelling of its name
			"file:///var/exports?prefix=copies",
			"file:///var/exports?lowercase_paths=true&PREFIX=copies",
			"file:///var/exports?pre%66ix=copies",
			// A setting in a case the backends do not read, which they would ignore
			"s3:/bucket?PREFIX=copies",
			"s3:/bucket?Region=eu",
			// A bucket or container name its service refuses, such as a credential
			// written after a single slash
			"s3:/ACCESS:SECRET@host",
			// A folder flag the folder backend refuses
			"file:///var/exports?lowercase_paths=1",
			"file:///var/exports?lowercase_paths=yes",
			// A flag in a spelling the backend takes for off
			"az://account/container?use_emulator=TRUE",
			"s3:/bucket?anonymous=yes",
			// A container ending with a hyphen, or with two in a row
			"az://account/abc-",
			"az://account/ab--cd",
			// A Cloud Storage bucket or an Azure account name its service refuses
			"gs://x",
			"gs://-bucket",
			"az://a/container",
			"az://bad-account/container",
			"az://account/Bad_Container",
			// A shown setting the scheme's backend does not read, which it would ignore
			"file:///var/exports?region=eu",
			"file:///var/exports?anonymous",
			"file:///var/exports?use_emulator=true",
			"s3:/bucket?lowercase_paths=true",
			"s3:/bucket?use_emulator=true",
			"gs://bucket?region=eu",
			"gs://bucket?lowercase_paths=true",
			"az://account/container?lowercase_paths=true",
			"az://account/container?region=eu",
			// A region with no value, which names none
			"s3:/bucket?region=",
			"s3:/bucket?region",
			// An empty host, which names no endpoint
			"s3:///bucket",
			"s3://key:secret@/bucket",
			// Credentials the backend refuses on every start
			"s3://AKIA@minio.local/bucket",
			"s3://:secret@minio.local/bucket",
			"s3:/bucket?access_key=key",
			"s3://key:secret@minio.local/bucket?anonymous",
			"s3:/bucket?access_key=key&secret_key=secret&anonymous=1",
			"gs://bucket?service_account=/sa.json&anonymous",
			"gs://bucket?service_account=/sa.json&service_account_key=%7B%7D",
			"az://account/container?access_key=key&anonymous",
			// A setting named twice, of which the backend reads one
			"s3:/bucket?anonymous=false&anonymous=true",
			"s3:/bucket?region=us-east-1&region=eu-west-1",
			"s3:/bucket?region=eu&re%67ion=us",
			"file:///var/exports?lowercase_paths=false&lowercase_paths=true",
			"az://account/container?use_emulator=false&use_emulator=true",
			// A Cloud Storage bucket with an empty part between its periods
			"gs://abc..def",
			// A Cloud Storage bucket name the service reserves
			"gs://goog-backups",
			"gs://my-google-exports",
			"gs://g00gle-exports",
		] {
			assert!(destination_problem(url).is_some(), "{url}");
		}
		for url in [
			"s3:/bucket?region=eu",
			"s3:/bucket/",
			"s3:/bucket?prefix=exports/2026",
			// The filesystem root, which the folder backend opens once it is allowlisted
			"file:///",
			"file:///var/exports",
			"file:///var/exports?lowercase_paths=true",
			"s3:/bucket?prefix=copies&region=eu",
			"s3:/bucket?pre%66ix=copies",
			"gs://bucket?prefix=exports",
			"az://account/container",
			"azure://account/container?prefix=exports",
			"s3+http://minio.internal:9000/exports",
			"file:/var/exports",
			"gcs://bucket",
			// A host the status would hide, which the backend still opens
			"s3+http://minio~1.internal:9000/exports",
			"s3:/my-bucket.v2?region=eu",
			"file:///var/exports?lowercase_paths",
			"file:///var/exports?lowercase_paths=false",
			// Names only legacy AWS buckets or S3-compatible stores accept
			"s3:/Legacy_Bucket",
			"s3:/abc..def",
			"s3:/bucket?anonymous",
			"az://account/container?use_emulator=false",
			// The root container
			"az://account/$root",
			// The static website container
			"az://account/$web",
			// Shown settings the scheme's backend reads
			"s3:/bucket?region=eu&anonymous",
			"gs://bucket?anonymous",
			"az://account/container?use_emulator",
			"azure://account/container?prefix=exports&anonymous=true",
			"s3://key:secret@minio.local/bucket?anonymous=false",
			"s3:/bucket?access_key=key&secret_key=secret",
			"gs://bucket?service_account=/sa.json",
			"az://account/container?access_key=key&anonymous=false",
		] {
			assert_eq!(destination_problem(url), None, "{url}");
		}
	}

	/// A folder on Windows is named from a drive or a UNC share, which the
	/// folder backend needs there to open it.
	#[test]
	fn a_windows_folder_is_named_from_a_drive_or_a_share() {
		for path in ["/C:/exports", "/c:/", "/Z:/a/b", "//server/share", "//server/share/exports"] {
			assert!(super::names_windows_root(path), "{path}");
		}
		for path in [
			"/",
			"/var/exports",
			"/C:",
			"C:/exports",
			"/1:/exports",
			"//",
			"//server",
			"//server/",
			"///share",
		] {
			assert!(!super::names_windows_root(path), "{path}");
		}
	}
}
