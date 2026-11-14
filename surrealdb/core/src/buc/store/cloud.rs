//! Cloud object-storage backends for buckets, unified on the Apache
//! [`object_store`](https://docs.rs/object_store) crate: AWS S3 (and
//! S3-compatible services such as MinIO, Backblaze B2, Wasabi and Cloudflare
//! R2), Google Cloud Storage, and Azure Blob Storage. Only compiled on
//! non-`wasm32` targets.
//!
//! The connection URLs are parsed here by hand rather than through
//! [`object_store::parse_url`] so the established SurrealDB URL contract is
//! preserved exactly:
//! - `object_store` treats the URL host as the bucket name and reads all other settings from
//!   separate options/environment variables. SurrealDB instead treats the host as an optional
//!   custom *endpoint*, the first path segment as the bucket, and accepts credentials/region/prefix
//!   inline.
//!
//! The parsed parameters are fed into `object_store`'s typed builders
//! ([`AmazonS3Builder`], [`GoogleCloudStorageBuilder`],
//! [`MicrosoftAzureBuilder`]), so the same `object_store` client powers every
//! cloud provider while the URL format stays stable.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::path::Path as OsPath;
use object_store::prefix::PrefixStore;
use object_store::{
	Attribute, Attributes, GetOptions, GetRange, MultipartUpload, ObjectStore as OsStore,
	ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload,
};
use tokio::task::JoinSet;
use url::Url;

use super::{
	ByteRange, ListEntry, ListOptions, Listing, ObjectKey, ObjectMeta, ObjectStore, ObjectStream,
	PutCondition, PutError, PutOptions as WriteOptions, PutResult,
};
use crate::buc::Error;
use crate::obs::connector::BundledRootsConnector;

/// Bytes buffered before a streamed upload switches to multipart.
///
/// 8 MiB is comfortably above S3's 5 MiB minimum part size and keeps the part
/// count for a large object in the hundreds rather than the tens of thousands.
const PART_SIZE: usize = 8 * 1024 * 1024;

/// Parts allowed in flight at once, which bounds how much of a body is held in
/// memory while a slow backend catches up.
const MAX_CONCURRENT_PARTS: usize = 4;

/// How long a released upload lets the parts already sent reach an answer
/// before it cancels the rest and aborts. A part request already received by
/// the store may still be stored after an abort that overtakes it, and stored
/// parts of an aborted upload stay billed, so the parts settle first; the bound
/// keeps a part that never answers from holding the release.
const PART_SETTLE: Duration = if cfg!(test) {
	Duration::from_millis(1)
} else {
	Duration::from_secs(10)
};

/// Lets the part requests in `parts` reach an answer, for at most
/// [`PART_SETTLE`], then cancels any that have not.
async fn settle(parts: &mut JoinSet<object_store::Result<()>>) {
	let drained = async { while parts.join_next().await.is_some() {} };
	let _ = tokio::time::timeout(PART_SETTLE, drained).await;
	parts.shutdown().await;
}

/// A multipart upload that releases its parts unless it is completed.
///
/// Every backend bills the parts of an upload that is neither completed nor
/// aborted until a lifecycle rule removes them, and dropping the upload does
/// not release them. Owning it here means one place decides that, rather than
/// each error path remembering to.
///
/// The guard fills the parts from the body, and owns both the upload and the
/// tasks that send the parts. However it ends -- a part that fails, a completion
/// that fails, a stream that errors, or the future that owns the guard being
/// dropped at any `await`, the ones in [`Self::finish`] and
/// [`Self::wait_for_room`] included -- the upload is released the same way: the
/// parts still in flight are stopped and awaited, and only then is the upload
/// aborted, because a part still being sent when the abort is issued can land
/// after it and be left behind.
///
/// [`Self::finish`], [`Self::wait_for_room`], [`Self::push`] and
/// [`Self::push_stream`] release before they return an error. A drop cannot
/// await, so it releases from a detached task; if there is no runtime to spawn
/// onto, the parts are left to the bucket's lifecycle rules, which is the one
/// case this cannot cover.
struct MultipartGuard {
	/// The upload, until it has been completed. It stays here while anything
	/// awaits it, so a future dropped there still leaves it to `Drop`.
	upload: Option<Box<dyn MultipartUpload>>,
	/// The parts being sent.
	parts: JoinSet<object_store::Result<()>>,
	/// The part being filled.
	pending: Vec<Bytes>,
	pending_len: usize,
	part_size: usize,
}

impl MultipartGuard {
	fn new(upload: Box<dyn MultipartUpload>, part_size: usize) -> Self {
		Self {
			upload: Some(upload),
			parts: JoinSet::new(),
			pending: Vec::new(),
			pending_len: 0,
			part_size,
		}
	}

	/// Adds `data` to the body. Every part holds exactly `part_size` bytes but
	/// the last: a piece that would overfill the part being filled is cut where
	/// the part ends, by slicing the refcounted `Bytes`, so no byte is copied, and
	/// one piece larger than `part_size` is spread over as many parts as it fills.
	/// An empty piece adds nothing.
	///
	/// Before each part is sent it waits until fewer than
	/// `MAX_CONCURRENT_PARTS` are in flight, which bounds how much of the body is
	/// held while a slow backend catches up. A part that has failed ends the
	/// upload: it is released, and the failure returned.
	async fn push(&mut self, mut data: Bytes) -> object_store::Result<()> {
		while !data.is_empty() {
			let remaining = self.part_size - self.pending_len;
			if data.len() < remaining {
				self.pending_len += data.len();
				self.pending.push(data);
				return Ok(());
			}
			self.wait_for_room(MAX_CONCURRENT_PARTS).await?;
			self.pending_len += remaining;
			self.pending.push(data.split_to(remaining));
			self.send_part();
		}
		Ok(())
	}

	/// Adds the rest of a body read from `data` and returns how many bytes it
	/// held. An error from `data` is how a caller signals that the upload must
	/// not complete -- a client disconnect, a breached size limit, an export
	/// that was cancelled or ran out of time -- so the upload is released, its
	/// parts stopped and the abort awaited, before that error is returned.
	async fn push_stream(
		&mut self,
		data: &mut BoxStream<'static, Result<Bytes, String>>,
	) -> Result<u64, PutError> {
		let mut size = 0u64;
		while let Some(chunk) = data.next().await {
			let chunk = match chunk {
				Ok(chunk) => chunk,
				Err(e) => {
					self.release().await;
					return Err(PutError::Failed(e));
				}
			};
			size += chunk.len() as u64;
			self.push(chunk)
				.await
				.map_err(|e| PutError::Failed(ObjectStoreAdapter::err("put_streamed", &e)))?;
		}
		Ok(size)
	}

	/// Sends the part being filled.
	fn send_part(&mut self) {
		let Some(upload) = self.upload.as_mut() else {
			return;
		};
		let payload = PutPayload::from_iter(std::mem::take(&mut self.pending));
		self.pending_len = 0;
		self.parts.spawn(upload.put_part(payload));
	}

	/// Waits until fewer than `limit` parts are in flight, which bounds how much
	/// of the body is held while a slow backend catches up. The first part that
	/// fails ends the upload: it is released, and the failure returned.
	async fn wait_for_room(&mut self, limit: usize) -> object_store::Result<()> {
		while self.parts.len() >= limit {
			let failed = match self.parts.join_next().await {
				None => break,
				Some(Ok(Ok(()))) => continue,
				Some(Ok(Err(error))) => error,
				Some(Err(error)) => object_store::Error::Generic {
					store: "object store",
					source: Box::new(error),
				},
			};
			self.release().await;
			return Err(failed);
		}
		Ok(())
	}

	/// Sends what is left of the body and completes the upload, or releases it and
	/// reports why it could not complete.
	///
	/// If the returned future is dropped before it settles, the upload is
	/// released from a detached task, whichever of the parts or the completion it
	/// was waiting for.
	async fn finish(&mut self) -> object_store::Result<object_store::PutResult> {
		if self.pending_len > 0 {
			self.send_part();
		}
		self.wait_for_room(1).await?;
		let Some(upload) = self.upload.as_mut() else {
			return Err(object_store::Error::Generic {
				store: "object store",
				source: "the multipart upload was already completed".into(),
			});
		};
		match upload.complete().await {
			Ok(done) => {
				// Completed: nothing is left to release.
				self.upload = None;
				Ok(done)
			}
			Err(error) => {
				self.release().await;
				Err(error)
			}
		}
	}

	/// Lets the parts in flight settle, for at most [`PART_SETTLE`], then aborts
	/// the upload. The upload stays in
	/// `self` until the abort has been issued, so a future dropped here is
	/// finished by `Drop`.
	async fn release(&mut self) {
		settle(&mut self.parts).await;
		// The abort's error is not logged: `object_store` errors can carry the
		// backend's response body, which may echo a credential from the request.
		if let Some(upload) = self.upload.as_mut()
			&& upload.abort().await.is_err()
		{
			warn!(
				"Failed to abort a multipart upload that did not finish; its parts are left to the bucket's lifecycle rules"
			);
		}
		self.upload = None;
	}
}

impl Drop for MultipartGuard {
	fn drop(&mut self) {
		let Some(mut upload) = self.upload.take() else {
			return;
		};
		let mut parts = std::mem::take(&mut self.parts);
		if let Ok(handle) = tokio::runtime::Handle::try_current() {
			handle.spawn(async move {
				settle(&mut parts).await;
				// As in `release`, the abort's error is not logged.
				if upload.abort().await.is_err() {
					warn!(
						"Failed to abort an interrupted multipart upload; its parts are left to the bucket's lifecycle rules"
					);
				}
			});
		}
	}
}

impl From<ByteRange> for GetRange {
	fn from(value: ByteRange) -> Self {
		match value {
			ByteRange::Bounded(r) => GetRange::Bounded(r),
			ByteRange::Offset(o) => GetRange::Offset(o),
			ByteRange::Suffix(n) => GetRange::Suffix(n),
		}
	}
}

/// Attempt to connect to a cloud object-storage backend from a `BACKEND` URL.
///
/// Returns `Ok(None)` when the URL scheme is not a recognised cloud scheme, so
/// the caller can fall through to the other backends. Returns `Err` when the
/// scheme matches but the URL is malformed or the client cannot be built.
pub(crate) fn connect(url: &str) -> Result<Option<Arc<dyn ObjectStore>>, Error> {
	let Ok(parsed) = Url::parse(url) else {
		return Ok(None);
	};

	let (store, prefix) = match parsed.scheme() {
		"s3" | "s3+http" | "s3+https" => {
			let params = S3Params::parse(&parsed)?;
			let store = params.build()?;
			(store, params.prefix)
		}
		"gs" | "gcs" => {
			let params = GcsParams::parse(&parsed)?;
			let store = params.build()?;
			(store, params.prefix)
		}
		"az" | "azure" => {
			let params = AzureParams::parse(&parsed)?;
			let store = params.build()?;
			(store, params.prefix)
		}
		_ => return Ok(None),
	};

	Ok(Some(finalize(store, prefix)))
}

/// Whether `url` names a cloud backend whose settings [`connect`] refuses
/// whatever the environment holds, such as half a key pair, or a credential
/// together with `?anonymous`. Nothing is read from the environment and no
/// client is built.
pub fn refuses_settings(url: &str) -> bool {
	let Ok(parsed) = Url::parse(url) else {
		return false;
	};
	match parsed.scheme() {
		"s3" | "s3+http" | "s3+https" => S3Params::parse(&parsed).is_err(),
		"gs" | "gcs" => GcsParams::parse(&parsed).is_err(),
		"az" | "azure" => AzureParams::parse(&parsed).is_err(),
		_ => false,
	}
}

/// Wrap the raw `object_store` client in a key prefix (when the URL carried
/// one) and then in the SurrealDB [`ObjectStore`] adapter.
fn finalize(store: Arc<dyn OsStore>, prefix: Option<String>) -> Arc<dyn ObjectStore> {
	match prefix {
		Some(prefix) if !prefix.trim_matches('/').is_empty() => {
			let prefixed = PrefixStore::new(store, OsPath::from(prefix.as_str()));
			Arc::new(ObjectStoreAdapter {
				inner: Arc::new(prefixed),
			})
		}
		_ => Arc::new(ObjectStoreAdapter {
			inner: store,
		}),
	}
}

/// Read a single query-parameter value from a URL.
fn query_value(url: &Url, key: &str) -> Option<String> {
	url.query_pairs().find(|(k, _)| k == key).map(|(_, value)| value.into_owned())
}

/// Read a boolean query flag whose absence differs from an explicit off:
/// `None` when the URL does not name it, `Some(true)` for no value, `=true` or
/// `=1`, and `Some(false)` for any other value, `=false` and `=0` among them.
fn query_flag_setting(url: &Url, key: &str) -> Option<bool> {
	url.query_pairs().find(|(k, _)| k == key).map(|(_, v)| v.is_empty() || v == "true" || v == "1")
}

/// The text of URL userinfo as it was written before it was encoded: a `/` or
/// `@` in a secret is spelled `%2F` or `%40` there, and the URL parser keeps
/// that spelling. A `+` is a plus, as it is in userinfo, and an escape that is
/// not one is left as written.
fn percent_decode(text: &str) -> String {
	let bytes = text.as_bytes();
	let mut decoded = Vec::with_capacity(bytes.len());
	let mut at = 0;
	while at < bytes.len() {
		let escaped = bytes
			.get(at + 1..at + 3)
			.filter(|_| bytes[at] == b'%')
			.and_then(|hex| std::str::from_utf8(hex).ok())
			.and_then(|hex| u8::from_str_radix(hex, 16).ok());
		match escaped {
			Some(byte) => {
				decoded.push(byte);
				at += 3;
			}
			None => {
				decoded.push(bytes[at]);
				at += 1;
			}
		}
	}
	String::from_utf8_lossy(&decoded).into_owned()
}

/// The variables of the process environment whose names and values are text,
/// which are the ones the `object_store` builders' `from_env` read.
fn process_environment() -> Vec<(String, String)> {
	std::env::vars_os()
		.filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
		.collect()
}

/// The first non-empty path segment of a URL (the bucket / container name).
fn first_path_segment(url: &Url) -> Option<String> {
	url.path().split('/').find(|segment| !segment.is_empty()).map(|segment| segment.to_string())
}

/// Parsed parameters for an S3 / S3-compatible backend.
///
/// ### URL format (unchanged from earlier SurrealDB releases)
/// - `s3://[access_key:secret_key@]hostname/bucket-name?region=<region>&prefix=<prefix>`
/// - `s3:/bucket-name?region=<region>&prefix=<prefix>&access_key=<key>&secret_key=<secret>`
/// - `s3+http://…` / `s3+https://…` to force the endpoint protocol
///
/// A hostname (when present) is treated as a **custom endpoint** for an
/// S3-compatible service, and path-style addressing is used. With no hostname
/// the standard AWS endpoint for the region is used.
#[derive(Debug)]
struct S3Params {
	bucket: String,
	/// The region the URL names. When it names none, or gives `region` no
	/// value, the environment's `AWS_REGION` or `AWS_DEFAULT_REGION` applies,
	/// and the client's default (`us-east-1`) only when neither is set.
	region: Option<String>,
	access_key: Option<String>,
	secret_key: Option<String>,
	endpoint: Option<String>,
	/// Whether plain HTTP is allowed: true for `s3+http`. It applies when the
	/// URL names a host or a protocol (`s3+http`, `s3+https`), so `s3+https`
	/// refuses plain HTTP even to an `AWS_ENDPOINT` the environment sets.
	/// Otherwise the environment's `AWS_ALLOW_HTTP` decides.
	allow_http: bool,
	/// Whether the scheme names the protocol: `s3+http` or `s3+https`.
	names_protocol: bool,
	/// Whether requests are sent unsigned, for a public bucket: `None` when the
	/// URL does not say, which leaves it to the environment.
	anonymous: Option<bool>,
	prefix: Option<String>,
}

impl S3Params {
	fn parse(url: &Url) -> Result<Self, Error> {
		let bucket = first_path_segment(url).ok_or_else(|| {
			Error::InvalidBucketUrl("Missing bucket name in URL path".to_string())
		})?;

		// Credentials from URL userinfo, falling back to query parameters.
		let access_key = if url.username().is_empty() {
			query_value(url, "access_key")
		} else {
			Some(percent_decode(url.username()))
		};
		let secret_key = match url.password() {
			Some(password) => Some(percent_decode(password)),
			None => query_value(url, "secret_key"),
		};

		// One half of a pair is almost certainly a typo, and would fall back to the
		// ambient credentials without a word, so it is refused here.
		if access_key.is_some() != secret_key.is_some() {
			return Err(Error::InvalidBucketUrl(
				"S3 URL must specify both an access key and a secret key, or neither".to_string(),
			));
		}

		// Credentials and unsigned requests contradict each other, and the
		// builder would drop the credentials without a word, so both are refused.
		let anonymous = query_flag_setting(url, "anonymous");
		if anonymous == Some(true) && access_key.is_some() {
			return Err(Error::InvalidBucketUrl(
				"S3 URL cannot both give credentials and ask for anonymous access".to_string(),
			));
		}

		let region = query_value(url, "region").filter(|region| !region.is_empty());
		let prefix = query_value(url, "prefix");

		// A host means a custom endpoint (MinIO, R2, Backblaze, …). `host_str()`
		// omits the port, so re-append it when present (e.g. MinIO on `:9000`).
		let allow_http = url.scheme() == "s3+http";
		let names_protocol = url.scheme() != "s3";
		let endpoint = url.host_str().filter(|host| !host.is_empty()).map(|host| {
			let protocol = if allow_http {
				"http"
			} else {
				"https"
			};
			match url.port() {
				Some(port) => format!("{protocol}://{host}:{port}"),
				None => format!("{protocol}://{host}"),
			}
		});

		Ok(S3Params {
			bucket,
			region,
			access_key,
			secret_key,
			endpoint,
			allow_http,
			names_protocol,
			anonymous,
			prefix,
		})
	}

	fn build(&self) -> Result<Arc<dyn OsStore>, Error> {
		let store = self
			.builder(process_environment())
			.build()
			.map_err(|e| Error::BucketUnavailable(format!("failed to create S3 client: {e}")))?;
		Ok(Arc::new(store))
	}

	/// The client's builder, seeded from the `AWS_*` variables of `environment`
	/// as [`AmazonS3Builder::from_env`] reads them, so instance or environment
	/// credentials work when none are given in the URL.
	///
	/// When the URL gives an access key and a secret, they are the whole
	/// credential, and when it asks for anonymous access no credential is used:
	/// either way no credential setting is read from the environment (a key,
	/// secret or session token, a web identity or container credential source),
	/// nor whether to skip signing. A session token from the environment belongs
	/// to other keys, an ambient half of a key pair would fail the build of an
	/// anonymous client, and an ambient `AWS_SKIP_SIGNATURE` would send the URL's
	/// credentials unused.
	fn builder(&self, environment: impl IntoIterator<Item = (String, String)>) -> AmazonS3Builder {
		let url_credentials = self.access_key.is_some() && self.secret_key.is_some();
		let isolated = url_credentials || self.anonymous == Some(true);
		let is_credential = |config: &AmazonS3ConfigKey| {
			matches!(
				config,
				AmazonS3ConfigKey::AccessKeyId
					| AmazonS3ConfigKey::SecretAccessKey
					| AmazonS3ConfigKey::Token
					| AmazonS3ConfigKey::ContainerCredentialsRelativeUri
					| AmazonS3ConfigKey::ContainerCredentialsFullUri
					| AmazonS3ConfigKey::ContainerAuthorizationTokenFile
					| AmazonS3ConfigKey::WebIdentityTokenFile
					| AmazonS3ConfigKey::RoleArn
					| AmazonS3ConfigKey::RoleSessionName
					| AmazonS3ConfigKey::SkipSignature
			)
		};
		let mut builder = AmazonS3Builder::new();
		for (key, value) in environment {
			if !key.starts_with("AWS_") {
				continue;
			}
			let Ok(config) = key.to_ascii_lowercase().parse::<AmazonS3ConfigKey>() else {
				continue;
			};
			// A URL that names `anonymous` decides whether to sign, whichever way.
			if (isolated && is_credential(&config))
				|| (self.anonymous.is_some() && config == AmazonS3ConfigKey::SkipSignature)
			{
				continue;
			}
			builder = builder.with_config(config, value);
		}
		builder = builder
			.with_http_connector(BundledRootsConnector)
			.with_bucket_name(self.bucket.as_str());
		if let Some(region) = &self.region {
			builder = builder.with_region(region.as_str());
		}

		if let Some(endpoint) = &self.endpoint {
			builder =
				builder.with_endpoint(endpoint.as_str()).with_virtual_hosted_style_request(false);
		}
		if self.endpoint.is_some() || self.names_protocol {
			builder = builder.with_allow_http(self.allow_http);
		}

		if let (Some(access_key), Some(secret_key)) = (&self.access_key, &self.secret_key) {
			builder = builder
				.with_access_key_id(access_key.as_str())
				.with_secret_access_key(secret_key.as_str());
		}
		if let Some(anonymous) = self.anonymous {
			builder = builder.with_skip_signature(anonymous);
		}
		builder
	}
}

/// Parsed parameters for a Google Cloud Storage backend.
///
/// ### URL format
/// - `gs://bucket-name?prefix=&service_account=/path/to/key.json`
/// - `gcs://bucket-name?service_account_key=<inline-json>`
/// - `gs://bucket-name?anonymous`
///
/// The bucket is the URL host. Credentials fall back to the standard Google
/// environment variables when none are supplied.
#[derive(Debug)]
struct GcsParams {
	bucket: String,
	service_account_path: Option<String>,
	service_account_key: Option<String>,
	anonymous: Option<bool>,
	prefix: Option<String>,
}

impl GcsParams {
	fn parse(url: &Url) -> Result<Self, Error> {
		let bucket = url
			.host_str()
			.filter(|host| !host.is_empty())
			.map(|host| host.to_string())
			.ok_or_else(|| Error::InvalidBucketUrl("Missing bucket name in GCS URL".to_string()))?;

		let service_account_path = query_value(url, "service_account");
		let service_account_key = query_value(url, "service_account_key");
		let anonymous = query_flag_setting(url, "anonymous");
		// Credentials and unsigned requests contradict each other, and the
		// builder would drop the credentials without a word, so both are refused.
		if anonymous == Some(true)
			&& (service_account_path.is_some() || service_account_key.is_some())
		{
			return Err(Error::InvalidBucketUrl(
				"GCS URL cannot both give a service account and ask for anonymous access"
					.to_string(),
			));
		}
		if service_account_path.is_some() && service_account_key.is_some() {
			return Err(Error::InvalidBucketUrl(
				"GCS URL must not give a service account path and key together".to_string(),
			));
		}

		Ok(GcsParams {
			bucket,
			service_account_path,
			service_account_key,
			anonymous,
			prefix: query_value(url, "prefix"),
		})
	}

	fn build(&self) -> Result<Arc<dyn OsStore>, Error> {
		let store = self
			.builder(process_environment())
			.build()
			.map_err(|e| Error::BucketUnavailable(format!("failed to create GCS client: {e}")))?;
		Ok(Arc::new(store))
	}

	/// The client's builder, seeded from `environment` as
	/// [`GoogleCloudStorageBuilder::from_env`] reads it: `SERVICE_ACCOUNT` as a
	/// service account path, then every `GOOGLE_*` setting.
	///
	/// When the URL names a service account, by path or by key, it is the whole
	/// credential, and when it asks for anonymous access no credential is used:
	/// either way no credential setting is read from the environment, nor
	/// whether to skip signing. The builder refuses a path and a key together, so
	/// an ambient one of the other form would stop the URL's from opening; an
	/// ambient application credential or bearer token is not the URL's account;
	/// an ambient credential that cannot be read would fail the build of an
	/// anonymous client; and an ambient `GOOGLE_SKIP_SIGNATURE` would send the
	/// URL's credentials unused. An anonymous client is given
	/// [`ANONYMOUS_GCS_KEY`], so it reads no application default credentials
	/// either.
	fn builder(
		&self,
		environment: impl IntoIterator<Item = (String, String)>,
	) -> GoogleCloudStorageBuilder {
		let url_credentials =
			self.service_account_path.is_some() || self.service_account_key.is_some();
		let isolated = url_credentials || self.anonymous == Some(true);
		let is_credential = |config: &GoogleConfigKey| {
			matches!(
				config,
				GoogleConfigKey::ServiceAccount
					| GoogleConfigKey::ServiceAccountKey
					| GoogleConfigKey::ApplicationCredentials
					| GoogleConfigKey::BearerToken
					| GoogleConfigKey::SkipSignature
			)
		};
		let environment: Vec<(String, String)> = environment.into_iter().collect();
		let mut builder = GoogleCloudStorageBuilder::new();
		if !isolated
			&& let Some((_, path)) = environment.iter().find(|(key, _)| key == "SERVICE_ACCOUNT")
		{
			builder = builder.with_service_account_path(path.as_str());
		}
		for (key, value) in environment {
			if !key.starts_with("GOOGLE_") {
				continue;
			}
			let Ok(config) = key.to_ascii_lowercase().parse::<GoogleConfigKey>() else {
				continue;
			};
			// A URL that names `anonymous` decides whether to sign, whichever way.
			if (isolated && is_credential(&config))
				|| (self.anonymous.is_some() && config == GoogleConfigKey::SkipSignature)
			{
				continue;
			}
			builder = builder.with_config(config, value);
		}
		let mut builder = builder
			.with_http_connector(BundledRootsConnector)
			.with_bucket_name(self.bucket.as_str());

		if let Some(path) = &self.service_account_path {
			builder = builder.with_service_account_path(path.as_str());
		}
		if let Some(key) = &self.service_account_key {
			builder = builder.with_service_account_key(key.as_str());
		}
		if let Some(anonymous) = self.anonymous {
			builder = builder.with_skip_signature(anonymous);
		}
		if self.anonymous == Some(true) {
			builder = builder.with_service_account_key(ANONYMOUS_GCS_KEY);
		}
		builder
	}
}

/// The service account key of an anonymous Cloud Storage client: one with
/// OAuth disabled, which the client signs nothing with. Given a key, the client
/// reads no application default credentials, from the environment or from the
/// gcloud file in the home folder, so a credential found there can neither
/// sign the requests nor fail the client.
const ANONYMOUS_GCS_KEY: &str =
	r#"{"private_key":"","private_key_id":"","client_email":"","disable_oauth":true}"#;

/// Parsed parameters for an Azure Blob Storage backend.
///
/// ### URL format
/// - `az://account/container?access_key=&prefix=`
/// - `azure://account/container?sas_token=<token>`
/// - `az://account/container?use_emulator=true` (Azurite)
/// - `az://account/container?anonymous`
///
/// The account is the URL host and the container is the first path segment.
/// Credentials fall back to the standard Azure environment variables.
#[derive(Debug)]
struct AzureParams {
	account: String,
	container: String,
	access_key: Option<String>,
	sas_token: Option<String>,
	anonymous: Option<bool>,
	/// Whether requests go to the Azurite emulator, when the URL names
	/// `use_emulator`. `None` when it does not, which leaves it to the
	/// environment's `AZURE_STORAGE_USE_EMULATOR`.
	use_emulator: Option<bool>,
	prefix: Option<String>,
}

impl AzureParams {
	fn parse(url: &Url) -> Result<Self, Error> {
		let account = url
			.host_str()
			.filter(|host| !host.is_empty())
			.map(|host| host.to_string())
			.ok_or_else(|| {
			Error::InvalidBucketUrl("Missing account name in Azure URL host".to_string())
		})?;

		let container = first_path_segment(url).ok_or_else(|| {
			Error::InvalidBucketUrl("Missing container name in Azure URL path".to_string())
		})?;

		let access_key = query_value(url, "access_key");
		let sas_token = query_value(url, "sas_token");
		let anonymous = query_flag_setting(url, "anonymous");
		// Credentials and unsigned requests contradict each other, and the
		// builder would drop the credentials without a word, so both are refused.
		if anonymous == Some(true) && (access_key.is_some() || sas_token.is_some()) {
			return Err(Error::InvalidBucketUrl(
				"Azure URL cannot both give credentials and ask for anonymous access".to_string(),
			));
		}

		Ok(AzureParams {
			account,
			container,
			access_key,
			sas_token,
			anonymous,
			use_emulator: query_flag_setting(url, "use_emulator"),
			prefix: query_value(url, "prefix"),
		})
	}

	fn build(&self) -> Result<Arc<dyn OsStore>, Error> {
		let store = self
			.builder(process_environment())
			.build()
			.map_err(|e| Error::BucketUnavailable(format!("failed to create Azure client: {e}")))?;
		Ok(Arc::new(store))
	}

	/// The client's builder, seeded from `environment` as
	/// [`MicrosoftAzureBuilder::from_env`] reads it: every `AZURE_*` setting, then
	/// `IDENTITY_ENDPOINT` as the managed identity endpoint.
	///
	/// When the URL gives an access key or a SAS token, it is the whole
	/// credential; when it asks for anonymous access no credential is used; and
	/// when it asks for the emulator, the emulator's well-known key is. In each
	/// case no credential setting is read from the environment, nor whether to
	/// skip signing. The builder prefers an ambient bearer token to
	/// the URL's access key and an ambient access key to the URL's SAS token; an
	/// ambient credential type, identity or token source would pick another
	/// credential altogether; an ambient key that cannot be read would fail the
	/// build of an anonymous client; and an ambient `AZURE_SKIP_SIGNATURE` would
	/// send the URL's credentials unused. A URL that names `use_emulator`
	/// decides whether the emulator is used, so the environment's
	/// `AZURE_STORAGE_USE_EMULATOR` is not read then.
	fn builder(
		&self,
		environment: impl IntoIterator<Item = (String, String)>,
	) -> MicrosoftAzureBuilder {
		let url_credentials = self.access_key.is_some() || self.sas_token.is_some();
		let isolated =
			url_credentials || self.anonymous == Some(true) || self.use_emulator == Some(true);
		let is_credential = |config: &AzureConfigKey| {
			matches!(
				config,
				AzureConfigKey::AccessKey
					| AzureConfigKey::ClientId
					| AzureConfigKey::ClientSecret
					| AzureConfigKey::AuthorityId
					| AzureConfigKey::SasKey
					| AzureConfigKey::Token
					| AzureConfigKey::MsiEndpoint
					| AzureConfigKey::ObjectId
					| AzureConfigKey::MsiResourceId
					| AzureConfigKey::FederatedTokenFile
					| AzureConfigKey::UseAzureCli
					| AzureConfigKey::FabricTokenServiceUrl
					| AzureConfigKey::FabricWorkloadHost
					| AzureConfigKey::FabricSessionToken
					| AzureConfigKey::FabricClusterIdentifier
					| AzureConfigKey::CredentialType
					| AzureConfigKey::SkipSignature
			)
		};
		let environment: Vec<(String, String)> = environment.into_iter().collect();
		let mut builder = MicrosoftAzureBuilder::new();
		for (key, value) in &environment {
			if !key.starts_with("AZURE_") {
				continue;
			}
			let Ok(config) = key.to_ascii_lowercase().parse::<AzureConfigKey>() else {
				continue;
			};
			// A URL that names `anonymous` decides whether to sign, whichever way.
			if (isolated && is_credential(&config))
				|| (self.anonymous.is_some() && config == AzureConfigKey::SkipSignature)
				|| (self.use_emulator.is_some() && config == AzureConfigKey::UseEmulator)
			{
				continue;
			}
			builder = builder.with_config(config, value.as_str());
		}
		if !isolated
			&& let Some((_, endpoint)) =
				environment.iter().find(|(key, _)| key == "IDENTITY_ENDPOINT")
		{
			builder = builder.with_msi_endpoint(endpoint.as_str());
		}
		let mut builder = builder
			.with_http_connector(BundledRootsConnector)
			.with_account(self.account.as_str())
			.with_container_name(self.container.as_str());

		if let Some(access_key) = &self.access_key {
			builder = builder.with_access_key(access_key.as_str());
		}
		if let Some(sas_token) = &self.sas_token {
			let pairs: Vec<(String, String)> =
				url::form_urlencoded::parse(sas_token.trim_start_matches('?').as_bytes())
					.map(|(k, v)| (k.into_owned(), v.into_owned()))
					.collect();
			builder = builder.with_sas_authorization(pairs);
		}
		if let Some(anonymous) = self.anonymous {
			builder = builder.with_skip_signature(anonymous);
		}
		if let Some(use_emulator) = self.use_emulator {
			builder = builder.with_use_emulator(use_emulator);
		}
		builder
	}
}

/// Adapts an [`object_store::ObjectStore`] to the SurrealDB [`ObjectStore`]
/// trait used by the `file::*` functions.
///
/// A URL key prefix (when present) is applied by wrapping `inner` in an
/// [`object_store::prefix::PrefixStore`] at construction time, so this adapter
/// only translates between [`ObjectKey`] and [`object_store::path::Path`] and
/// maps errors. The conditional operations (`*_if_not_exists`) and `rename` are
/// implemented here via head/copy/delete rather than `object_store`'s native
/// conditional operations, which require per-backend configuration and are not
/// uniformly supported.
struct ObjectStoreAdapter {
	inner: Arc<dyn OsStore>,
}

impl ObjectStoreAdapter {
	/// Convert an [`ObjectKey`] (leading-slash, `/`-delimited) into an
	/// `object_store` [`Path`](OsPath) (no leading slash). `OsPath::from`
	/// ignores empty segments, so the leading slash is dropped.
	fn to_path(key: &ObjectKey) -> OsPath {
		OsPath::from(key.as_str())
	}

	/// Format a backend error into the `Result<_, String>` the trait expects.
	fn err(op: &str, e: &object_store::Error) -> String {
		format!("object store {op} operation failed: {e}")
	}

	/// Whether an `object_store` error is a "not found" error.
	fn is_not_found(e: &object_store::Error) -> bool {
		matches!(e, object_store::Error::NotFound { .. })
	}

	/// The media type a read returned, if the object has one.
	fn content_type(attributes: &Attributes) -> Option<String> {
		attributes.get(&Attribute::ContentType).map(|v| v.as_ref().to_owned())
	}
}

impl ObjectStore for ObjectStoreAdapter {
	fn put<'a>(
		&'a self,
		key: &'a ObjectKey,
		data: Bytes,
	) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
		Box::pin(async move {
			let path = Self::to_path(key);
			self.inner
				.put(&path, PutPayload::from(data))
				.await
				.map_err(|e| Self::err("put", &e))?;
			Ok(())
		})
	}

	fn put_if_not_exists<'a>(
		&'a self,
		key: &'a ObjectKey,
		data: Bytes,
	) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
		Box::pin(async move {
			let path = Self::to_path(key);
			match self.inner.head(&path).await {
				Ok(_) => return Ok(()),
				Err(e) if Self::is_not_found(&e) => {}
				Err(e) => return Err(Self::err("put_if_not_exists (head)", &e)),
			}
			self.inner
				.put(&path, PutPayload::from(data))
				.await
				.map_err(|e| Self::err("put_if_not_exists", &e))?;
			Ok(())
		})
	}

	fn get_streamed<'a>(
		&'a self,
		key: &'a ObjectKey,
		range: Option<ByteRange>,
	) -> Pin<Box<dyn Future<Output = Result<Option<ObjectStream>, String>> + Send + 'a>> {
		Box::pin(async move {
			let path = Self::to_path(key);
			let ranged = range.is_some();
			let opts = GetOptions {
				range: range.clone().map(Into::into),
				..Default::default()
			};

			let res = match self.inner.get_opts(&path, opts).await {
				Ok(res) => res,
				// `NotModified` cannot occur: no precondition is set above.
				// A range past the end of the object arrives as `NotFound` from
				// some backends and as a range error from others, so both map
				// onto the absent case the caller reports as 404 or 416.
				Err(e) if Self::is_not_found(&e) => return Ok(None),
				// A range past the end of the object arrives as a bare
				// `Generic` from some backends, which is also what every
				// transport failure arrives as -- a 5xx, a throttle, a reset,
				// retry exhaustion. Reporting all of those as "absent" would
				// answer an outage with `416` or `404`, both terminal statuses
				// that stop a client retrying, and would book the request as a
				// success in the metrics.
				//
				// So ask the object instead of guessing: if it is there and the
				// range does resolve against its size, the failure was not the
				// range and must propagate. This costs a round trip only on an
				// error path.
				Err(e) if ranged && matches!(e, object_store::Error::Generic { .. }) => {
					match self.inner.head(&path).await {
						Ok(meta)
							if range.as_ref().is_some_and(|r| r.resolve(meta.size).is_none()) =>
						{
							return Ok(None);
						}
						_ => return Err(Self::err("get_streamed", &e)),
					}
				}
				Err(e) => return Err(Self::err("get_streamed", &e)),
			};

			let meta = ObjectMeta {
				size: res.meta.size,
				updated: res.meta.last_modified,
				key: key.to_owned(),
				// Strong on every supported provider: S3 gives the content MD5
				// for a single-part object, and `<hash>-<parts>` for a multipart
				// one. Opaque either way, so it is echoed rather than parsed.
				etag: res.meta.e_tag.clone(),
				content_type: Self::content_type(&res.attributes),
			};
			let range = res.range.clone();

			Ok(Some(ObjectStream {
				meta,
				range,
				stream: res
					.into_stream()
					.map_err(|e| format!("object store get_streamed operation failed: {e}"))
					.boxed(),
			}))
		})
	}

	fn put_streamed<'a>(
		&'a self,
		key: &'a ObjectKey,
		mut data: BoxStream<'static, Result<Bytes, String>>,
		opts: WriteOptions,
	) -> Pin<Box<dyn Future<Output = Result<PutResult, PutError>> + Send + 'a>> {
		Box::pin(async move {
			let path = Self::to_path(key);
			let condition = opts.condition;
			// Sent as the object's `Content-Type`, which S3, GCS and Azure all
			// store and return on every read.
			let mut attributes = Attributes::new();
			if let Some(content_type) = opts.content_type {
				attributes.insert(Attribute::ContentType, content_type.into());
			}

			// Buffer up to one part before deciding how to commit. An object
			// that fits goes out as a single `put` and never opens a multipart
			// upload, which is both a round trip cheaper and nothing to leak.
			let mut buffered: Vec<Bytes> = Vec::new();
			let mut buffered_len = 0usize;
			let mut size = 0u64;

			let outgrew = loop {
				match data.next().await {
					None => break false,
					Some(Err(e)) => return Err(PutError::Failed(e)),
					Some(Ok(chunk)) => {
						size += chunk.len() as u64;
						buffered_len += chunk.len();
						buffered.push(chunk);
						if buffered_len >= PART_SIZE {
							break true;
						}
					}
				}
			};

			if !outgrew {
				let payload = PutPayload::from_iter(buffered);
				// `PutMode::Create` is the backend's own conditional write, so
				// the occupancy test is part of the request rather than a
				// separate `head` a racing upload can slip between.
				let opts = PutOptions {
					mode: match condition {
						PutCondition::Overwrite => PutMode::Overwrite,
						PutCondition::IfNotExists => PutMode::Create,
					},
					attributes,
					..Default::default()
				};
				let res = match self.inner.put_opts(&path, payload, opts).await {
					Ok(res) => res,
					Err(object_store::Error::AlreadyExists {
						..
					}) => return Err(PutError::AlreadyExists),
					Err(e) => return Err(PutError::Failed(Self::err("put_streamed", &e))),
				};
				return Ok(PutResult {
					size,
					etag: res.e_tag,
				});
			}

			// The object outgrew a single request, so the rest streams as a
			// multipart upload. `MultipartGuard` owns it from here: S3, GCS and
			// Azure bill the parts of an upload that is never completed or
			// aborted until a lifecycle rule removes them, and every way this
			// can end early -- a stream error, a part that fails to upload, a
			// completion that fails, or this future being dropped when the
			// client disconnects -- has to release them.
			// A multipart upload cannot carry `PutMode::Create` -- the condition
			// applies to the completion, which `object_store` does not expose --
			// so the key is reserved with an empty conditional `put` first. The
			// completion then overwrites the placeholder. That makes claiming
			// the key atomic, which is the part a racing upload could otherwise
			// win; the window in which the key holds an empty object is the
			// residue, and it closes when this upload completes or is aborted.
			if condition == PutCondition::IfNotExists {
				let opts = PutOptions {
					mode: PutMode::Create,
					..Default::default()
				};
				match self.inner.put_opts(&path, PutPayload::default(), opts).await {
					Ok(_) => {}
					Err(object_store::Error::AlreadyExists {
						..
					}) => return Err(PutError::AlreadyExists),
					Err(e) => return Err(PutError::Failed(Self::err("put_streamed", &e))),
				}
			}

			let upload = self
				.inner
				.put_multipart_opts(
					&path,
					PutMultipartOptions {
						attributes,
						..Default::default()
					},
				)
				.await
				.map_err(|e| PutError::Failed(Self::err("put_streamed", &e)))?;
			let mut guard = MultipartGuard::new(upload, PART_SIZE);

			for chunk in buffered {
				guard
					.push(chunk)
					.await
					.map_err(|e| PutError::Failed(Self::err("put_streamed", &e)))?;
			}
			size += guard.push_stream(&mut data).await?;

			// Completes the upload and hands back its tag directly, so no
			// `head` is needed to read back what the commit already returned.
			// Nothing is visible at `key` before this returns.
			let res = guard
				.finish()
				.await
				.map_err(|e| PutError::Failed(Self::err("put_streamed", &e)))?;

			Ok(PutResult {
				size,
				etag: res.e_tag,
			})
		})
	}

	fn supports_content_type(&self) -> bool {
		true
	}

	fn get<'a>(
		&'a self,
		key: &'a ObjectKey,
	) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, String>> + Send + 'a>> {
		Box::pin(async move {
			let path = Self::to_path(key);
			match self.inner.get(&path).await {
				Ok(result) => {
					let bytes = result.bytes().await.map_err(|e| Self::err("get (read)", &e))?;
					Ok(Some(bytes))
				}
				Err(e) if Self::is_not_found(&e) => Ok(None),
				Err(e) => Err(Self::err("get", &e)),
			}
		})
	}

	fn head<'a>(
		&'a self,
		key: &'a ObjectKey,
	) -> Pin<Box<dyn Future<Output = Result<Option<ObjectMeta>, String>> + Send + 'a>> {
		Box::pin(async move {
			let path = Self::to_path(key);
			// A `HEAD` through `get_opts` rather than `head`: the same single
			// request, but its result carries the attributes `head` drops.
			let opts = GetOptions {
				head: true,
				..Default::default()
			};
			match self.inner.get_opts(&path, opts).await {
				Ok(res) => Ok(Some(ObjectMeta {
					size: res.meta.size,
					updated: res.meta.last_modified,
					key: key.to_owned(),
					etag: res.meta.e_tag.clone(),
					content_type: Self::content_type(&res.attributes),
				})),
				Err(e) if Self::is_not_found(&e) => Ok(None),
				Err(e) => Err(Self::err("head", &e)),
			}
		})
	}

	fn delete<'a>(
		&'a self,
		key: &'a ObjectKey,
	) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
		Box::pin(async move {
			let path = Self::to_path(key);
			// `delete` is idempotent: a missing key is not an error.
			match self.inner.delete(&path).await {
				Ok(()) => Ok(()),
				Err(e) if Self::is_not_found(&e) => Ok(()),
				Err(e) => Err(Self::err("delete", &e)),
			}
		})
	}

	fn exists<'a>(
		&'a self,
		key: &'a ObjectKey,
	) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
		Box::pin(async move {
			let path = Self::to_path(key);
			match self.inner.head(&path).await {
				Ok(_) => Ok(true),
				Err(e) if Self::is_not_found(&e) => Ok(false),
				Err(e) => Err(Self::err("exists", &e)),
			}
		})
	}

	fn copy<'a>(
		&'a self,
		key: &'a ObjectKey,
		target: &'a ObjectKey,
	) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
		Box::pin(async move {
			let from = Self::to_path(key);
			let to = Self::to_path(target);
			match self.inner.copy(&from, &to).await {
				Ok(()) => Ok(()),
				Err(e) if Self::is_not_found(&e) => Ok(()),
				Err(e) => Err(Self::err("copy", &e)),
			}
		})
	}

	fn copy_if_not_exists<'a>(
		&'a self,
		key: &'a ObjectKey,
		target: &'a ObjectKey,
	) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
		Box::pin(async move {
			let from = Self::to_path(key);
			let to = Self::to_path(target);
			match self.inner.head(&to).await {
				Ok(_) => return Ok(()),
				Err(e) if Self::is_not_found(&e) => {}
				Err(e) => return Err(Self::err("copy_if_not_exists (head target)", &e)),
			}
			match self.inner.copy(&from, &to).await {
				Ok(()) => Ok(()),
				Err(e) if Self::is_not_found(&e) => Ok(()),
				Err(e) => Err(Self::err("copy_if_not_exists", &e)),
			}
		})
	}

	fn rename<'a>(
		&'a self,
		key: &'a ObjectKey,
		target: &'a ObjectKey,
	) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
		Box::pin(async move {
			let from = Self::to_path(key);
			let to = Self::to_path(target);
			match self.inner.copy(&from, &to).await {
				Ok(()) => {}
				Err(e) if Self::is_not_found(&e) => return Ok(()),
				Err(e) => return Err(Self::err("rename (copy)", &e)),
			}
			self.inner.delete(&from).await.map_err(|e| Self::err("rename (delete source)", &e))?;
			Ok(())
		})
	}

	fn rename_if_not_exists<'a>(
		&'a self,
		key: &'a ObjectKey,
		target: &'a ObjectKey,
	) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
		Box::pin(async move {
			let from = Self::to_path(key);
			let to = Self::to_path(target);
			match self.inner.head(&to).await {
				Ok(_) => return Ok(()),
				Err(e) if Self::is_not_found(&e) => {}
				Err(e) => return Err(Self::err("rename_if_not_exists (head target)", &e)),
			}
			match self.inner.copy(&from, &to).await {
				Ok(()) => {}
				Err(e) if Self::is_not_found(&e) => return Ok(()),
				Err(e) => return Err(Self::err("rename_if_not_exists (copy)", &e)),
			}
			self.inner
				.delete(&from)
				.await
				.map_err(|e| Self::err("rename_if_not_exists (delete source)", &e))?;
			Ok(())
		})
	}

	fn list<'a>(
		&'a self,
		opts: &'a ListOptions,
	) -> Pin<Box<dyn Future<Output = Result<Vec<ListEntry>, String>> + Send + 'a>> {
		Box::pin(async move {
			// `object_store` matches a prefix by whole path segments, so the
			// backend is asked for the directory and the listing applies the
			// rest of the prefix as a string.
			let directory = opts.directory();
			let directory = (directory != "/").then(|| Self::to_path(&ObjectKey::new(directory)));
			let meta_of = |meta: object_store::ObjectMeta| ObjectMeta {
				key: ObjectKey::new(meta.location.to_string()),
				size: meta.size,
				updated: meta.last_modified,
				etag: meta.e_tag,
				content_type: None,
			};

			let mut listing = Listing::new(opts);
			if opts.delimiter {
				let result = self
					.inner
					.list_with_delimiter(directory.as_ref())
					.await
					.map_err(|e| Self::err("list", &e))?;
				let mut candidates: Vec<ListEntry> = result
					.common_prefixes
					.into_iter()
					.map(|p| ListEntry::Prefix(format!("/{p}/")))
					.chain(result.objects.into_iter().map(|m| ListEntry::Object(meta_of(m))))
					.collect();
				candidates.sort_by(|a, b| a.key().cmp(b.key()));
				for candidate in candidates {
					let more = match candidate {
						ListEntry::Object(meta) => listing.push_object(meta),
						ListEntry::Prefix(group) => listing.push_prefix(group),
					};
					if !more {
						break;
					}
				}
			} else {
				let offset = opts.start.as_deref().map(|s| OsPath::from(s.trim_start_matches('/')));
				let mut stream = match &offset {
					Some(offset) => self.inner.list_with_offset(directory.as_ref(), offset),
					None => self.inner.list(directory.as_ref()),
				};
				while !listing.is_full() {
					let Some(item) = stream.next().await else {
						break;
					};
					let meta = item.map_err(|e| Self::err("list", &e))?;
					if !listing.push_object(meta_of(meta)) {
						break;
					}
				}
			}
			Ok(listing.finish())
		})
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Mutex;
	use std::sync::atomic::{AtomicUsize, Ordering};
	use std::time::Duration;

	use futures::stream;
	use object_store::{ClientConfigKey, UploadPart};

	use super::*;

	fn s3(url: &str) -> Result<S3Params, Error> {
		S3Params::parse(&Url::parse(url).expect("valid url"))
	}
	fn gcs(url: &str) -> Result<GcsParams, Error> {
		GcsParams::parse(&Url::parse(url).expect("valid url"))
	}
	fn azure(url: &str) -> Result<AzureParams, Error> {
		AzureParams::parse(&Url::parse(url).expect("valid url"))
	}

	/// The cloud adapter answers listings as every other backend does.
	/// `object_store`'s in-memory store matches a prefix by whole path
	/// segments, as S3, GCS and Azure do through it, which is the behaviour
	/// the adapter has to bridge to a string prefix.
	#[tokio::test]
	async fn list_semantics_match_the_other_backends() {
		use super::super::list_conformance;

		let adapter = || ObjectStoreAdapter {
			inner: Arc::new(object_store::memory::InMemory::new()),
		};
		list_conformance::check("cloud", &adapter()).await;
		super::super::assert_put_streamed_contract(&adapter()).await;
		list_conformance::check_prefixed("prefixed cloud", Arc::new(adapter())).await;
	}

	/// Non-cloud schemes fall through so the memory/file backends handle them.
	#[test]
	fn connect_ignores_non_cloud_schemes() {
		for url in ["memory://", "file:///tmp/data", "http://example.com/x", "not a url"] {
			assert!(
				connect(url).expect("parse should not error").is_none(),
				"expected None for {url}"
			);
		}
	}

	// ---- S3 (contract preserved from earlier releases) ----

	#[test]
	fn s3_aws_style_uses_named_region_without_endpoint() {
		let p = s3("s3:/my-bucket?access_key=foo&secret_key=bar&region=us-west-2").unwrap();
		assert_eq!(p.bucket, "my-bucket");
		assert_eq!(p.region.as_deref(), Some("us-west-2"));
		assert_eq!(p.endpoint, None);
		assert!(!p.allow_http);
		assert_eq!(p.access_key.as_deref(), Some("foo"));
		assert_eq!(p.secret_key.as_deref(), Some("bar"));
		assert_eq!(p.prefix, None);
	}

	/// A session token in the environment belongs to the environment's keys, so
	/// the client does not sign the URL's key and secret with it; without URL
	/// credentials the environment's whole credential is used.
	#[test]
	fn url_credentials_do_not_take_a_session_token_from_the_environment() {
		let environment = || {
			[
				("AWS_ACCESS_KEY_ID", "AKIAAMBIENT"),
				("AWS_SECRET_ACCESS_KEY", "ambient-secret"),
				("AWS_SESSION_TOKEN", "ambient-token"),
				("AWS_ENDPOINT", "https://ambient.example"),
				("HOME", "/root"),
			]
			.map(|(key, value)| (key.to_owned(), value.to_owned()))
		};
		let token = |builder: &AmazonS3Builder| builder.get_config_value(&AmazonS3ConfigKey::Token);
		let key =
			|builder: &AmazonS3Builder| builder.get_config_value(&AmazonS3ConfigKey::AccessKeyId);

		let explicit =
			s3("s3:/bucket?access_key=foo&secret_key=bar").unwrap().builder(environment());
		assert_eq!(token(&explicit), None);
		assert_eq!(key(&explicit).as_deref(), Some("foo"));
		assert_eq!(
			explicit.get_config_value(&AmazonS3ConfigKey::Endpoint).as_deref(),
			Some("https://ambient.example"),
			"the environment's other settings still apply"
		);

		let ambient = s3("s3:/bucket").unwrap().builder(environment());
		assert_eq!(token(&ambient).as_deref(), Some("ambient-token"));
		assert_eq!(key(&ambient).as_deref(), Some("AKIAAMBIENT"));
	}

	/// The environment as pairs of owned strings, standing in for the process
	/// environment.
	fn fake_environment(vars: &[(&str, &str)]) -> Vec<(String, String)> {
		vars.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect()
	}

	/// A service account the URL names is the whole GCS credential: an ambient
	/// one of the other form, which the builder refuses alongside it, and an
	/// ambient application credential or bearer token are not read, while the
	/// environment's other settings still apply. Without one in the URL, the
	/// environment's credential is used.
	#[test]
	fn gcs_url_credentials_do_not_take_a_credential_from_the_environment() {
		let environment = || {
			fake_environment(&[
				("SERVICE_ACCOUNT", "/ambient/plain.json"),
				("GOOGLE_SERVICE_ACCOUNT", "/ambient/sa.json"),
				("GOOGLE_APPLICATION_CREDENTIALS", "/ambient/adc.json"),
				("GOOGLE_BEARER_TOKEN", "ambient-token"),
				("GOOGLE_BASE_URL", "https://ambient.example"),
				("HOME", "/root"),
			])
		};
		let value = |builder: &GoogleCloudStorageBuilder, key: GoogleConfigKey| {
			builder.get_config_value(&key)
		};

		let keyed = gcs("gs://bucket?service_account_key=url-key").unwrap().builder(environment());
		assert_eq!(value(&keyed, GoogleConfigKey::ServiceAccountKey).as_deref(), Some("url-key"));
		assert_eq!(value(&keyed, GoogleConfigKey::ServiceAccount), None);
		assert_eq!(value(&keyed, GoogleConfigKey::ApplicationCredentials), None);
		assert_eq!(value(&keyed, GoogleConfigKey::BearerToken), None);
		assert_eq!(
			value(&keyed, GoogleConfigKey::BaseUrl).as_deref(),
			Some("https://ambient.example"),
			"the environment's other settings still apply"
		);

		let pathed =
			gcs("gs://bucket?service_account=/url/sa.json").unwrap().builder(environment());
		assert_eq!(
			value(&pathed, GoogleConfigKey::ServiceAccount).as_deref(),
			Some("/url/sa.json")
		);
		assert_eq!(value(&pathed, GoogleConfigKey::ServiceAccountKey), None);

		let ambient = gcs("gs://bucket").unwrap().builder(environment());
		assert_eq!(
			value(&ambient, GoogleConfigKey::ServiceAccount).as_deref(),
			Some("/ambient/sa.json"),
			"a GOOGLE_ setting is applied after SERVICE_ACCOUNT, as from_env applies it"
		);
		assert_eq!(value(&ambient, GoogleConfigKey::BearerToken).as_deref(), Some("ambient-token"));
	}

	/// An access key or SAS token the URL gives is the whole Azure credential: an
	/// ambient bearer token, which the builder prefers to an access key, an
	/// ambient access key, which it prefers to a SAS token, and an ambient
	/// credential type or identity are not read, while the environment's other
	/// settings still apply. Without one in the URL, the environment's
	/// credentials are used.
	#[test]
	fn azure_url_credentials_do_not_take_a_credential_from_the_environment() {
		let environment = || {
			fake_environment(&[
				("AZURE_STORAGE_ACCOUNT_KEY", "ambient-key"),
				("AZURE_STORAGE_TOKEN", "ambient-token"),
				("AZURE_STORAGE_SAS_TOKEN", "ambient-sas"),
				("AZURE_CLIENT_ID", "ambient-client"),
				("AZURE_CREDENTIAL_TYPE", "client_secret"),
				("IDENTITY_ENDPOINT", "http://ambient-msi"),
				("AZURE_STORAGE_ENDPOINT", "https://ambient.example"),
				("HOME", "/root"),
			])
		};
		let value =
			|builder: &MicrosoftAzureBuilder, key: AzureConfigKey| builder.get_config_value(&key);

		for url in [
			"az://account/container?access_key=url-key",
			"az://account/container?sas_token=sv%3D2022",
		] {
			let explicit = azure(url).unwrap().builder(environment());
			for key in [
				AzureConfigKey::Token,
				AzureConfigKey::SasKey,
				AzureConfigKey::ClientId,
				AzureConfigKey::CredentialType,
				AzureConfigKey::MsiEndpoint,
			] {
				assert_eq!(value(&explicit, key), None, "{url}: {key:?}");
			}
			assert_eq!(
				value(&explicit, AzureConfigKey::Endpoint).as_deref(),
				Some("https://ambient.example"),
				"{url}: the environment's other settings still apply"
			);
		}
		let keyed =
			azure("az://account/container?access_key=url-key").unwrap().builder(environment());
		assert_eq!(value(&keyed, AzureConfigKey::AccessKey).as_deref(), Some("url-key"));
		let signed =
			azure("az://account/container?sas_token=sv%3D2022").unwrap().builder(environment());
		assert_eq!(value(&signed, AzureConfigKey::AccessKey), None);

		let ambient = azure("az://account/container").unwrap().builder(environment());
		assert_eq!(value(&ambient, AzureConfigKey::AccessKey).as_deref(), Some("ambient-key"));
		assert_eq!(value(&ambient, AzureConfigKey::Token).as_deref(), Some("ambient-token"));
		assert_eq!(
			value(&ambient, AzureConfigKey::MsiEndpoint).as_deref(),
			Some("http://ambient-msi")
		);
	}

	/// `?anonymous` on S3 sends requests unsigned, and the environment's
	/// credentials are not read: an ambient half of a key pair, which would fail
	/// the build, and an ambient session token or web identity are dropped.
	#[test]
	fn s3_anonymous_signs_nothing_and_reads_no_ambient_credential() {
		let environment = fake_environment(&[
			("AWS_ACCESS_KEY_ID", "AKIAHALFPAIR"),
			("AWS_SESSION_TOKEN", "ambient-token"),
			("AWS_WEB_IDENTITY_TOKEN_FILE", "/ambient/token"),
			("AWS_ROLE_ARN", "arn:aws:iam::1:role/ambient"),
			("AWS_ENDPOINT", "https://ambient.example"),
		]);
		for url in ["s3:/bucket?anonymous", "s3:/bucket?anonymous=true", "s3:/bucket?anonymous=1"] {
			assert_eq!(s3(url).unwrap().anonymous, Some(true), "{url}");
		}
		assert_eq!(s3("s3:/bucket?anonymous=false").unwrap().anonymous, Some(false));
		assert_eq!(s3("s3:/bucket").unwrap().anonymous, None);
		let builder = s3("s3:/bucket?anonymous").unwrap().builder(environment);
		let value = |key: AmazonS3ConfigKey| builder.get_config_value(&key);
		assert_eq!(value(AmazonS3ConfigKey::SkipSignature).as_deref(), Some("true"));
		for key in [
			AmazonS3ConfigKey::AccessKeyId,
			AmazonS3ConfigKey::Token,
			AmazonS3ConfigKey::WebIdentityTokenFile,
			AmazonS3ConfigKey::RoleArn,
		] {
			assert_eq!(value(key), None, "{key:?}");
		}
		assert_eq!(
			value(AmazonS3ConfigKey::Endpoint).as_deref(),
			Some("https://ambient.example"),
			"the environment's other settings still apply"
		);
		assert!(builder.build().is_ok(), "an anonymous client must build");
	}

	/// Credentials and anonymous access in one URL contradict each other, on
	/// every cloud scheme, and are refused rather than one silently dropped.
	#[test]
	fn url_credentials_and_anonymous_access_are_refused_together() {
		for url in [
			"s3:/bucket?access_key=a&secret_key=b&anonymous",
			"s3://key:secret@host/bucket?anonymous=true",
		] {
			assert!(matches!(s3(url), Err(Error::InvalidBucketUrl(_))), "{url}");
		}
		for url in [
			"gs://bucket?service_account=/sa.json&anonymous",
			"gs://bucket?service_account_key=key&anonymous=1",
		] {
			assert!(matches!(gcs(url), Err(Error::InvalidBucketUrl(_))), "{url}");
		}
		for url in [
			"az://account/container?access_key=key&anonymous",
			"az://account/container?sas_token=sv%3D2022&anonymous=true",
		] {
			assert!(matches!(azure(url), Err(Error::InvalidBucketUrl(_))), "{url}");
		}
		assert!(s3("s3:/bucket?access_key=a&secret_key=b&anonymous=false").is_ok());
	}

	/// An ambient setting to skip signing would send the URL's credentials
	/// unused, so it is not read when the URL gives credentials; without them it
	/// applies.
	#[test]
	fn an_ambient_skip_signature_is_not_read_with_url_credentials() {
		let aws = fake_environment(&[("AWS_SKIP_SIGNATURE", "true")]);
		let skip =
			|builder: &AmazonS3Builder| builder.get_config_value(&AmazonS3ConfigKey::SkipSignature);
		let explicit = s3("s3:/bucket?access_key=a&secret_key=b").unwrap().builder(aws.clone());
		assert_eq!(skip(&explicit).as_deref(), Some("false"));
		let ambient = s3("s3:/bucket").unwrap().builder(aws);
		assert_eq!(skip(&ambient).as_deref(), Some("true"));

		let google = fake_environment(&[("GOOGLE_SKIP_SIGNATURE", "true")]);
		let explicit = gcs("gs://bucket?service_account_key=key").unwrap().builder(google.clone());
		assert_eq!(
			explicit.get_config_value(&GoogleConfigKey::SkipSignature).as_deref(),
			Some("false")
		);
		let ambient = gcs("gs://bucket").unwrap().builder(google);
		assert_eq!(
			ambient.get_config_value(&GoogleConfigKey::SkipSignature).as_deref(),
			Some("true")
		);

		let azure_env = fake_environment(&[("AZURE_SKIP_SIGNATURE", "true")]);
		let explicit =
			azure("az://account/container?access_key=key").unwrap().builder(azure_env.clone());
		assert_eq!(
			explicit.get_config_value(&AzureConfigKey::SkipSignature).as_deref(),
			Some("false")
		);
		let ambient = azure("az://account/container").unwrap().builder(azure_env);
		assert_eq!(
			ambient.get_config_value(&AzureConfigKey::SkipSignature).as_deref(),
			Some("true")
		);
	}

	/// A URL that names `anonymous` decides whether requests are signed, so an
	/// explicit `false` or `0` turns an ambient setting to skip signing off, while
	/// a URL that does not name it leaves the ambient setting to apply.
	#[test]
	fn an_explicit_anonymous_off_overrides_an_ambient_skip_signature() {
		let aws = fake_environment(&[("AWS_SKIP_SIGNATURE", "true")]);
		let google = fake_environment(&[("GOOGLE_SKIP_SIGNATURE", "true")]);
		let azure_env = fake_environment(&[("AZURE_SKIP_SIGNATURE", "true")]);
		for (query, expected) in
			[("?anonymous=false", "false"), ("?anonymous=0", "false"), ("", "true")]
		{
			let s3_builder = s3(&format!("s3:/bucket{query}")).unwrap().builder(aws.clone());
			assert_eq!(
				s3_builder.get_config_value(&AmazonS3ConfigKey::SkipSignature).as_deref(),
				Some(expected),
				"s3 {query}"
			);
			let gcs_builder = gcs(&format!("gs://bucket{query}")).unwrap().builder(google.clone());
			assert_eq!(
				gcs_builder.get_config_value(&GoogleConfigKey::SkipSignature).as_deref(),
				Some(expected),
				"gcs {query}"
			);
			let azure_builder = azure(&format!("az://account/container{query}"))
				.unwrap()
				.builder(azure_env.clone());
			assert_eq!(
				azure_builder.get_config_value(&AzureConfigKey::SkipSignature).as_deref(),
				Some(expected),
				"azure {query}"
			);
		}
	}

	/// Anonymous GCS and Azure clients read no ambient credential either, so an
	/// ambient one that cannot be used does not stop them from being built.
	#[test]
	fn anonymous_gcs_and_azure_read_no_ambient_credential() {
		let google = fake_environment(&[
			("GOOGLE_SERVICE_ACCOUNT", "/missing/sa.json"),
			("GOOGLE_BEARER_TOKEN", "ambient-token"),
		]);
		let builder = gcs("gs://bucket?anonymous").unwrap().builder(google);
		assert_eq!(builder.get_config_value(&GoogleConfigKey::ServiceAccount), None);
		assert_eq!(builder.get_config_value(&GoogleConfigKey::BearerToken), None);
		assert_eq!(
			builder.get_config_value(&GoogleConfigKey::SkipSignature).as_deref(),
			Some("true")
		);

		let azure_env = fake_environment(&[
			("AZURE_STORAGE_ACCOUNT_KEY", "not base64!"),
			("AZURE_STORAGE_TOKEN", "ambient-token"),
		]);
		let builder = azure("az://account/container?anonymous").unwrap().builder(azure_env);
		assert_eq!(builder.get_config_value(&AzureConfigKey::AccessKey), None);
		assert_eq!(builder.get_config_value(&AzureConfigKey::Token), None);
		assert_eq!(
			builder.get_config_value(&AzureConfigKey::SkipSignature).as_deref(),
			Some("true")
		);
	}

	/// A region the URL names is the client's; without one, the environment's
	/// `AWS_REGION` or `AWS_DEFAULT_REGION` is kept.
	#[test]
	fn s3_region_is_the_urls_or_else_the_environments() {
		let region =
			|builder: &AmazonS3Builder| builder.get_config_value(&AmazonS3ConfigKey::Region);
		for name in ["AWS_REGION", "AWS_DEFAULT_REGION"] {
			let environment = || vec![(name.to_owned(), "eu-west-1".to_owned())];
			let ambient = s3("s3:/bucket").unwrap().builder(environment());
			assert_eq!(region(&ambient).as_deref(), Some("eu-west-1"), "{name}");
			let named = s3("s3:/bucket?region=us-west-2").unwrap().builder(environment());
			assert_eq!(region(&named).as_deref(), Some("us-west-2"), "{name}");
		}
		assert_eq!(s3("s3:/my-bucket?access_key=foo&secret_key=bar").unwrap().region, None);
	}

	/// A `region` with no value names no region, so the environment's is kept.
	#[test]
	fn s3_an_empty_region_keeps_the_environments() {
		let environment = || vec![("AWS_REGION".to_owned(), "eu-west-1".to_owned())];
		for url in ["s3:/bucket?region=", "s3:/bucket?region"] {
			let params = s3(url).unwrap();
			assert_eq!(params.region, None, "{url}");
			let builder = params.builder(environment());
			assert_eq!(
				builder.get_config_value(&AmazonS3ConfigKey::Region).as_deref(),
				Some("eu-west-1"),
				"{url}"
			);
		}
	}

	/// A scheme that names the protocol decides whether plain HTTP is allowed,
	/// even to an endpoint the environment sets; plain `s3` leaves it to the
	/// environment.
	#[test]
	fn s3_a_named_protocol_decides_whether_http_is_allowed() {
		let allow_http = |url: &str, environment: Vec<(String, String)>| {
			s3(url)
				.unwrap()
				.builder(environment)
				.get_config_value(&AmazonS3ConfigKey::Client(ClientConfigKey::AllowHttp))
		};
		let plaintext = || {
			vec![
				("AWS_ENDPOINT".to_owned(), "http://minio.local:9000".to_owned()),
				("AWS_ALLOW_HTTP".to_owned(), "true".to_owned()),
			]
		};
		assert_eq!(allow_http("s3+https:/bucket", plaintext()).as_deref(), Some("false"));
		assert_eq!(allow_http("s3:/bucket", plaintext()).as_deref(), Some("true"));
		assert_eq!(allow_http("s3+http:/bucket", Vec::new()).as_deref(), Some("true"));
		assert_eq!(allow_http("s3:/bucket", Vec::new()).as_deref(), Some("false"));
	}

	/// The settings `connect` refuses whatever the environment holds are named
	/// without building a client.
	#[test]
	fn settings_the_client_refuses_are_named() {
		for url in [
			"s3://AKIA@minio.local/bucket",
			"s3:/bucket?access_key=key",
			"s3:/bucket?secret_key=secret",
			"s3://key:secret@minio.local/bucket?anonymous",
			"s3:/bucket?access_key=key&secret_key=secret&anonymous=true",
			"gs://bucket?service_account=/sa.json&anonymous",
			"gs://bucket?service_account=/sa.json&service_account_key=%7B%7D",
			"az://account/container?access_key=key&anonymous",
		] {
			assert!(refuses_settings(url), "{url}");
		}
		for url in [
			"s3://key:secret@minio.local/bucket",
			"s3://key:secret@minio.local/bucket?anonymous=false",
			"s3:/bucket?anonymous",
			"gs://bucket?service_account=/sa.json",
			"gs://bucket?anonymous",
			"az://account/container?access_key=key",
			"file:///var/exports",
		] {
			assert!(!refuses_settings(url), "{url}");
		}
	}

	/// An anonymous Cloud Storage client reads no application default
	/// credentials, so one it could not use does not fail it; a signing client
	/// still reads them.
	#[test]
	fn gcs_anonymous_reads_no_application_default_credentials() {
		let missing = "/nonexistent/application_default_credentials.json";
		let anonymous = gcs("gs://bucket?anonymous").unwrap().builder(Vec::new());
		assert!(anonymous.with_application_credentials(missing).build().is_ok());
		let signing = gcs("gs://bucket").unwrap().builder(Vec::new());
		assert!(signing.with_application_credentials(missing).build().is_err());
	}

	/// A URL that names `use_emulator` decides it over the environment, and the
	/// emulator reads no credential of the environment.
	#[test]
	fn azure_use_emulator_is_the_urls_and_reads_no_ambient_credential() {
		let use_emulator = |builder: &MicrosoftAzureBuilder| {
			builder.get_config_value(&AzureConfigKey::UseEmulator)
		};
		let ambient = || {
			[
				("AZURE_STORAGE_USE_EMULATOR", "true"),
				("AZURE_STORAGE_ACCOUNT_KEY", "not-a-key"),
				("AZURE_STORAGE_TOKEN", "t"),
			]
			.map(|(key, value)| (key.to_owned(), value.to_owned()))
			.to_vec()
		};
		let off = azure("az://account/container?use_emulator=false").unwrap().builder(ambient());
		assert_eq!(use_emulator(&off).as_deref(), Some("false"));
		let unnamed = azure("az://account/container").unwrap().builder(ambient());
		assert_eq!(use_emulator(&unnamed).as_deref(), Some("true"));
		let on = azure("az://account/container?use_emulator").unwrap().builder(ambient());
		assert_eq!(use_emulator(&on).as_deref(), Some("true"));
		assert_eq!(on.get_config_value(&AzureConfigKey::AccessKey), None);
		assert_eq!(on.get_config_value(&AzureConfigKey::Token), None);
	}

	#[test]
	fn s3_userinfo_credentials_and_custom_https_endpoint() {
		let p = s3("s3://foo:bar@s3.eu-central-003.backblazeb2.com/my-bucket?prefix=/archive/2022")
			.unwrap();
		assert_eq!(p.bucket, "my-bucket");
		assert_eq!(p.prefix.as_deref(), Some("/archive/2022"));
		assert_eq!(p.endpoint.as_deref(), Some("https://s3.eu-central-003.backblazeb2.com"));
		assert!(!p.allow_http);
		assert_eq!(p.access_key.as_deref(), Some("foo"));
		assert_eq!(p.secret_key.as_deref(), Some("bar"));
	}

	/// Regression: the endpoint must keep a non-default port (`host_str()` drops
	/// it) so S3-compatible services such as MinIO on `:9000` work.
	#[test]
	fn s3_plus_http_preserves_port_and_allows_http() {
		let p = s3("s3+http://foo:bar@minio.local:9000/my-bucket?prefix=/tmp").unwrap();
		assert_eq!(p.bucket, "my-bucket");
		assert_eq!(p.endpoint.as_deref(), Some("http://minio.local:9000"));
		assert!(p.allow_http);
		assert_eq!(p.prefix.as_deref(), Some("/tmp"));
	}

	/// A boxed future in the shape the [`MultipartUpload`] methods return.
	type UploadFuture<'a, T> = Pin<Box<dyn Future<Output = object_store::Result<T>> + Send + 'a>>;

	/// The result of a completed upload, which this module does not read.
	fn put_result() -> object_store::PutResult {
		object_store::PutResult {
			e_tag: None,
			version: None,
			extensions: Default::default(),
		}
	}

	/// A multipart upload whose parts fail, or whose completion fails, and which
	/// counts what it is asked to do.
	#[derive(Debug)]
	struct Failing {
		parts_fail: bool,
		completes: Arc<AtomicUsize>,
		aborts: Arc<AtomicUsize>,
	}

	impl Failing {
		fn upload(
			parts_fail: bool,
		) -> (Box<dyn MultipartUpload>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
			let completes = Arc::new(AtomicUsize::new(0));
			let aborts = Arc::new(AtomicUsize::new(0));
			let upload = Self {
				parts_fail,
				completes: Arc::clone(&completes),
				aborts: Arc::clone(&aborts),
			};
			(Box::new(upload), completes, aborts)
		}
	}

	impl MultipartUpload for Failing {
		fn put_part(&mut self, _data: PutPayload) -> UploadPart {
			let fail = self.parts_fail;
			Box::pin(async move {
				if fail {
					Err(object_store::Error::Generic {
						store: "test",
						source: "a part did not upload".into(),
					})
				} else {
					Ok(())
				}
			})
		}

		fn complete<'life0, 'async_trait>(
			&'life0 mut self,
		) -> UploadFuture<'async_trait, object_store::PutResult>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			self.completes.fetch_add(1, Ordering::SeqCst);
			let fail = !self.parts_fail;
			Box::pin(async move {
				if fail {
					Err(object_store::Error::Generic {
						store: "test",
						source: "the completion was refused".into(),
					})
				} else {
					Ok(put_result())
				}
			})
		}

		fn abort<'life0, 'async_trait>(&'life0 mut self) -> UploadFuture<'async_trait, ()>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			self.aborts.fetch_add(1, Ordering::SeqCst);
			Box::pin(async { Ok(()) })
		}
	}

	/// A part that fails ends the upload at `finish`, and the guard aborts it
	/// before `finish` returns: the parts already stored are billed until then.
	#[tokio::test]
	async fn a_part_that_fails_is_aborted_when_the_upload_finishes() {
		let (upload, completes, aborts) = Failing::upload(true);
		let mut guard = MultipartGuard::new(upload, 4);
		guard.push(Bytes::from_static(b"1234")).await.expect("no part has been sent yet");
		assert!(guard.finish().await.is_err());
		assert_eq!(aborts.load(Ordering::SeqCst), 1, "the upload must be aborted once");
		assert_eq!(completes.load(Ordering::SeqCst), 0);
		drop(guard);
		tokio::time::sleep(Duration::from_millis(50)).await;
		assert_eq!(aborts.load(Ordering::SeqCst), 1, "a released upload is not aborted again");
	}

	/// A part that fails while the body is still being read ends the upload at
	/// the wait for room, and is aborted there.
	#[tokio::test]
	async fn a_part_that_fails_is_aborted_while_the_body_is_still_streaming() {
		let (upload, _completes, aborts) = Failing::upload(true);
		let mut guard = MultipartGuard::new(upload, 4);
		guard.push(Bytes::from_static(b"1234")).await.expect("no part has been sent yet");
		assert!(guard.wait_for_room(1).await.is_err());
		assert_eq!(aborts.load(Ordering::SeqCst), 1, "the upload must be aborted once");
	}

	/// A completion that fails is aborted once.
	#[tokio::test]
	async fn a_completion_that_fails_is_aborted_once() {
		let (upload, completes, aborts) = Failing::upload(false);
		let mut guard = MultipartGuard::new(upload, 4);
		guard.push(Bytes::from_static(b"1234")).await.expect("no part has been sent yet");
		assert!(guard.finish().await.is_err());
		assert_eq!(completes.load(Ordering::SeqCst), 1);
		assert_eq!(aborts.load(Ordering::SeqCst), 1, "the upload must be aborted once");
	}

	/// A [`Recording`] upload, the sizes of the parts it was sent and the count of
	/// its aborts.
	type Recorded = (Box<dyn MultipartUpload>, Arc<Mutex<Vec<usize>>>, Arc<AtomicUsize>);

	/// A multipart upload whose parts and completion succeed, which records the
	/// size of every part it is sent, in order, and counts its aborts.
	#[derive(Debug)]
	struct Recording {
		sizes: Arc<Mutex<Vec<usize>>>,
		aborts: Arc<AtomicUsize>,
	}

	impl Recording {
		fn upload() -> Recorded {
			let sizes = Arc::new(Mutex::new(Vec::new()));
			let aborts = Arc::new(AtomicUsize::new(0));
			let upload = Self {
				sizes: Arc::clone(&sizes),
				aborts: Arc::clone(&aborts),
			};
			(Box::new(upload), sizes, aborts)
		}
	}

	impl MultipartUpload for Recording {
		fn put_part(&mut self, data: PutPayload) -> UploadPart {
			self.sizes.lock().unwrap().push(data.content_length());
			Box::pin(async { Ok(()) })
		}

		fn complete<'life0, 'async_trait>(
			&'life0 mut self,
		) -> UploadFuture<'async_trait, object_store::PutResult>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			Box::pin(async { Ok(put_result()) })
		}

		fn abort<'life0, 'async_trait>(&'life0 mut self) -> UploadFuture<'async_trait, ()>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			self.aborts.fetch_add(1, Ordering::SeqCst);
			Box::pin(async { Ok(()) })
		}
	}

	/// An empty piece after a full part, such as the empty frame that can end a
	/// request body, adds no part: S3-compatible stores and Azure refuse an empty
	/// part.
	#[tokio::test]
	async fn an_empty_piece_after_a_full_part_sends_no_empty_part() {
		let (upload, sizes, aborts) = Recording::upload();
		let mut guard = MultipartGuard::new(upload, 4);
		guard.push(Bytes::from_static(b"1234")).await.unwrap();
		guard.push(Bytes::new()).await.unwrap();
		assert!(guard.finish().await.is_ok());
		assert_eq!(*sizes.lock().unwrap(), [4]);
		assert_eq!(aborts.load(Ordering::SeqCst), 0);
	}

	/// A piece larger than a part, such as a whole body written at once, is cut
	/// into parts of the part size, the last holding what is left.
	#[tokio::test]
	async fn a_piece_larger_than_a_part_is_sent_as_parts_of_the_part_size() {
		let (upload, sizes, _aborts) = Recording::upload();
		let mut guard = MultipartGuard::new(upload, 4);
		guard.push(Bytes::from_static(b"1234567890")).await.unwrap();
		assert!(guard.finish().await.is_ok());
		assert_eq!(*sizes.lock().unwrap(), [4, 4, 2]);
	}

	/// A body that errors part way is how a cancelled or disconnected upload is
	/// signalled, and the upload is aborted before the error is returned, not
	/// left to a detached task that a runtime shutting down could cut off.
	#[tokio::test]
	async fn a_body_that_errors_is_aborted_before_the_error_is_returned() {
		let (upload, sizes, aborts) = Recording::upload();
		let mut guard = MultipartGuard::new(upload, 4);
		let mut body: BoxStream<'static, Result<Bytes, String>> = stream::iter([
			Ok(Bytes::from_static(b"12345678")),
			Err("the export was cancelled".to_string()),
		])
		.boxed();
		let err = guard.push_stream(&mut body).await.unwrap_err();
		assert!(matches!(err, PutError::Failed(ref e) if e == "the export was cancelled"), "{err}");
		assert_eq!(aborts.load(Ordering::SeqCst), 1, "the abort must be awaited before returning");
		assert_eq!(*sizes.lock().unwrap(), [4, 4]);
		drop(guard);
		tokio::time::sleep(Duration::from_millis(50)).await;
		assert_eq!(aborts.load(Ordering::SeqCst), 1, "a released upload is not aborted again");
	}

	/// A multipart upload that stalls where it is told to, either on its parts or
	/// on its completion, and which counts the aborts it is asked for.
	#[derive(Debug)]
	struct Stalled {
		stall_parts: bool,
		aborts: Arc<AtomicUsize>,
	}

	impl MultipartUpload for Stalled {
		fn put_part(&mut self, _data: PutPayload) -> UploadPart {
			if self.stall_parts {
				Box::pin(std::future::pending())
			} else {
				Box::pin(async { Ok(()) })
			}
		}

		fn complete<'life0, 'async_trait>(
			&'life0 mut self,
		) -> UploadFuture<'async_trait, object_store::PutResult>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			if self.stall_parts {
				Box::pin(async { Ok(put_result()) })
			} else {
				Box::pin(std::future::pending())
			}
		}

		fn abort<'life0, 'async_trait>(&'life0 mut self) -> UploadFuture<'async_trait, ()>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			self.aborts.fetch_add(1, Ordering::SeqCst);
			Box::pin(async { Ok(()) })
		}
	}

	/// Drops a `finish` that is stalled on its parts or on its completion, and
	/// returns how many times the upload was aborted once the detached abort had
	/// time to run.
	async fn aborts_after_a_finish_is_dropped(stall_parts: bool) -> usize {
		let aborts = Arc::new(AtomicUsize::new(0));
		let upload = Stalled {
			stall_parts,
			aborts: Arc::clone(&aborts),
		};
		let mut guard = MultipartGuard::new(Box::new(upload), 4);
		guard.push(Bytes::from_static(b"1234")).await.expect("no part has been sent yet");
		let finish = tokio::time::timeout(Duration::from_millis(100), guard.finish());
		assert!(finish.await.is_err(), "the upload must still be waiting");
		drop(guard);
		for _ in 0..100 {
			if aborts.load(Ordering::SeqCst) > 0 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		// Long enough for a second abort to show.
		tokio::time::sleep(Duration::from_millis(50)).await;
		aborts.load(Ordering::SeqCst)
	}

	/// A `finish` dropped while it waits for a part -- the lease ran out, or the
	/// export was cancelled -- leaves the parts stored so far billed unless the
	/// guard aborts the upload.
	#[tokio::test]
	async fn a_finish_dropped_while_waiting_for_a_part_aborts_the_upload() {
		assert_eq!(aborts_after_a_finish_is_dropped(true).await, 1);
	}

	/// The same for a `finish` dropped while the completion is in flight.
	#[tokio::test]
	async fn a_finish_dropped_while_completing_aborts_the_upload() {
		assert_eq!(aborts_after_a_finish_is_dropped(false).await, 1);
	}

	/// A `finish` that completed leaves nothing to abort.
	#[tokio::test]
	async fn a_finish_that_completed_does_not_abort_the_upload() {
		let aborts = Arc::new(AtomicUsize::new(0));
		// No bytes are written, so no part stalls, and this mock completes at once.
		let mut guard = MultipartGuard::new(
			Box::new(Stalled {
				stall_parts: true,
				aborts: Arc::clone(&aborts),
			}),
			4,
		);
		assert!(guard.finish().await.is_ok());
		drop(guard);
		tokio::time::sleep(Duration::from_millis(50)).await;
		assert_eq!(aborts.load(Ordering::SeqCst), 0);
	}

	/// A multipart upload whose first part fails at once while the second is
	/// still being sent, which records whether the abort found a part in flight.
	#[derive(Debug)]
	struct Racing {
		parts: Arc<AtomicUsize>,
		started: Arc<AtomicUsize>,
		in_flight: Arc<AtomicUsize>,
		raced: Arc<AtomicUsize>,
	}

	/// Counts a part as in flight until its future is dropped or finishes.
	struct InFlight(Arc<AtomicUsize>);

	impl Drop for InFlight {
		fn drop(&mut self) {
			self.0.fetch_sub(1, Ordering::SeqCst);
		}
	}

	impl MultipartUpload for Racing {
		fn put_part(&mut self, _data: PutPayload) -> UploadPart {
			let first = self.parts.fetch_add(1, Ordering::SeqCst) == 0;
			let started = Arc::clone(&self.started);
			let in_flight = Arc::clone(&self.in_flight);
			Box::pin(async move {
				started.fetch_add(1, Ordering::SeqCst);
				in_flight.fetch_add(1, Ordering::SeqCst);
				let _counted = InFlight(in_flight);
				if first {
					Err(object_store::Error::Generic {
						store: "test",
						source: "a part did not upload".into(),
					})
				} else {
					std::future::pending().await
				}
			})
		}

		fn complete<'life0, 'async_trait>(
			&'life0 mut self,
		) -> UploadFuture<'async_trait, object_store::PutResult>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			Box::pin(async { Ok(put_result()) })
		}

		fn abort<'life0, 'async_trait>(&'life0 mut self) -> UploadFuture<'async_trait, ()>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			if self.in_flight.load(Ordering::SeqCst) > 0 {
				self.raced.fetch_add(1, Ordering::SeqCst);
			}
			Box::pin(async { Ok(()) })
		}
	}

	/// A part still being sent when the upload is aborted can land after the
	/// abort and be left behind, so the parts in flight are stopped first.
	#[tokio::test]
	async fn the_parts_in_flight_are_stopped_before_the_upload_is_aborted() {
		let started = Arc::new(AtomicUsize::new(0));
		let raced = Arc::new(AtomicUsize::new(0));
		let upload = Racing {
			parts: Arc::new(AtomicUsize::new(0)),
			started: Arc::clone(&started),
			in_flight: Arc::new(AtomicUsize::new(0)),
			raced: Arc::clone(&raced),
		};
		let mut guard = MultipartGuard::new(Box::new(upload), 4);
		guard.push(Bytes::from_static(b"1234")).await.expect("no part has been sent yet");
		guard.push(Bytes::from_static(b"1234")).await.expect("there is room for a second part");
		assert!(guard.finish().await.is_err());
		assert_eq!(started.load(Ordering::SeqCst), 2, "both parts must have been sent");
		assert_eq!(raced.load(Ordering::SeqCst), 0, "the abort found a part still in flight");
	}

	#[test]
	fn s3_query_parameter_credentials() {
		let p =
			s3("s3://s3.example.com/my-bucket?access_key=AKIA&secret_key=SECRET&region=eu-west-1")
				.unwrap();
		assert_eq!(p.access_key.as_deref(), Some("AKIA"));
		assert_eq!(p.secret_key.as_deref(), Some("SECRET"));
		assert_eq!(p.endpoint.as_deref(), Some("https://s3.example.com"));
	}

	/// Userinfo is percent-encoded in a URL, and the credentials are what it
	/// spells: a `/` or `@` in a secret reaches the client as itself, and a `+`
	/// stays a plus.
	#[test]
	fn s3_userinfo_credentials_are_decoded() {
		let p =
			s3("s3+http://AKIA%2FID:sec%2Fret%40x%2Bplus+lit@minio.local:9000/my-bucket").unwrap();
		assert_eq!(p.access_key.as_deref(), Some("AKIA/ID"));
		assert_eq!(p.secret_key.as_deref(), Some("sec/ret@x+plus+lit"));
		assert_eq!(p.endpoint.as_deref(), Some("http://minio.local:9000"));
	}

	/// One half of a credential pair is refused rather than dropped, whichever way
	/// it is written.
	#[test]
	fn s3_half_a_credential_pair_is_refused() {
		for url in [
			"s3+http://AKIAEXAMPLE@minio.local:9000/bucket",
			"s3:/bucket?access_key=AKIAEXAMPLE",
			"s3:/bucket?secret_key=SECRET",
			"s3://:secret@minio.local:9000/bucket",
		] {
			let err = s3(url).unwrap_err();
			assert!(matches!(err, Error::InvalidBucketUrl(_)), "{url}: {err}");
		}
	}

	#[test]
	fn s3_missing_bucket_is_error() {
		let err = s3("s3://key:secret@s3.example.com/").unwrap_err();
		assert!(matches!(err, Error::InvalidBucketUrl(_)), "unexpected error: {err}");
	}

	// ---- GCS ----

	#[test]
	fn gcs_bucket_is_host_with_service_account() {
		let p = gcs("gs://my-bucket?prefix=/data&service_account=/keys/sa.json").unwrap();
		assert_eq!(p.bucket, "my-bucket");
		assert_eq!(p.prefix.as_deref(), Some("/data"));
		assert_eq!(p.service_account_path.as_deref(), Some("/keys/sa.json"));
		assert_eq!(p.service_account_key, None);
		assert_eq!(p.anonymous, None);
	}

	#[test]
	fn gcs_scheme_alias_and_anonymous() {
		let p = gcs("gcs://my-bucket?anonymous").unwrap();
		assert_eq!(p.bucket, "my-bucket");
		assert_eq!(p.anonymous, Some(true));
	}

	#[test]
	fn gcs_missing_bucket_is_error() {
		let err = gcs("gs:///").unwrap_err();
		assert!(matches!(err, Error::InvalidBucketUrl(_)), "unexpected error: {err}");
	}

	// ---- Azure ----

	#[test]
	fn azure_account_host_and_container_path() {
		let p = azure("az://myaccount/mycontainer?access_key=KEY&prefix=/p").unwrap();
		assert_eq!(p.account, "myaccount");
		assert_eq!(p.container, "mycontainer");
		assert_eq!(p.access_key.as_deref(), Some("KEY"));
		assert_eq!(p.prefix.as_deref(), Some("/p"));
		assert_eq!(p.use_emulator, None);
	}

	#[test]
	fn azure_scheme_alias_and_emulator() {
		let p = azure("azure://devstoreaccount1/cont?use_emulator=true").unwrap();
		assert_eq!(p.account, "devstoreaccount1");
		assert_eq!(p.container, "cont");
		assert_eq!(p.use_emulator, Some(true));
	}

	#[test]
	fn azure_missing_container_is_error() {
		let err = azure("az://onlyaccount").unwrap_err();
		assert!(matches!(err, Error::InvalidBucketUrl(_)), "unexpected error: {err}");
	}
}
