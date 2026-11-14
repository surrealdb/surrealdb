//! A bucket backend URL, taken apart the way the backends take it apart.
//!
//! The backends read a `BACKEND` URL with [`Url::parse`]. Code that shows or
//! redacts such a URL reads it through [`BackendUrl`], so it cannot disagree with
//! a backend about where the authority ends, which part is the userinfo, or what
//! the query holds.

use url::Url;

/// The parts of a backend URL, as the backends' URL parser holds them.
///
/// Each part is as the parser keeps it: as written, except that what a URL
/// cannot carry literally is percent-encoded and the tabs and line breaks the
/// parser drops are gone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackendUrl {
	/// The scheme, lowercased.
	pub scheme: String,
	/// The host, with the brackets of an IPv6 address, when the URL has an
	/// authority: empty for an authority with no host, as in `file:///path`.
	/// `None` when the URL has no authority, as in `s3:/bucket`.
	pub host: Option<String>,
	/// The port, when the authority names one.
	pub port: Option<u16>,
	/// The user name of the userinfo, empty when there is none.
	pub username: String,
	/// The password of the userinfo, when there is one.
	pub password: Option<String>,
	/// The path, starting with `/` unless it is empty.
	pub path: String,
	/// The query, without its `?`.
	pub query: Option<String>,
	/// The fragment, without its `#`.
	pub fragment: Option<String>,
}

impl BackendUrl {
	/// Takes `url` apart, or yields `None` when the backends' parser refuses it,
	/// or when it has neither an authority nor a path that starts with `/`: such
	/// a URL (`s3:bucket`) names no place a backend reads.
	pub fn parse(url: &str) -> Option<Self> {
		let parsed = Url::parse(url).ok()?;
		let has_authority = parsed.has_authority();
		if !has_authority && !parsed.path().starts_with('/') {
			return None;
		}
		Some(Self {
			scheme: parsed.scheme().to_owned(),
			host: has_authority.then(|| parsed.host_str().unwrap_or_default().to_owned()),
			port: parsed.port(),
			username: parsed.username().to_owned(),
			password: parsed.password().map(str::to_owned),
			path: parsed.path().to_owned(),
			query: parsed.query().map(str::to_owned),
			fragment: parsed.fragment().map(str::to_owned),
		})
	}

	/// Whether the authority carries a userinfo: a user name, a password, or both.
	pub fn has_userinfo(&self) -> bool {
		!self.username.is_empty() || self.password.is_some()
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn the_authority_ends_at_the_first_slash() {
		// An `@` in the path is the path's, so the userinfo is only what precedes the
		// last `@` of the authority
		let url = BackendUrl::parse(
			"s3://AKIAEXAMPLE:SuperSecret@minio.internal:9000/exports/team@org?region=eu#frag",
		)
		.unwrap();
		assert_eq!(url.scheme, "s3");
		assert_eq!(url.username, "AKIAEXAMPLE");
		assert_eq!(url.password.as_deref(), Some("SuperSecret"));
		assert_eq!(url.host.as_deref(), Some("minio.internal"));
		assert_eq!(url.port, Some(9000));
		assert_eq!(url.path, "/exports/team@org");
		assert_eq!(url.query.as_deref(), Some("region=eu"));
		assert_eq!(url.fragment.as_deref(), Some("frag"));
		assert!(url.has_userinfo());

		let url = BackendUrl::parse("file:///var/exports/team@org").unwrap();
		assert_eq!(url.host.as_deref(), Some(""));
		assert_eq!(url.path, "/var/exports/team@org");
		assert!(!url.has_userinfo());
	}

	#[test]
	fn a_url_with_no_authority_names_a_place_only_by_an_absolute_path() {
		let url = BackendUrl::parse("s3:/bucket?region=eu").unwrap();
		assert_eq!(url.host, None);
		assert_eq!(url.path, "/bucket");
		assert_eq!(BackendUrl::parse("s3:AKIA:secret@host/bucket"), None);
	}

	#[test]
	fn what_the_parser_refuses_is_not_taken_apart() {
		for url in [
			"memory",
			"not a url",
			// A port that is not a number: a password with a `/`, or a query in a password
			"s3://AKIAEXAMPLE:wJalr/XUtn@host/bucket",
			"s3://AKIAEXAMPLE:pa?ss@host/bucket",
			"s3://access:secret:9000/bucket",
			"s3://[AKIA:secret]/bucket",
			"s3://access-secret|more/bucket",
		] {
			assert_eq!(BackendUrl::parse(url), None, "{url}");
		}
	}
}
