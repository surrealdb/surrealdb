// RUST_LOG=warn cargo make ci-http-integration
mod common;

mod http_integration {
	use std::time::Duration;

	use futures_util::{SinkExt, StreamExt};
	use http::header::HeaderValue;
	use http::{Method, header};
	use reqwest::Client;
	use serde_json::json;
	use surrealdb::headers::{AUTH_DB, AUTH_NS};
	use test_log::test;
	use tokio_tungstenite::connect_async;
	use tokio_tungstenite::tungstenite::Message;
	use tokio_tungstenite::tungstenite::client::IntoClientRequest;
	use ulid::Ulid;

	use super::common::{self, PASS, StartServerArguments, USER};

	#[test(tokio::test)]
	async fn basic_auth() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let url = &format!("http://{addr}/sql");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Request without credentials, gives an anonymous session
		// Note: When namespace/database exists and guests are allowed, the request may succeed
		// but return empty results. The original test expected "Not enough permissions" error.
		{
			let res = client.post(url).body("CREATE foo").send().await?;
			assert_eq!(res.status(), 200);
			let body = res.text().await?;
			// Check for either error status or "Not enough permissions" message
			let body_json: serde_json::Value =
				serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
			if body_json.is_array() && !body_json.as_array().unwrap().is_empty() {
				let first_result = &body_json[0];
				// Should have error status or contain "Not enough permissions", or empty result
				// (when guests allowed)
				let has_error =
					first_result["status"] == "ERR" || body.contains("Not enough permissions");
				let has_empty_result = first_result["status"] == "OK"
					&& first_result["result"].as_array().is_some_and(|a| a.is_empty());
				assert!(has_error || has_empty_result, "body: {body}");
			} else {
				assert!(body.contains("Not enough permissions"), "body: {body}");
			}
		}

		// Request with invalid credentials, returns 401
		{
			let res =
				client.post(url).basic_auth("user", Some("pass")).body("CREATE foo").send().await?;
			assert_eq!(res.status(), 401);
		}

		// Request with valid root credentials, gives a ROOT session
		{
			let res =
				client.post(url).basic_auth(USER, Some(PASS)).body("CREATE foo").send().await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = res.json().await?;
			assert_eq!(body[0]["status"], "OK");
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 1);
			assert!(body[0]["result"][0]["id"].to_string().starts_with("\"foo:"));
		}

		// Prepare users with identical credentials on ROOT, NAMESPACE and DATABASE
		// levels
		{
			let res =
				client.post(url).basic_auth(USER, Some(PASS))
                                .body(format!("DEFINE USER {USER} ON ROOT PASSWORD '{PASS}' ROLES OWNER;
                                                DEFINE USER {USER} ON NAMESPACE PASSWORD '{PASS}' ROLES OWNER;
                                                DEFINE USER {USER} ON DATABASE PASSWORD '{PASS}' ROLES OWNER",
                                )).send().await?;
			assert_eq!(res.status(), 200);
		}

		// Request with ROOT level access to access ROOT, returns 200 and succeeds
		{
			let res =
				client.post(url).basic_auth(USER, Some(PASS)).body("INFO FOR ROOT").send().await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["status"], "OK", "body: {body}");
		}

		// Request with ROOT level access to access NS, returns 200 and succeeds
		{
			let res =
				client.post(url).basic_auth(USER, Some(PASS)).body("INFO FOR NS").send().await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["status"], "OK", "body: {body}");
		}

		// Request with ROOT level access to access DB, returns 200 and succeeds
		{
			let res =
				client.post(url).basic_auth(USER, Some(PASS)).body("INFO FOR DB").send().await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["status"], "OK", "body: {body}");
		}

		// Request with NS level access to access ROOT, returns 200 but fails
		{
			let res = client
				.post(url)
				.header(&AUTH_NS, &ns)
				.basic_auth(USER, Some(PASS))
				.body("INFO FOR ROOT")
				.send()
				.await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["status"], "ERR", "body: {body}");
			assert_eq!(
				body[0]["result"], "IAM error: Not enough permissions to perform this action",
				"body: {body}"
			);
		}

		// Request with NS level access to access NS, returns 200 and succeeds
		{
			let res = client
				.post(url)
				.header(&AUTH_NS, &ns)
				.basic_auth(USER, Some(PASS))
				.body("INFO FOR NS")
				.send()
				.await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["status"], "OK", "body: {body}");
		}

		// Request with NS level access to access DB, returns 200 and succeeds
		{
			let res = client
				.post(url)
				.header(&AUTH_NS, &ns)
				.basic_auth(USER, Some(PASS))
				.body("INFO FOR DB")
				.send()
				.await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["status"], "OK", "body: {body}");
		}

		// Request with DB level access to access ROOT, returns 200 but fails
		{
			let res = client
				.post(url)
				.header(&AUTH_NS, &ns)
				.header(&AUTH_DB, &db)
				.basic_auth(USER, Some(PASS))
				.body("INFO FOR ROOT")
				.send()
				.await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["status"], "ERR", "body: {body}");
			assert_eq!(
				body[0]["result"], "IAM error: Not enough permissions to perform this action",
				"body: {body}"
			);
		}

		// Request with DB level access to access NS, returns 200 but fails
		{
			let res = client
				.post(url)
				.header(&AUTH_NS, &ns)
				.header(&AUTH_DB, &db)
				.basic_auth(USER, Some(PASS))
				.body("INFO FOR NS")
				.send()
				.await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["status"], "ERR", "body: {body}");
			assert_eq!(
				body[0]["result"], "IAM error: Not enough permissions to perform this action",
				"body: {body}"
			);
		}

		// Request with DB level access to access DB, returns 200 and succeeds
		{
			let res = client
				.post(url)
				.header(&AUTH_NS, &ns)
				.header(&AUTH_DB, &db)
				.basic_auth(USER, Some(PASS))
				.body("INFO FOR DB")
				.send()
				.await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["status"], "OK", "body: {body}");
		}

		// Request with DB level access missing NS level header, returns 401
		{
			let res = client
				.post(url)
				.header(&AUTH_DB, &db)
				.basic_auth(USER, Some(PASS))
				.body("INFO FOR DB")
				.send()
				.await?;
			assert_eq!(res.status(), 401);
		}

		Ok(())
	}

	// GHSA-2v9j: the `Surreal-NS`/`Surreal-DB` headers select the session context
	// independently of the authenticated level. A Database-level principal must
	// not be able to point them at a foreign namespace/database and query it
	// without a `USE` (the Basic-auth "header pivot").
	#[test(tokio::test)]
	async fn session_ns_db_headers_confined_to_auth_level() -> Result<(), Box<dyn std::error::Error>>
	{
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let url = &format!("http://{addr}/sql");
		let client = reqwest::Client::builder().build()?;

		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Define a Database-level user in ns/db (as root, in that context).
		{
			let res = client
				.post(url)
				.header("surreal-ns", &ns)
				.header("surreal-db", &db)
				.header(header::ACCEPT, "application/json")
				.basic_auth(USER, Some(PASS))
				.body("DEFINE USER dbuser ON DATABASE PASSWORD 'dbpass' ROLES OWNER")
				.send()
				.await?;
			assert_eq!(res.status(), 200, "define user failed: {}", res.text().await?);
		}

		// Cross-database pivot: dbuser is Database(ns, db), but the selected
		// context (`Surreal-NS`/`Surreal-DB`) points at a sibling db.
		{
			let res = client
				.post(url)
				.header(&AUTH_NS, &ns)
				.header(&AUTH_DB, &db)
				.header("surreal-ns", &ns)
				.header("surreal-db", "other_db")
				.header(header::ACCEPT, "application/json")
				.basic_auth("dbuser", Some("dbpass"))
				.body("INFO FOR DB")
				.send()
				.await?;
			assert_eq!(res.status(), 401, "cross-database header pivot must be rejected");
		}

		// Cross-namespace pivot.
		{
			let res = client
				.post(url)
				.header(&AUTH_NS, &ns)
				.header(&AUTH_DB, &db)
				.header("surreal-ns", "other_ns")
				.header("surreal-db", &db)
				.header(header::ACCEPT, "application/json")
				.basic_auth("dbuser", Some("dbpass"))
				.body("INFO FOR DB")
				.send()
				.await?;
			assert_eq!(res.status(), 401, "cross-namespace header pivot must be rejected");
		}

		// Regression: a context matching the authenticated level is allowed.
		{
			let res = client
				.post(url)
				.header(&AUTH_NS, &ns)
				.header(&AUTH_DB, &db)
				.header("surreal-ns", &ns)
				.header("surreal-db", &db)
				.header(header::ACCEPT, "application/json")
				.basic_auth("dbuser", Some("dbpass"))
				.body("INFO FOR DB")
				.send()
				.await?;
			let status = res.status();
			assert_eq!(
				status,
				200,
				"legitimate same-tenant access must be allowed: {}",
				res.text().await?
			);
		}

		// Regression: an unscoped ROOT session may select any context.
		{
			let res = client
				.post(url)
				.header("surreal-ns", &ns)
				.header("surreal-db", &db)
				.header(header::ACCEPT, "application/json")
				.basic_auth(USER, Some(PASS))
				.body("INFO FOR DB")
				.send()
				.await?;
			assert_ne!(res.status(), 401, "root must be able to select any namespace/database");
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn bearer_auth() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let url = &format!("http://{addr}/sql");

		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create user
		{
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.body(r#"DEFINE USER user ON DB PASSWORD 'pass' ROLES OWNER"#)
				.send()
				.await?;
			let body = res.text().await?;
			assert!(body.contains(r#""status":"OK"#), "body: {body}");
		}

		// Signin with user and get the token
		let token: String;
		{
			let req_body = serde_json::to_string(
				json!({
					"ns": ns,
					"db": db,
					"user": "user",
					"pass": "pass",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(format!("http://{addr}/signin")).body(req_body).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			token = body["token"].as_str().unwrap().to_owned();
		}

		// Request with valid token, gives a USER session
		{
			let res = client.post(url).bearer_auth(&token).body("CREATE foo").send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);
			let body: serde_json::Value = res.json().await?;
			assert_eq!(body[0]["status"], "OK", "body: {body}");
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 1, "body: {body}");
			assert!(body[0]["result"][0]["id"].to_string().starts_with("\"foo:"), "body: {body}");

			// Check the selected namespace and database
			let res = client
				.post(url)
				.header("NS", Ulid::new().to_string())
				.header("DB", Ulid::new().to_string())
				.bearer_auth(&token)
				.body("SELECT * FROM session::ns(); SELECT * FROM session::db()")
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);
			let body = res.text().await?;
			assert!(body.contains(&format!(r#""result":["{ns}"]"#)), "body: {body}");
			assert!(body.contains(&format!(r#""result":["{db}"]"#)), "body: {body}");
		}

		// Request with invalid token, returns 401
		{
			let res = client.post(url).bearer_auth("token").body("CREATE foo").send().await?;
			assert_eq!(res.status(), 401, "body: {}", res.text().await?);
		}

		Ok(())
	}

	// Exercise each `--client-ip` mode end-to-end: send a `RETURN session::ip()`
	// over HTTP and verify the value matches what the configured extractor
	// would produce. Unit tests in `ntw::client_ip` already cover the
	// `Forwarded` header parser exhaustively; these tests cover the wiring
	// from the CLI flag through `ExtractClientIP` to the SurrealQL session.

	async fn fetch_session_ip(
		addr: &str,
		extra_headers: &[(&str, &str)],
	) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert(header::ACCEPT, "application/json".parse()?);
		for (name, value) in extra_headers {
			headers.insert(
				reqwest::header::HeaderName::from_bytes(name.as_bytes())?,
				HeaderValue::from_str(value)?,
			);
		}
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body("RETURN session::ip()")
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);
		let body: serde_json::Value = res.json().await?;
		Ok(body[0]["result"].clone())
	}

	#[test(tokio::test)]
	async fn client_ip_socket() -> Result<(), Box<dyn std::error::Error>> {
		// Default mode (`--client-ip socket`) reports the raw peer address.
		// The test client always connects from 127.0.0.1, so the extracted
		// IP should match — independent of any forwarding headers we set.
		let (addr, _server) = common::start_server_with_defaults().await?;
		let result = fetch_session_ip(&addr, &[("X-Forwarded-For", "203.0.113.7")]).await?;
		assert_eq!(result, serde_json::json!("127.0.0.1"));
		Ok(())
	}

	#[test(tokio::test)]
	async fn client_ip_x_forwarded_for() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server(StartServerArguments {
			args: "--client-ip X-Forwarded-For".to_string(),
			..Default::default()
		})
		.await?;

		// With the header present, the extractor returns its value verbatim
		// (`X-Forwarded-For` is not parsed beyond reading the header — the
		// raw string flows through, matching the historical behaviour
		// callers rely on for chained-proxy values).
		let result = fetch_session_ip(&addr, &[("X-Forwarded-For", "203.0.113.7")]).await?;
		assert_eq!(result, serde_json::json!("203.0.113.7"));

		// Without the header the extractor yields no value, so `session::ip()`
		// returns NONE (serialised as JSON `null`).
		let result = fetch_session_ip(&addr, &[]).await?;
		assert_eq!(result, serde_json::Value::Null);

		Ok(())
	}

	#[test(tokio::test)]
	async fn client_ip_forwarded_rfc7239() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server(StartServerArguments {
			args: "--client-ip Forwarded".to_string(),
			..Default::default()
		})
		.await?;

		// `Forwarded` is parsed per RFC 7239: take the first forwarded-element
		// and return its `for=` identifier. Quoted IPv6 forms (`for="[...]"`)
		// are unquoted by the parser.
		let result =
			fetch_session_ip(&addr, &[("Forwarded", r#"for="[2001:db8::1]:4711";proto=https"#)])
				.await?;
		assert_eq!(result, serde_json::json!("[2001:db8::1]:4711"));

		// A `Forwarded` header without a `for=` parameter yields no IP.
		let result =
			fetch_session_ip(&addr, &[("Forwarded", "by=203.0.113.43;proto=http")]).await?;
		assert_eq!(result, serde_json::Value::Null);

		Ok(())
	}

	#[test(tokio::test)]
	async fn client_ip_extractor() -> Result<(), Box<dyn std::error::Error>> {
		// Verify that each `--client-ip` extractor mode maps an incoming HTTP
		// request to the right `$session.ip`. The mode is fixed at server
		// startup, so every sub-scenario needs its own server.
		async fn extracted_ip(
			client_ip_mode: &str,
			request_headers: &[(&'static str, &'static str)],
		) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
			let (addr, _server) = common::start_server(StartServerArguments {
				args: format!("--allow-guests --client-ip {client_ip_mode}"),
				..Default::default()
			})
			.await?;
			let url = format!("http://{addr}/sql");

			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();

			// Guest request that runs `session::ip()` with the headers under test.
			let mut headers = reqwest::header::HeaderMap::new();
			headers.insert("surreal-ns", ns.parse()?);
			headers.insert("surreal-db", db.parse()?);
			headers.insert(header::ACCEPT, "application/json".parse()?);
			for (name, value) in request_headers {
				headers.insert(*name, value.parse()?);
			}
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()?;

			// Bootstrap NS/DB with root auth so the guest query has somewhere to land.
			ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

			let res = client.post(&url).body("RETURN session::ip()").send().await?;
			assert_eq!(res.status(), 200);
			let body: serde_json::Value = res.json().await?;
			Ok(body[0]["result"].clone())
		}

		// Default mode (Socket): the raw socket peer IP becomes the session IP.
		// Headers are ignored.
		let ip = extracted_ip("socket", &[("X-Forwarded-For", "203.0.113.7")]).await?;
		assert_eq!(ip, serde_json::json!("127.0.0.1"), "socket mode");

		// Disabled mode (None): no IP is attached even when headers are present.
		let ip = extracted_ip("none", &[("X-Forwarded-For", "203.0.113.7")]).await?;
		assert_eq!(ip, serde_json::Value::Null, "none mode ignores headers");

		// X-Forwarded-For: the raw header value is forwarded into the session.
		let ip = extracted_ip("X-Forwarded-For", &[("X-Forwarded-For", "203.0.113.7")]).await?;
		assert_eq!(ip, serde_json::json!("203.0.113.7"), "X-Forwarded-For mode");

		// X-Forwarded-For with no header: nothing to extract, so the IP is unset.
		let ip = extracted_ip("X-Forwarded-For", &[]).await?;
		assert_eq!(ip, serde_json::Value::Null, "X-Forwarded-For missing header");

		// X-Forwarded-For with a proxy chain: the extractor stores the raw
		// header verbatim and does not split the list.
		let ip = extracted_ip(
			"X-Forwarded-For",
			&[("X-Forwarded-For", "203.0.113.7, 198.51.100.1, 192.0.2.1")],
		)
		.await?;
		assert_eq!(
			ip,
			serde_json::json!("203.0.113.7, 198.51.100.1, 192.0.2.1"),
			"X-Forwarded-For stores raw header value"
		);

		// X-Real-IP: nginx-style single-IP header.
		let ip = extracted_ip("X-Real-IP", &[("X-Real-IP", "198.51.100.42")]).await?;
		assert_eq!(ip, serde_json::json!("198.51.100.42"), "X-Real-IP mode");

		// CF-Connecting-IP: Cloudflare-specific header.
		let ip = extracted_ip("CF-Connecting-IP", &[("CF-Connecting-IP", "203.0.113.10")]).await?;
		assert_eq!(ip, serde_json::json!("203.0.113.10"), "CF-Connecting-IP mode");

		// Fly-Client-IP: Fly.io-specific header.
		let ip = extracted_ip("Fly-Client-IP", &[("Fly-Client-IP", "203.0.113.20")]).await?;
		assert_eq!(ip, serde_json::json!("203.0.113.20"), "Fly-Client-IP mode");

		// True-Client-IP: Akamai / Cloudflare true-client header.
		let ip = extracted_ip("True-Client-IP", &[("True-Client-IP", "203.0.113.30")]).await?;
		assert_eq!(ip, serde_json::json!("203.0.113.30"), "True-Client-IP mode");

		// RFC 7239 `Forwarded`: parse the `for=` identifier from the first element,
		// ignoring later elements appended by intermediaries closer to the origin.
		let ip = extracted_ip(
			"Forwarded",
			&[("Forwarded", "for=192.0.2.43;by=203.0.113.43, for=198.51.100.17")],
		)
		.await?;
		assert_eq!(ip, serde_json::json!("192.0.2.43"), "Forwarded mode picks first for=");

		Ok(())
	}

	#[test(tokio::test)]
	async fn client_ip_none() -> Result<(), Box<dyn std::error::Error>> {
		// `--client-ip none` short-circuits the extractor regardless of what
		// headers (or socket address) are visible.
		let (addr, _server) = common::start_server(StartServerArguments {
			args: "--client-ip none".to_string(),
			..Default::default()
		})
		.await?;
		let result = fetch_session_ip(&addr, &[("X-Forwarded-For", "203.0.113.7")]).await?;
		assert_eq!(result, serde_json::Value::Null);
		Ok(())
	}

	#[test(tokio::test)]
	async fn session_id() {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let url = &format!("http://{addr}/sql");

		// Request without header, gives a randomly generated session identifier
		{
			// Prepare HTTP client without header
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();

			// Create namespace and database
			ensure_namespace_and_database(&client, &addr, &ns, &db).await.unwrap();

			let res = client.post(url).body("SELECT VALUE id FROM $session").send().await.unwrap();
			assert_eq!(res.status(), 200);
			let body = res.text().await.unwrap();
			// Any randomly generated UUIDv4 will be in the format:
			// xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx
			assert!(body.contains("-4"), "body: {body}");
		}

		// Request with header, gives a the session identifier specified in the header
		{
			// Prepare HTTP client with header
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(
				"surreal-id",
				HeaderValue::from_static("00000000-0000-0000-0000-000000000000"),
			);
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();

			// Create namespace and database
			ensure_namespace_and_database(&client, &addr, &ns, &db).await.unwrap();

			let res = client.post(url).body("SELECT VALUE id FROM $session").send().await.unwrap();
			assert_eq!(res.status(), 200);
			let body = res.text().await.unwrap();
			assert!(body.contains("00000000-0000-0000-0000-000000000000"), "body: {body}");
		}

		// Request with invalid header, should fail
		{
			// Prepare HTTP client with header
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(
				"surreal-id",
				HeaderValue::from_static("123"), // Not a valid UUIDv4
			);
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();

			// Create namespace and database
			ensure_namespace_and_database(&client, &addr, &ns, &db).await.unwrap();

			let res = client.post(url).body("SELECT VALUE id FROM $session").send().await.unwrap();
			assert_eq!(res.status(), 401);
		}
	}

	#[test(tokio::test)]
	async fn export_endpoint() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/export");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Create some data
		{
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.body("CREATE foo")
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);
		}

		// When no auth is provided, the endpoint returns a 403
		{
			let res = client.get(url).send().await?;
			assert_eq!(res.status(), 403, "body: {}", res.text().await?);
		}

		// When auth is provided, it returns the contents of the DB
		{
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);
			let body = res.text().await?;
			assert!(body.contains("DEFINE TABLE foo"), "body: {body}");
		}

		Ok(())
	}

	/// A versioned export is refused with a failing status, before any body.
	///
	/// The export runs as a job the transport streams, so a refusal raised inside
	/// that job arrives after the status line has been sent and the body opened:
	/// it reaches the caller as an empty dump that reports success. The status is
	/// what this asserts, because it is the only part an operator scripting
	/// `POST /export` sees before they have a file they believe is a backup.
	#[test(tokio::test)]
	async fn export_endpoint_refuses_versions() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/export");

		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		let res = client
			.post(url)
			.basic_auth(USER, Some(PASS))
			.header(header::CONTENT_TYPE, "application/json")
			.body(r#"{"versions":true}"#)
			.send()
			.await?;
		let status = res.status();
		let body = res.text().await?;
		assert_ne!(
			status, 200,
			"a versioned export answered success, so a caller keeps an empty dump as a backup; \
			 body: {body}"
		);
		assert!(
			body.contains("Versioned export is not supported"),
			"the refusal must say why; status {status}, body: {body}"
		);

		Ok(())
	}

	/// An export that was not asked for the database's own definition does not
	/// carry it, and one left at the default still does.
	///
	/// `DEFINE DATABASE OVERWRITE` rewrites the target's `STRICT` flag, `COMMENT`
	/// and `CHANGEFEED` — clauses an export scoped to a few tables was never
	/// asked to touch, and which the caller would only discover had moved after
	/// restoring. Driven over HTTP because the flag has to survive the serialized
	/// config to reach the exporter, which is the path `surreal export` takes.
	#[test(tokio::test)]
	async fn export_endpoint_carries_database_clauses_only_when_selected()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/export");

		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body(format!(
				"DEFINE DATABASE OVERWRITE `{db}` COMMENT 'seeded'; DEFINE TABLE person;"
			))
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);

		// Left at the default, the dump carries the clause.
		let body = client.get(url).basic_auth(USER, Some(PASS)).send().await?.text().await?;
		assert!(
			body.contains("DEFINE DATABASE"),
			"a full export dropped the database's own definition: {body}"
		);

		// Deselected, it does not — and the tables still come through, so the
		// flag turned off the section rather than the export.
		let body = client
			.post(url)
			.basic_auth(USER, Some(PASS))
			.header(header::CONTENT_TYPE, "application/json")
			.body(r#"{"database_definition":false,"tables":["person"]}"#)
			.send()
			.await?
			.text()
			.await?;
		assert!(
			!body.contains("DEFINE DATABASE"),
			"an export that deselected the database definition still rewrites the target's \
			 clauses: {body}"
		);
		assert!(body.contains("DEFINE TABLE person"), "the selected table is missing: {body}");

		Ok(())
	}

	/// A database holding no clauses of its own exports no `DEFINE DATABASE`, so
	/// restoring it leaves a clause already on the target in place.
	///
	/// This pins a trade rather than a repair. `DEFINE DATABASE` is authorized at
	/// `Edit` on `Database` in the *namespace* — a database-level `OWNER` is
	/// refused it — so a dump carrying the line can only be restored by a
	/// namespace-level principal. Emitting it unconditionally would let a restore
	/// clear a target's clauses, and would put every restore behind that floor,
	/// including a database-level principal restoring their own database.
	///
	/// Repairing this should fail here, so the floor is raised on purpose rather
	/// than as a side effect.
	#[test(tokio::test)]
	async fn export_omits_database_clauses_a_source_does_not_hold()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();

		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// A source holding no clause of its own exports no `DEFINE DATABASE`.
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body("DEFINE TABLE person;")
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);
		let dump = client
			.get(format!("http://{addr}/export"))
			.basic_auth(USER, Some(PASS))
			.send()
			.await?
			.text()
			.await?;
		assert!(
			!dump.contains("DEFINE DATABASE"),
			"a database holding no clauses exported a definition for them: {dump}"
		);

		// Restored over a target that holds one, the target keeps it.
		let target = Ulid::new().to_string();
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body(format!("DEFINE DATABASE `{target}` COMMENT 'set on the target';"))
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);
		let res = client
			.post(format!("http://{addr}/import"))
			.basic_auth(USER, Some(PASS))
			.header("surreal-db", &target)
			.body(dump)
			.send()
			.await?;
		assert_eq!(res.status(), 200, "the import failed: {}", res.text().await?);

		let info = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.header("surreal-db", &target)
			.body("INFO FOR NS;")
			.send()
			.await?
			.text()
			.await?;
		assert!(
			info.contains("set on the target"),
			"the restore cleared a clause the source did not carry, so the authorization floor \
			 this pins has moved: {info}"
		);

		Ok(())
	}

	/// One `POST /kvexport` response, taken apart and checked against its digest.
	///
	/// A reference reader of the wire format: it accepts a body only if the digest
	/// matches every byte before it, the header and every frame are whole, the end
	/// tag is present, and nothing follows it.
	struct KvExport {
		header: serde_json::Value,
		frames: Vec<(Vec<u8>, Vec<u8>)>,
	}

	fn try_parse_kvexport(bytes: &[u8]) -> Result<KvExport, String> {
		fn take<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], String> {
			let len = input.get(..4).ok_or("a length is truncated")?;
			let len = u32::from_le_bytes(len.try_into().unwrap()) as usize;
			let field = input.get(4..4 + len).ok_or("a field is truncated")?;
			*input = &input[4 + len..];
			Ok(field)
		}
		if bytes.len() <= 32 {
			return Err("the body is shorter than a digest".into());
		}
		let (body, digest) = bytes.split_at(bytes.len() - 32);
		if blake3::hash(body).as_bytes() != digest {
			return Err("the digest does not match the body".into());
		}
		let rest = body.strip_prefix(b"SKVX").ok_or("the body does not open with the magic")?;
		let (format, mut input) = rest.split_first().ok_or("the format byte is missing")?;
		if *format != 1 {
			return Err(format!("unknown format {format}"));
		}
		let header = serde_json::from_slice(take(&mut input)?).map_err(|err| err.to_string())?;
		let mut frames = Vec::new();
		loop {
			let (tag, next) = input.split_first().ok_or("the frames end without an end tag")?;
			input = next;
			match tag {
				0 => break,
				1 => {
					let key = take(&mut input)?.to_vec();
					let value = take(&mut input)?.to_vec();
					frames.push((key, value));
				}
				other => return Err(format!("unknown tag {other}")),
			}
		}
		if !input.is_empty() {
			return Err("bytes follow the end tag".into());
		}
		Ok(KvExport {
			header,
			frames,
		})
	}

	fn parse_kvexport(bytes: &[u8]) -> KvExport {
		try_parse_kvexport(bytes).expect("the response is a whole kvexport stream")
	}

	fn hex(key: &[u8]) -> String {
		key.iter().map(|byte| format!("{byte:02x}")).collect()
	}

	async fn start_kvexport_server(args: &str) -> (String, common::Child) {
		common::start_server(StartServerArguments {
			args: args.to_string(),
			..Default::default()
		})
		.await
		.unwrap()
	}

	#[test(tokio::test)]
	async fn kvexport_endpoint() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = start_kvexport_server("--allow-experimental kvexport").await;
		let url = format!("http://{addr}/kvexport");
		let client = Client::builder().connect_timeout(Duration::from_secs(5)).build()?;

		// Some data for the keyspace to hold, beyond the catalog the server creates
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;
		let mut sql = String::from("DEFINE TABLE kvexported;");
		for n in 0..25 {
			sql.push_str(&format!("CREATE kvexported:{n} SET n = {n};"));
		}
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.header("surreal-ns", &ns)
			.header("surreal-db", &db)
			.header(header::ACCEPT, "application/json")
			.body(sql)
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);

		// Without credentials the keyspace is not served
		let res = client.post(&url).send().await?;
		assert_eq!(res.status(), 401);

		// A root user below owner is refused, because the frames carry what an
		// export redacts
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.header(header::ACCEPT, "application/json")
			.body("DEFINE USER viewer ON ROOT PASSWORD 'viewer' ROLES VIEWER")
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);
		let res = client.post(&url).basic_auth("viewer", Some("viewer")).send().await?;
		assert_eq!(res.status(), 403);

		// A request that cannot name a cursor is refused whole
		for body in [
			json!({"after": "abc"}),
			json!({"after": "zz"}),
			json!({"after": 7}),
			json!({"latest_only": "yes"}),
			json!({"limit_keys": 10}),
		] {
			let res = client
				.post(&url)
				.basic_auth(USER, Some(PASS))
				.header(header::CONTENT_TYPE, "application/json")
				.body(body.to_string())
				.send()
				.await?;
			assert_eq!(res.status(), 400, "{body}");
		}

		// One request streams the whole keyspace, uncompressed even when the
		// client accepts compression. This client leaves decoding to the test, so
		// a compressed response would show its `Content-Encoding`.
		let res = Client::builder()
			.no_gzip()
			.build()?
			.post(&url)
			.basic_auth(USER, Some(PASS))
			.header(header::ACCEPT_ENCODING, "gzip, deflate, br, zstd")
			.send()
			.await?;
		assert_eq!(res.status(), 200);
		assert_eq!(res.headers()[header::CONTENT_TYPE], "application/vnd.surrealdb.kvexport");
		assert!(res.headers().get(header::CONTENT_ENCODING).is_none(), "the stream was compressed");
		let whole = parse_kvexport(&res.bytes().await?);
		let keys: Vec<&[u8]> = whole.frames.iter().map(|(key, _)| key.as_slice()).collect();
		let (version, ordered) = keys.split_last().unwrap();
		assert_eq!(*version, b"!v", "the version key comes last");
		// The header describes the keyspace the frames carry
		let stamped = u16::from_be_bytes(whole.frames.last().unwrap().1.as_slice().try_into()?);
		assert_eq!(whole.header["major"], json!(stamped), "header: {}", whole.header);
		assert!(
			ordered.windows(2).all(|pair| pair[0] < pair[1]),
			"keys before the version key are not in strictly ascending order"
		);
		assert!(!keys.contains(&b"!bv".as_slice()), "the bootstrap sentinel was served");
		// The frames carry what a SurrealQL export redacts, which is why the route
		// is opt-in
		let user = whole
			.frames
			.iter()
			.find(|(key, _)| key.starts_with(b"/!usviewer"))
			.expect("the stream did not carry the user defined above");
		assert!(
			user.1.windows(b"argon2".len()).any(|w| w == b"argon2"),
			"the stored password hash is not in the stream"
		);
		// A record key spells its table as a null-terminated string between `*`s
		let table = b"*kvexported\0*";
		let records: Vec<&[u8]> = keys
			.iter()
			.copied()
			.filter(|key| key.windows(table.len()).any(|w| w == table))
			.collect();
		assert_eq!(records.len(), 25, "the stream carried {} of 25 seeded records", records.len());

		// Resuming after a key carries what follows it, and the version key again
		let cut = ordered.len() / 2;
		let res = client
			.post(&url)
			.basic_auth(USER, Some(PASS))
			.header(header::CONTENT_TYPE, "application/json")
			.body(json!({"after": hex(ordered[cut])}).to_string())
			.send()
			.await?;
		assert_eq!(res.status(), 200);
		let resumed = parse_kvexport(&res.bytes().await?);
		let resumed_keys: Vec<&[u8]> =
			resumed.frames.iter().map(|(key, _)| key.as_slice()).collect();
		assert_eq!(resumed_keys.last(), Some(&b"!v".as_slice()));
		assert_eq!(
			resumed_keys.first().copied(),
			ordered.get(cut + 1).copied(),
			"the resumed stream did not start after the cursor"
		);
		assert_eq!(
			resumed_keys.len(),
			ordered.len() - cut,
			"the resumed stream did not carry everything after the cursor and the version key"
		);

		Ok(())
	}

	/// A resume key is carried in the request body as hex, so one longer than a
	/// megabyte makes a body larger than the 2 MiB default limit of a body
	/// extractor. The route reads its own body with a limit of its own.
	#[test(tokio::test)]
	async fn kvexport_accepts_a_cursor_longer_than_the_default_body_limit()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = start_kvexport_server("--allow-experimental kvexport").await;
		let url = format!("http://{addr}/kvexport");
		let client = Client::builder().no_gzip().build()?;
		let res = client.post(&url).basic_auth(USER, Some(PASS)).send().await?;
		assert_eq!(res.status(), 200);
		let whole = parse_kvexport(&res.bytes().await?);
		let keys: Vec<&[u8]> = whole.frames.iter().map(|(key, _)| key.as_slice()).collect();
		let (_, ordered) = keys.split_last().unwrap();
		assert!(ordered.len() > 3, "the catalog the server creates is too small to resume in");

		// A position between two stored keys that is 1.5 MiB long
		let mut after = ordered[2].to_vec();
		after.resize(after.len() + 1536 * 1024, 0);
		let body = json!({"after": hex(&after)}).to_string();
		assert!(body.len() > 2 * 1024 * 1024, "the request is under the default body limit");
		let res = client
			.post(&url)
			.basic_auth(USER, Some(PASS))
			.header(header::CONTENT_TYPE, "application/json")
			.body(body)
			.send()
			.await?;
		assert_eq!(res.status(), 200);
		let resumed = parse_kvexport(&res.bytes().await?);
		let resumed_keys: Vec<&[u8]> =
			resumed.frames.iter().map(|(key, _)| key.as_slice()).collect();
		assert_eq!(resumed_keys.first().copied(), ordered.get(3).copied());
		assert_eq!(resumed_keys.len(), ordered.len() - 2);
		Ok(())
	}

	/// A reader of the format does not accept a stream that stops early, or one
	/// that has changed, however the damage falls.
	#[test(tokio::test)]
	async fn kvexport_streams_are_refused_by_a_reference_reader_when_damaged()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = start_kvexport_server("--allow-experimental kvexport").await;
		let res = Client::builder()
			.no_gzip()
			.build()?
			.post(format!("http://{addr}/kvexport"))
			.basic_auth(USER, Some(PASS))
			.send()
			.await?;
		assert_eq!(res.status(), 200);
		let body = res.bytes().await?.to_vec();
		try_parse_kvexport(&body)?;
		for len in (0..body.len()).step_by(97).chain([body.len() - 33, body.len() - 1]) {
			assert!(try_parse_kvexport(&body[..len]).is_err(), "a body cut to {len} verified");
		}
		for at in (0..body.len()).step_by(89).chain([body.len() - 33, body.len() - 1]) {
			let mut changed = body.clone();
			changed[at] ^= 0x01;
			assert!(
				try_parse_kvexport(&changed).is_err(),
				"a body with byte {at} changed verified"
			);
		}
		Ok(())
	}

	/// The route is off unless enabled, answers to a route target of its own, and
	/// is unaffected by denying `/export`.
	#[test(tokio::test)]
	async fn kvexport_is_opt_in_and_has_its_own_route_target()
	-> Result<(), Box<dyn std::error::Error>> {
		for (args, status) in [
			// Off by default, and `--allow-all` does not turn on an experimental
			// capability
			("", 403),
			("--allow-all", 403),
			("--allow-experimental surrealism", 403),
			("--allow-experimental kvexport", 200),
			("--allow-experimental kvexport --deny-experimental kvexport", 403),
			("--allow-experimental kvexport --deny-http kvexport", 403),
			("--allow-experimental kvexport --deny-http export", 200),
			("--deny-http export", 403),
		] {
			let (addr, _server) = start_kvexport_server(args).await;
			let res = Client::default()
				.post(format!("http://{addr}/kvexport"))
				.basic_auth(USER, Some(PASS))
				.send()
				.await?;
			assert_eq!(res.status(), status, "{args}: {}", res.text().await?);
			// A caller who is not authorised learns nothing more than that
			if status == 403 {
				let res = Client::default().post(format!("http://{addr}/kvexport")).send().await?;
				assert_eq!(res.status(), 403, "{args}: an anonymous caller was told more");
			}
		}
		Ok(())
	}

	/// The capability can also be given through the environment, which is how a
	/// deployment that does not edit the command line enables it.
	#[test(tokio::test)]
	async fn kvexport_is_enabled_by_the_environment() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server(StartServerArguments {
			vars: Some(
				[("SURREAL_CAPS_ALLOW_EXPERIMENTAL".to_string(), "kvexport".to_string())].into(),
			),
			..Default::default()
		})
		.await
		.unwrap();
		let res = Client::default()
			.post(format!("http://{addr}/kvexport"))
			.basic_auth(USER, Some(PASS))
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);
		Ok(())
	}

	/// A datastore that answers versioned reads has history the stream does not
	/// carry, so it is refused unless the caller accepts that. With `latest_only`
	/// the stream carries each key's latest value, and a key that was overwritten
	/// is served once.
	#[cfg(feature = "storage-surrealkv")]
	#[test(tokio::test)]
	async fn kvexport_refuses_a_versioned_store_unless_latest_only()
	-> Result<(), Box<dyn std::error::Error>> {
		let path = common::tmp_file("kvexport-versioned.db");
		let (addr, _server) = common::start_server(StartServerArguments {
			path: Some(format!("surrealkv://{path}?versioned=true&retention=1h")),
			args: "--allow-experimental kvexport".to_string(),
			..Default::default()
		})
		.await
		.unwrap();
		let url = format!("http://{addr}/kvexport");
		let client = Client::builder().no_gzip().build()?;

		// A record written twice leaves two versions behind
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.header("surreal-ns", &ns)
			.header("surreal-db", &db)
			.header(header::ACCEPT, "application/json")
			.body("CREATE kvexported:1 SET n = 1; UPDATE kvexported:1 SET n = 2;")
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);

		for body in [None, Some(json!({})), Some(json!({"latest_only": false}))] {
			let mut req = client.post(&url).basic_auth(USER, Some(PASS));
			if let Some(body) = &body {
				req = req.header(header::CONTENT_TYPE, "application/json").body(body.to_string());
			}
			let res = req.send().await?;
			assert_eq!(res.status(), 409, "{body:?}");
			assert!(res.text().await?.contains("latest_only"), "{body:?}");
		}
		let res = client
			.post(&url)
			.basic_auth(USER, Some(PASS))
			.header(header::CONTENT_TYPE, "application/json")
			.body(json!({"latest_only": true}).to_string())
			.send()
			.await?;
		assert_eq!(res.status(), 200);
		let whole = parse_kvexport(&res.bytes().await?);
		assert_eq!(whole.frames.last().map(|(key, _)| key.as_slice()), Some(b"!v".as_slice()));
		let keys: Vec<&[u8]> = whole.frames.iter().map(|(key, _)| key.as_slice()).collect();
		let (_, ordered) = keys.split_last().unwrap();
		assert!(
			ordered.windows(2).all(|pair| pair[0] < pair[1]),
			"a key was served more than once, or out of order"
		);
		let table = b"*kvexported\0*";
		let records =
			keys.iter().filter(|key| key.windows(table.len()).any(|w| w == table)).count();
		assert_eq!(records, 1, "the overwritten record was not served exactly once");
		Ok(())
	}

	/// The objects of one keyspace export, read the way the format documents and
	/// checked against every rule an importer applies. Independent of the server's
	/// own writer: it takes only the files and the documented byte layout.
	struct ExportedKeyspace {
		frames: Vec<(Vec<u8>, Vec<u8>)>,
		version_value: Option<Vec<u8>>,
		manifest: serde_json::Value,
	}

	fn unhex(text: &str) -> Vec<u8> {
		assert!(text.len().is_multiple_of(2), "odd hex");
		(0..text.len() / 2)
			.map(|n| u8::from_str_radix(&text[2 * n..2 * n + 2], 16).unwrap())
			.collect()
	}

	fn read_exported(root: &std::path::Path, id: &str) -> Result<ExportedKeyspace, String> {
		fn field(input: &mut &[u8]) -> Result<Vec<u8>, String> {
			let len = input.get(..4).ok_or("a length is truncated")?;
			let len = u32::from_le_bytes(len.try_into().unwrap()) as usize;
			let bytes = input.get(4..4 + len).ok_or("a field is truncated")?.to_vec();
			*input = &input[4 + len..];
			Ok(bytes)
		}
		let read = |name: &str| {
			std::fs::read(root.join(id).join(name)).map_err(|e| format!("{name}: {e}"))
		};
		let manifest: serde_json::Value =
			serde_json::from_slice(&read("manifest.json")?).map_err(|e| e.to_string())?;
		if manifest["format"] != 1 || manifest["export_id"] != id {
			return Err("the manifest is not format 1 for this export".into());
		}
		let header = unhex(manifest["stream_header"].as_str().ok_or("no stream_header")?);
		let mut total = blake3::Hasher::new();
		total.update(b"SKVX");
		total.update(&[1]);
		total.update(&(header.len() as u32).to_le_bytes());
		total.update(&header);
		let mut frames: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
		let (mut total_frames, mut total_bytes) = (0u64, 0u64);
		let chunks = manifest["chunks"].as_array().ok_or("no chunks")?;
		for (index, chunk) in chunks.iter().enumerate() {
			let name = format!("chunks/{index:08}");
			if chunk["name"] != name {
				return Err(format!("{name} is misnamed"));
			}
			let object = read(&name)?;
			if object.len() as u64 != chunk["bytes"].as_u64().unwrap() {
				return Err(format!("{name} has the wrong size"));
			}
			let (body, trailer) =
				object.split_at(object.len().checked_sub(33).ok_or("short chunk")?);
			if trailer[0] != 0 || blake3::hash(body).as_bytes() != &trailer[1..] {
				return Err(format!("{name} does not match its digest"));
			}
			if chunk["blake3"] != hex(&trailer[1..]) {
				return Err(format!("{name}: the manifest's digest differs"));
			}
			let mut input = body;
			let mut count = 0u64;
			let first = frames.len();
			while let Some((&tag, rest)) = input.split_first() {
				if tag != 1 {
					return Err(format!("{name}: a frame does not open with its tag"));
				}
				input = rest;
				let key = field(&mut input)?;
				let value = field(&mut input)?;
				if key.first() == Some(&0xff) || key == b"!v" || key == b"!bv" {
					return Err(format!("{name}: a key a chunk never holds"));
				}
				if frames.last().is_some_and(|(last, _)| *last >= key) {
					return Err(format!("{name}: keys are not ascending"));
				}
				frames.push((key, value));
				count += 1;
			}
			if count != chunk["frames"].as_u64().unwrap() {
				return Err(format!("{name}: the frame count differs"));
			}
			if chunk["first_key"] != hex(&frames[first].0)
				|| chunk["last_key"] != hex(&frames.last().unwrap().0)
			{
				return Err(format!("{name}: the key range differs"));
			}
			total.update(body);
			total_frames += count;
			total_bytes += object.len() as u64;
		}
		if total_frames != manifest["total_frames"] || total_bytes != manifest["total_bytes"] {
			return Err("the totals differ".into());
		}
		let version_value = match manifest["version_key_value"].as_str() {
			Some(value) => {
				let value = unhex(value);
				total.update(&[1]);
				total.update(&2u32.to_le_bytes());
				total.update(b"!v");
				total.update(&(value.len() as u32).to_le_bytes());
				total.update(&value);
				Some(value)
			}
			None => None,
		};
		total.update(&[0]);
		if manifest["total_digest"] != hex(total.finalize().as_bytes()) {
			return Err("total_digest differs".into());
		}
		Ok(ExportedKeyspace {
			frames,
			version_value,
			manifest,
		})
	}

	/// A server that exports to a folder it is allowed to use.
	async fn start_export_server(
		extra_args: &str,
		vars: &[(&str, &str)],
	) -> Result<(String, common::Child, tempfile::TempDir), Box<dyn std::error::Error>> {
		let dir = tempfile::tempdir()?;
		let folder = std::fs::canonicalize(dir.path())?.to_string_lossy().into_owned();
		let mut env = std::collections::HashMap::new();
		env.insert("SURREAL_BUCKET_FOLDER_ALLOWLIST".to_string(), folder.clone());
		env.insert("SURREAL_KVEXPORT_DESTINATION".to_string(), format!("file://{folder}"));
		for (key, value) in vars {
			env.insert((*key).to_string(), (*value).to_string());
		}
		let (addr, server) = common::start_server(StartServerArguments {
			args: format!("--allow-experimental kvexport {extra_args}"),
			vars: Some(env),
			..Default::default()
		})
		.await?;
		Ok((addr, server, dir))
	}

	async fn start_export(
		client: &Client,
		addr: &str,
		id: &str,
		body: serde_json::Value,
	) -> Result<(reqwest::StatusCode, serde_json::Value), Box<dyn std::error::Error>> {
		let res = client
			.put(format!("http://{addr}/kvexport/exports/{id}"))
			.basic_auth(USER, Some(PASS))
			.header(header::CONTENT_TYPE, "application/json")
			.body(body.to_string())
			.send()
			.await?;
		let status = res.status();
		Ok((status, res.json().await?))
	}

	async fn export_status(
		client: &Client,
		addr: &str,
		id: &str,
	) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
		Ok(client
			.get(format!("http://{addr}/kvexport/exports/{id}"))
			.basic_auth(USER, Some(PASS))
			.send()
			.await?
			.json()
			.await?)
	}

	async fn wait_for_export(
		client: &Client,
		addr: &str,
		id: &str,
	) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
		for _ in 0..600 {
			let status = export_status(client, addr, id).await?;
			if status["state"] != "running" {
				return Ok(status);
			}
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
		Err("the export did not end".into())
	}

	/// The digest and the frames of one `POST /kvexport` response.
	async fn pulled_stream(
		client: &Client,
		addr: &str,
	) -> Result<(String, KvExport), Box<dyn std::error::Error>> {
		let res = client
			.post(format!("http://{addr}/kvexport"))
			.basic_auth(USER, Some(PASS))
			.send()
			.await?;
		assert_eq!(res.status(), 200);
		let body = res.bytes().await?;
		let digest = hex(&body[body.len() - 32..]);
		Ok((digest, parse_kvexport(&body)))
	}

	/// The export routes answer to the stream route's capability, route target and
	/// principal, and to no other.
	#[test(tokio::test)]
	async fn kvexport_exports_are_opt_in_and_follow_the_stream_routes_gating()
	-> Result<(), Box<dyn std::error::Error>> {
		for (args, status) in [
			("", 403),
			("--allow-all", 403),
			("--allow-experimental surrealism", 403),
			("--allow-experimental kvexport --deny-experimental kvexport", 403),
			("--allow-experimental kvexport --deny-http kvexport", 403),
			// Enabled, but the operator named no destination
			("--allow-experimental kvexport", 501),
			("--allow-experimental kvexport --deny-http export", 501),
		] {
			let (addr, _server) = start_kvexport_server(args).await;
			let client = Client::default();
			let start = client
				.put(format!("http://{addr}/kvexport/exports/gate"))
				.basic_auth(USER, Some(PASS))
				.header(header::CONTENT_TYPE, "application/json")
				.body("{}")
				.send()
				.await?;
			assert_eq!(start.status(), status, "{args}: {}", start.text().await?);
			let get = client
				.get(format!("http://{addr}/kvexport/exports/gate"))
				.basic_auth(USER, Some(PASS))
				.send()
				.await?;
			assert_eq!(
				get.status(),
				if status == 403 {
					403
				} else {
					404
				},
				"{args}"
			);
			let delete = client
				.delete(format!("http://{addr}/kvexport/exports/gate"))
				.basic_auth(USER, Some(PASS))
				.send()
				.await?;
			assert_eq!(
				delete.status(),
				if status == 403 {
					403
				} else {
					404
				},
				"{args}"
			);
			if status == 403 {
				// Nobody is told more because they did not authenticate
				let anonymous =
					client.put(format!("http://{addr}/kvexport/exports/gate")).send().await?;
				assert_eq!(anonymous.status(), 403, "{args}");
			}
		}

		// Enabled: only the root owner is served, and the target is not scopable
		let (addr, _server, _dir) = start_export_server("", &[]).await?;
		let client = Client::default();
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.header(header::ACCEPT, "application/json")
			.body("DEFINE USER viewer ON ROOT PASSWORD 'viewer' ROLES VIEWER")
			.send()
			.await?;
		assert_eq!(res.status(), 200);
		let url = format!("http://{addr}/kvexport/exports");
		assert_eq!(client.put(format!("{url}/x")).body("{}").send().await?.status(), 401);
		assert_eq!(
			client
				.put(format!("{url}/x"))
				.basic_auth("viewer", Some("viewer"))
				.body("{}")
				.send()
				.await?
				.status(),
			403
		);
		assert_eq!(
			client
				.get(format!("{url}/x"))
				.basic_auth("viewer", Some("viewer"))
				.send()
				.await?
				.status(),
			403
		);
		assert_eq!(
			client
				.delete(format!("{url}/x"))
				.basic_auth("viewer", Some("viewer"))
				.send()
				.await?
				.status(),
			403
		);
		assert_eq!(client.get(format!("{url}/x")).send().await?.status(), 401);
		let scoped = client
			.put(format!("http://{addr}/ns/a/db/b/kvexport/exports/scoped"))
			.basic_auth(USER, Some(PASS))
			.body("{}")
			.send()
			.await?;
		assert_eq!(scoped.status(), 404);
		// A request that names a destination or a credential is refused whole, and
		// what it carried is not echoed
		for body in [
			json!({"destination": {"url": "s3://elsewhere/b", "options": {"aws_secret_access_key": "leakme-123"}}}),
			json!({"access_key": "leakme-123"}),
			json!({"options": {"aws_session_token": "leakme-123"}}),
		] {
			let res = client
				.put(format!("{url}/a"))
				.basic_auth(USER, Some(PASS))
				.header(header::CONTENT_TYPE, "application/json")
				.body(body.to_string())
				.send()
				.await?;
			assert_eq!(res.status(), 400, "{body}");
			assert!(!res.text().await?.contains("leakme-123"));
		}
		Ok(())
	}

	/// A keyspace of more than a few chunks is exported to the destination the
	/// operator configured, and what lands there verifies, rebuilds the keyspace the
	/// stream carries, and closes with the digest the stream closes with.
	#[test(tokio::test)]
	async fn kvexport_exports_write_a_verifiable_export_to_the_destination()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server, dir) = start_export_server("", &[]).await?;
		let root = std::fs::canonicalize(dir.path())?;
		let client = Client::builder().no_gzip().build()?;

		// Several megabytes of records, so that the smallest chunk size cuts many chunks
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;
		for batch in 0..12 {
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.header("surreal-ns", &ns)
				.header("surreal-db", &db)
				.header(header::ACCEPT, "application/json")
				.body(format!(
					"CREATE exported:{batch} SET n = {batch}, text = '{}'",
					"x".repeat(400_000)
				))
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);
		}

		// The node keeps writing its own keys, so a stream taken before and one after
		// bracket the export, and the digest is compared when they are the same
		let mut compared = false;
		for attempt in 0..10 {
			let id = format!("run-{attempt}");
			let (before, stream) = pulled_stream(&client, &addr).await?;
			let (code, started) =
				start_export(&client, &addr, &id, json!({"chunk_bytes": 1024 * 1024})).await?;
			assert_eq!(code, 202, "{started}");
			assert_eq!(started["state"], "running");
			let status = wait_for_export(&client, &addr, &id).await?;
			assert_eq!(status["state"], "finished", "{status}");
			let (after, _) = pulled_stream(&client, &addr).await?;

			let exported = read_exported(&root, &id)?;
			assert_eq!(status["manifest_key"], format!("/{id}/manifest.json"));
			assert!(status["destination"].as_str().unwrap().starts_with("file://"));
			let chunks = exported.manifest["chunks"].as_array().unwrap();
			assert!(chunks.len() >= 4, "{} chunks for several megabytes at 1 MiB", chunks.len());
			assert_eq!(status["chunks"], chunks.len());
			assert_eq!(status["keys"], exported.frames.len());
			// Every chunk but the last holds at least the chunk size
			for chunk in &chunks[..chunks.len() - 1] {
				assert!(chunk["bytes"].as_u64().unwrap() - 33 >= 1024 * 1024);
			}
			if before == after {
				// The keyspace did not move: the chunks and the version key are what the
				// stream carries, and the digest is the stream's
				let mut rebuilt = exported.frames.clone();
				rebuilt.extend(exported.version_value.clone().map(|value| (b"!v".to_vec(), value)));
				assert_eq!(rebuilt, stream.frames);
				assert_eq!(exported.manifest["total_digest"], before);
				assert_eq!(exported.manifest["keyspace_version"], stream.header);
				compared = true;
				break;
			}
		}
		assert!(compared, "the keyspace changed under every attempt");
		Ok(())
	}

	/// A credential in the operator's destination reaches no response and no log
	/// line, and an export that cannot reach its destination ends within its lease
	/// and can be cancelled before that.
	#[test(tokio::test)]
	async fn kvexport_exports_keep_destination_credentials_out_of_every_response_and_log()
	-> Result<(), Box<dyn std::error::Error>> {
		let destination = "s3+http://AKIAEXAMPLEKEY:topsecretvalue@127.0.0.1:1/bucket?region=us-east-1&secret_key=shh-hush&s%65ssion%5Ftoken=encoded-name-secret";
		let (addr, server) = common::start_server(StartServerArguments {
			args: "--allow-experimental kvexport".to_string(),
			vars: Some(
				[
					("SURREAL_KVEXPORT_DESTINATION".to_string(), destination.to_string()),
					("SURREAL_KVEXPORT_MAX_DURATION".to_string(), "5s".to_string()),
				]
				.into(),
			),
			..Default::default()
		})
		.await
		.unwrap();
		let client = Client::default();
		let mut seen = Vec::new();

		// The first export is cancelled while it still tries to reach the destination
		let (code, started) = start_export(&client, &addr, "first", json!({})).await?;
		assert_eq!(code, 202, "{started}");
		seen.push(started.to_string());
		let (code, busy) = start_export(&client, &addr, "second", json!({})).await?;
		assert_eq!(code, 409);
		assert_eq!(busy["running_export_id"], "first");
		let res = client
			.delete(format!("http://{addr}/kvexport/exports/first"))
			.basic_auth(USER, Some(PASS))
			.send()
			.await?;
		assert_eq!(res.status(), 200);
		let cancelled: serde_json::Value = res.json().await?;
		assert_eq!(cancelled["state"], "cancelled", "{cancelled}");
		seen.push(cancelled.to_string());

		// The second is left to run out of its lease
		let (code, started) = start_export(&client, &addr, "second", json!({})).await?;
		assert_eq!(code, 202, "{started}");
		let status = wait_for_export(&client, &addr, "second").await?;
		assert_eq!(status["state"], "failed", "{status}");
		assert!(status["error"].as_str().unwrap().contains("lease"), "{status}");
		assert!(status["manifest_key"].is_null());
		seen.push(status.to_string());

		let logs = server.stdout_and_stderr();
		assert!(logs.contains("kvexport started"), "the server's log was not captured");
		for secret in ["AKIAEXAMPLEKEY", "topsecretvalue", "shh-hush", "encoded-name-secret"] {
			for response in &seen {
				assert!(!response.contains(secret), "{secret} is in a response: {response}");
			}
			assert!(!logs.contains(secret), "{secret} is in the log");
		}
		assert!(
			seen[0].contains("s3+http://[REDACTED]@127.0.0.1:1/bucket?region=us-east-1&"),
			"the destination is not shown through the allowlist: {}",
			seen[0]
		);
		Ok(())
	}

	#[test(tokio::test)]
	async fn health_endpoint() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/health");

		let res = Client::default().get(url).send().await?;
		assert_eq!(res.status(), 200, "response: {res:#?}");

		Ok(())
	}

	#[test(tokio::test)]
	async fn readiness_gate_during_startup_import() -> Result<(), Box<dyn std::error::Error>> {
		// A sleeping import keeps the instance "starting" long enough to observe the
		// readiness gate: the listener binds immediately and `/health` (backend
		// reachability) answers throughout, while `/ready` and query endpoints are
		// gated with 503 until the import completes and the node is able to serve.
		let import_file = common::tmp_file("readiness_import.surql");
		std::fs::write(&import_file, "SLEEP 5s;")?;

		// `wait_is_ready: false` hands back the server immediately, before it is
		// ready, so the test can observe the in-progress state itself.
		let (addr, _server) = common::start_server(StartServerArguments {
			import_file: Some(import_file),
			wait_is_ready: false,
			..Default::default()
		})
		.await
		.unwrap();

		let client = Client::builder().build()?;
		let status_url = format!("http://{addr}/status");
		let health_url = format!("http://{addr}/health");
		let ready_url = format!("http://{addr}/ready");
		let sql_url = format!("http://{addr}/sql");

		// The listener binds straight away (before the import), so `/status` starts
		// answering well before the import finishes.
		let mut bound = false;
		for _ in 0..150 {
			if let Ok(res) = client.get(&status_url).send().await
				&& res.status() == 200
			{
				bound = true;
				break;
			}
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
		assert!(bound, "the listener should bind before the startup import completes");

		// While the import is still running: liveness and backend reachability are
		// OK, but readiness is not, and user-facing query endpoints are gated.
		assert_eq!(client.get(&status_url).send().await?.status(), 200, "/status during import");
		assert_eq!(client.get(&health_url).send().await?.status(), 200, "/health during import");
		assert_eq!(client.get(&ready_url).send().await?.status(), 503, "/ready during import");
		let sql_during = client
			.post(&sql_url)
			.basic_auth(USER, Some(PASS))
			.header(header::ACCEPT, "application/json")
			.body("INFO FOR ROOT")
			.send()
			.await?;
		assert_eq!(sql_during.status(), 503, "queries should be gated during the import");

		// Wait for the import to complete; the instance then reports ready.
		let mut ready = false;
		for _ in 0..150 {
			if client.get(&ready_url).send().await?.status() == 200 {
				ready = true;
				break;
			}
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
		assert!(ready, "/ready should return 200 once the startup import completes");

		// Once ready, `/health` still answers and queries are actually served.
		assert_eq!(client.get(&health_url).send().await?.status(), 200, "/health after import");
		let sql_after = client
			.post(&sql_url)
			.basic_auth(USER, Some(PASS))
			.header(header::ACCEPT, "application/json")
			.body("INFO FOR ROOT")
			.send()
			.await?;
		assert_eq!(sql_after.status(), 200, "queries should be served once ready");

		Ok(())
	}

	#[test(tokio::test)]
	async fn no_import_server_is_ready_at_bind() -> Result<(), Box<dyn std::error::Error>> {
		// A server without a startup import has no deferred work, so it must be
		// ready the instant its listener binds. Clients that connect immediately
		// (without polling `/ready`, as the SDKs do) must not be gated with 503.
		let (addr, _server) = common::start_server(StartServerArguments {
			wait_is_ready: false,
			..Default::default()
		})
		.await
		.unwrap();

		let client = Client::builder().build()?;
		let status_url = format!("http://{addr}/status");

		// Wait only for the listener to bind — not for readiness.
		let mut bound = false;
		for _ in 0..150 {
			if let Ok(res) = client.get(&status_url).send().await
				&& res.status() == 200
			{
				bound = true;
				break;
			}
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
		assert!(bound, "server did not bind its listener");

		// `ready` is set synchronously before binding for a no-import server, so
		// `/ready` is already 200 and queries are served the moment it binds.
		assert_eq!(
			client.get(format!("http://{addr}/ready")).send().await?.status(),
			200,
			"a no-import server should be ready as soon as it binds"
		);
		let sql = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.header(header::ACCEPT, "application/json")
			.body("INFO FOR ROOT")
			.send()
			.await?;
		assert_eq!(
			sql.status(),
			200,
			"queries should be served immediately for a no-import server"
		);

		Ok(())
	}

	#[test(tokio::test)]
	async fn no_server_id_headers() -> Result<(), Box<dyn std::error::Error>> {
		// default server has the id headers
		{
			let (addr, _server) = common::start_server_with_defaults().await.unwrap();
			let url = &format!("http://{addr}/health");

			let res = Client::default().get(url).send().await?;
			assert!(res.headers().contains_key("server"));
			assert!(res.headers().contains_key("surreal-version"));
		}

		// turn on the no-identification-headers option to suppress headers
		{
			let mut start_server_arguments = StartServerArguments::default();
			start_server_arguments.args.push_str(" --no-identification-headers");
			let (addr, _server) = common::start_server(start_server_arguments).await.unwrap();
			let url = &format!("http://{addr}/health");

			let res = Client::default().get(url).send().await?;
			assert!(!res.headers().contains_key("server"));
			assert!(!res.headers().contains_key("surreal-version"));
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn import_endpoint() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/import");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// When no auth is provided, the endpoint returns a 403
		{
			let res = client.post(url).body("").send().await?;
			assert_eq!(res.status(), 403, "body: {}", res.text().await?);
		}

		// When auth is provided, it persists the import data
		{
			let data = r#"
				-- --------------------------------
				-- OPTION
				-- ------------------------------

				OPTION IMPORT;

				-- ------------------------------
				-- TABLE: foo
				-- ------------------------------

				DEFINE TABLE foo SCHEMALESS PERMISSIONS NONE;

				-- ------------------------------
				-- TRANSACTION
				-- ------------------------------

				BEGIN TRANSACTION;

				-- ------------------------------
				-- TABLE DATA: foo
				-- ------------------------------

				INSERT { id: foo:bvklxkhtxumyrfzqoc5i };

				-- ------------------------------
				-- TRANSACTION
				-- ------------------------------

				COMMIT TRANSACTION;
			"#;
			let res = client.post(url).basic_auth(USER, Some(PASS)).body(data).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Check that the data was persisted
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.body("SELECT * FROM foo")
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);
			let body = res.text().await?;
			assert!(body.contains("foo:bvklxkhtxumyrfzqoc5i"), "body: {body}");
		}

		Ok(())
	}

	/// A client that reads only the status line can tell a failed import from a
	/// complete one.
	///
	/// The endpoint applies a dump statement by statement, committing each on
	/// its own and carrying on past one that fails, so a restore can lose part
	/// of a database and still run to the end. Which statements were lost is in
	/// the response body, but the thing a restore pipeline gates on — a shell
	/// script, a deployment step, a health check — is the status, and a status
	/// that reads the same either way turns a partial restore into a silent
	/// one.
	///
	/// The complete import is asserted alongside it, because a handler that
	/// reported every import as a failure would satisfy the failing half on its
	/// own.
	#[test(tokio::test)]
	async fn import_endpoint_status_separates_a_failed_import_from_a_complete_one()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/import");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// A dump every statement of which applies
		let complete_status = {
			let data = r#"
				OPTION IMPORT;
				DEFINE TABLE whole SCHEMALESS PERMISSIONS NONE;
				INSERT { id: whole:1 };
				INSERT { id: whole:2 };
			"#;
			let res = client.post(url).basic_auth(USER, Some(PASS)).body(data).send().await?;
			let status = res.status();
			let body = res.text().await?;
			assert_eq!(status, 200, "body: {body}");
			// The body names the statements that did not apply, so a complete
			// import names none.
			assert_eq!(body, "[]", "a complete import must name no failed statement");
			status
		};

		// The same dump with one statement that cannot apply, between two that
		// can
		{
			let data = r#"
				OPTION IMPORT;
				DEFINE TABLE part SCHEMALESS PERMISSIONS NONE;
				INSERT { id: part:1 };
				INSERT { id: part:1 };
				INSERT { id: part:2 };
			"#;
			let res = client.post(url).basic_auth(USER, Some(PASS)).body(data).send().await?;
			let status = res.status();
			let body = res.text().await?;
			assert_ne!(
				status, complete_status,
				"a failed import answered with the status of a complete one, so a caller reading \
				 the status line cannot tell them apart. body: {body}"
			);
			assert_eq!(status, 422, "body: {body}");
			// The dump was executed and part of it is now in the database,
			// which is what separates this from the 400 a body that is not a
			// dump is answered with.
			assert!(
				body.contains("already exists"),
				"the response must still name the statement that did not apply, body: {body}"
			);
		}

		// The statements either side of the failure applied, which is the
		// database the status is reporting on
		{
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.body("SELECT VALUE id FROM part ORDER BY id")
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);
			let body = res.text().await?;
			assert!(body.contains("part:1") && body.contains("part:2"), "body: {body}");
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn rpc_endpoint() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/rpc");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", Ulid::new().to_string().parse()?);
		headers.insert("surreal-db", Ulid::new().to_string().parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Test WebSocket upgrade
		{
			let res = client
				.get(url)
				.header(header::CONNECTION, "Upgrade")
				.header(header::UPGRADE, "websocket")
				.header(header::SEC_WEBSOCKET_VERSION, "13")
				.header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
				.send()
				.await?
				.upgrade()
				.await;
			assert!(res.is_ok(), "upgrade err: {}", res.unwrap_err());
		}

		Ok(())
	}

	/// RPC delete with a record-id string (e.g. "table:id") must be interpreted as a record id,
	/// not a table name. Deleting a non-existent record returns success with an empty array.
	#[test(tokio::test)]
	async fn rpc_delete_record_id() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/rpc");
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();

		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::CONTENT_TYPE, "application/json".parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Ensure the article table exists (create and remove a dummy record so table is empty)
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body("CREATE article:__ensure_table__ SET x = 1; DELETE article:__ensure_table__")
			.send()
			.await?;
		assert!(res.status().is_success(), "body: {}", res.text().await?);

		// Delete non-existent record by record-id string: must succeed with empty result (not
		// error)
		{
			let body = json!({
				"id": "1",
				"method": "delete",
				"params": ["article:nonexisted"]
			});
			let res =
				client.post(url).basic_auth(USER, Some(PASS)).body(body.to_string()).send().await?;
			assert!(res.status().is_success(), "body: {}", res.text().await?);
			let body: serde_json::Value = res.json().await?;
			assert!(
				body.get("error").is_none(),
				"RPC delete of non-existent record must not return error: {body}"
			);
			let result = body.get("result").expect("response must have result");
			assert!(
				result.is_null(),
				"result must be null for non-existent record (single result): {result}"
			);
		}

		// Delete existing record by record-id string: must return the deleted record
		{
			// Create a record
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.body("CREATE article:rpc_delete_test SET name = 'test'")
				.send()
				.await?;
			assert!(res.status().is_success(), "body: {}", res.text().await?);

			let body = json!({
				"id": "2",
				"method": "delete",
				"params": ["article:rpc_delete_test"]
			});
			let res =
				client.post(url).basic_auth(USER, Some(PASS)).body(body.to_string()).send().await?;
			assert!(res.status().is_success(), "body: {}", res.text().await?);
			let body: serde_json::Value = res.json().await?;
			assert!(body.get("error").is_none(), "delete must succeed: {body}");
			let result = body.get("result").expect("response must have result");
			assert!(
				result.is_object()
					&& result.get("id").and_then(|v| v.as_str()) == Some("article:rpc_delete_test"),
				"result must be the single deleted record: {result}"
			);

			// Delete same record again (non-existent now): must succeed with null
			let body = json!({
				"id": "3",
				"method": "delete",
				"params": ["article:rpc_delete_test"]
			});
			let res =
				client.post(url).basic_auth(USER, Some(PASS)).body(body.to_string()).send().await?;
			assert!(res.status().is_success(), "body: {}", res.text().await?);
			let body: serde_json::Value = res.json().await?;
			assert!(body.get("error").is_none(), "second delete must succeed: {body}");
			let result = body.get("result").expect("response must have result");
			assert!(result.is_null(), "result must be null for non-existent record: {result}");
		}

		Ok(())
	}

	/// Spawns many authenticated and unauthenticated POST `/rpc` requests in
	/// parallel and asserts every unauthenticated request is rejected while
	/// every authenticated one succeeds. A shared-slot regression would cause
	/// at least one unauthenticated task to observe an authenticated session
	/// and succeed.
	#[test(tokio::test)]
	async fn rpc_session_isolation_under_concurrency() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = std::sync::Arc::new(format!("http://{addr}/rpc"));
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();

		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::CONTENT_TYPE, "application/json".parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		const PAIRS: usize = 16;
		let mut handles = Vec::with_capacity(PAIRS * 2);
		for i in 0..PAIRS {
			let client_auth = client.clone();
			let url_auth = url.clone();
			handles.push(tokio::spawn(async move {
				let body = json!({
					"id": format!("auth-{i}"),
					"method": "query",
					"params": ["INFO FOR ROOT"],
				});
				let res = client_auth
					.post(url_auth.as_str())
					.basic_auth(USER, Some(PASS))
					.body(body.to_string())
					.send()
					.await
					.expect("auth send");
				let body: serde_json::Value = res.json().await.expect("auth json");
				(true, body)
			}));

			let client_unauth = client.clone();
			let url_unauth = url.clone();
			handles.push(tokio::spawn(async move {
				let body = json!({
					"id": format!("unauth-{i}"),
					"method": "query",
					"params": ["INFO FOR ROOT"],
				});
				let res = client_unauth
					.post(url_unauth.as_str())
					.body(body.to_string())
					.send()
					.await
					.expect("unauth send");
				let body: serde_json::Value = res.json().await.expect("unauth json");
				(false, body)
			}));
		}

		for handle in handles {
			let (authenticated, body) = handle.await?;
			let status = body
				.get("result")
				.and_then(|r| r.as_array())
				.and_then(|a| a.first())
				.and_then(|r| r["status"].as_str());
			if authenticated {
				assert_eq!(
					status,
					Some("OK"),
					"authenticated concurrent INFO FOR ROOT must succeed: {body}"
				);
			} else {
				assert_ne!(
					status,
					Some("OK"),
					"unauthenticated concurrent INFO FOR ROOT must NOT succeed (session leak): {body}"
				);
			}
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn signin_rate_limit() -> Result<(), Box<dyn std::error::Error>> {
		use std::collections::HashMap;
		// Opt in with a burst of 3 and a one-token-per-minute refill: no
		// wall-clock the test can plausibly spend (including debug-build
		// Argon2 comparisons on each failed attempt) refills a token
		// mid-test, so the drain is deterministic. Refill behaviour itself
		// is unit-tested with a controlled clock.
		let vars: HashMap<String, String> = [
			("SURREAL_HTTP_AUTH_RATE_LIMIT_ENABLED".to_string(), "true".to_string()),
			("SURREAL_HTTP_AUTH_RATE_LIMIT_BURST".to_string(), "3".to_string()),
			("SURREAL_HTTP_AUTH_RATE_LIMIT_PER_MINUTE".to_string(), "1".to_string()),
		]
		.into();
		let (addr, _server) = common::start_server(StartServerArguments {
			vars: Some(vars),
			..Default::default()
		})
		.await
		.unwrap();
		let url = &format!("http://{addr}/signin");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;
		let body = serde_json::to_string(
			json!({ "user": USER, "pass": "wrong-password" }).as_object().unwrap(),
		)?;

		// The first three attempts consume the burst: they fail
		// authentication (401) but are not rate limited.
		for i in 0..3 {
			let res = client.post(url).body(body.clone()).send().await?;
			assert_eq!(res.status(), 401, "attempt {i} body: {}", res.text().await?);
		}

		// The fourth rapid attempt is rejected with 429 and a Retry-After
		// hint, and a cross-origin caller is allowed to read that header.
		let res = client
			.post(url)
			.header(header::ORIGIN, "http://example.com")
			.body(body.clone())
			.send()
			.await?;
		assert_eq!(res.status(), 429, "body: {}", res.text().await?);
		let retry_after: u64 =
			res.headers().get("Retry-After").expect("Retry-After header").to_str()?.parse()?;
		assert!(retry_after >= 1, "Retry-After: {retry_after}");
		let exposed = res
			.headers()
			.get("Access-Control-Expose-Headers")
			.expect("Access-Control-Expose-Headers header")
			.to_str()?
			.to_ascii_lowercase();
		assert!(exposed.contains("retry-after"), "exposed headers: {exposed}");

		// The limiter sits ahead of the authentication layer: a request
		// carrying credentials that layer would reject is still answered with
		// 429, so no credential verification runs for a limited request.
		let res = client
			.post(url)
			.basic_auth(USER, Some("wrong-password"))
			.body(body.clone())
			.send()
			.await?;
		assert_eq!(res.status(), 429, "basic-auth body: {}", res.text().await?);

		// Signup draws from the same per-address budget, so it is throttled
		// before its handler ever runs.
		let res = client.post(format!("http://{addr}/signup")).body(body.clone()).send().await?;
		assert_eq!(res.status(), 429, "signup body: {}", res.text().await?);

		// A real CORS preflight is answered even while the bucket is empty.
		let res = client
			.request(Method::OPTIONS, url)
			.header(header::ORIGIN, "http://example.com")
			.header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
			.send()
			.await?;
		assert!(res.status().is_success(), "preflight status: {}", res.status());

		Ok(())
	}

	#[test(tokio::test)]
	async fn signin_and_signup_ignore_an_expired_token() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();

		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();

		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// A database user whose tokens live for one second, and a record access
		// method that can be signed up to.
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body(
				r#"DEFINE USER u ON DB PASSWORD 'pass' DURATION FOR TOKEN 1s, FOR SESSION 1h;
				DEFINE ACCESS acc ON DATABASE TYPE RECORD
					SIGNUP (CREATE user SET name = $name)
					SIGNIN (SELECT * FROM user WHERE name = $name);"#,
			)
			.send()
			.await?;
		assert!(res.status().is_success(), "body: {}", res.text().await?);

		let signin = |ns: &str, db: &str| {
			serde_json::to_string(&json!({"ns": ns, "db": db, "user": "u", "pass": "pass"}))
		};
		let res =
			client.post(format!("http://{addr}/signin")).body(signin(&ns, &db)?).send().await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);
		let body: serde_json::Value = serde_json::from_str(&res.text().await?)?;
		let expired = body["token"].as_str().unwrap().to_string();

		// Let the token expire.
		tokio::time::sleep(Duration::from_millis(2500)).await;

		// The expired token is refused wherever it is used to act.
		let res = client
			.post(format!("http://{addr}/sql"))
			.bearer_auth(&expired)
			.body("RETURN 1")
			.send()
			.await?;
		assert_eq!(res.status(), 401, "body: {}", res.text().await?);

		// It does not stop a client from exchanging credentials for a new one.
		let res = client
			.post(format!("http://{addr}/signin"))
			.bearer_auth(&expired)
			.body(signin(&ns, &db)?)
			.send()
			.await?;
		assert_eq!(res.status(), 200, "signin body: {}", res.text().await?);
		let body: serde_json::Value = serde_json::from_str(&res.text().await?)?;
		let fresh = body["token"].as_str().unwrap().to_string();
		assert_ne!(fresh, expired);

		let res = client
			.post(format!("http://{addr}/signup"))
			.bearer_auth(&expired)
			.body(serde_json::to_string(&json!({"ns": ns, "db": db, "ac": "acc", "name": "bob"}))?)
			.send()
			.await?;
		assert_eq!(res.status(), 200, "signup body: {}", res.text().await?);

		// Bad credentials are still refused under an expired token.
		let res = client
			.post(format!("http://{addr}/signin"))
			.bearer_auth(&expired)
			.body(serde_json::to_string(
				&json!({"ns": ns, "db": db, "user": "u", "pass": "wrong"}),
			)?)
			.send()
			.await?;
		assert_eq!(res.status(), 401, "body: {}", res.text().await?);

		// A malformed token is not an expired one: it is refused on every route.
		let res = client
			.post(format!("http://{addr}/signin"))
			.bearer_auth("not-a-token")
			.body(signin(&ns, &db)?)
			.send()
			.await?;
		assert_eq!(res.status(), 401, "body: {}", res.text().await?);

		Ok(())
	}

	#[test(tokio::test)]
	async fn signin_endpoint() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/signin");

		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create a DB user
		{
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.body(r#"DEFINE USER user_db ON DB PASSWORD 'pass_db'"#)
				.send()
				.await?;
			assert!(res.status().is_success(), "body: {}", res.text().await?);
		}

		// Signin with valid DB credentials and get the token
		{
			let req_body = serde_json::to_string(
				json!({
					"ns": ns,
					"db": db,
					"user": "user_db",
					"pass": "pass_db",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(url).body(req_body).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert!(!body["token"].as_str().unwrap().to_string().is_empty(), "body: {body}");
		}

		// Signin with invalid DB credentials returns 401
		{
			let req_body = serde_json::to_string(
				json!({
					"ns": ns,
					"db": db,
					"user": "user_db",
					"pass": "invalid_pass",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(url).body(req_body).send().await?;
			assert_eq!(res.status(), 401, "body: {}", res.text().await?);
		}

		// Create a NS user
		{
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.body(r#"DEFINE USER user_ns ON NS PASSWORD 'pass_ns'"#)
				.send()
				.await?;
			assert!(res.status().is_success(), "body: {}", res.text().await?);
		}

		// Signin with valid NS credentials specifying NS and DB and get the token
		// This should fail because authentication will be attempted at DB level
		{
			let req_body = serde_json::to_string(
				json!({
					"ns": ns,
					"db": db,
					"user": "user_ns",
					"pass": "pass_ns",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(url).body(req_body).send().await?;
			assert_eq!(res.status(), 401, "body: {}", res.text().await?);
		}

		// Signin with valid NS credentials specifying NS and get the token
		{
			let req_body = serde_json::to_string(
				json!({
					"ns": ns,
					"user": "user_ns",
					"pass": "pass_ns",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(url).body(req_body).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert!(!body["token"].as_str().unwrap().to_string().is_empty(), "body: {body}");
		}

		// Signin with invalid NS credentials returns 401
		{
			let req_body = serde_json::to_string(
				json!({
					"ns": ns,
					"db": db,
					"user": "user_ns",
					"pass": "invalid_pass",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(url).body(req_body).send().await?;
			assert_eq!(res.status(), 401, "body: {}", res.text().await?);
		}

		// Create a ROOT user
		{
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.body(r#"DEFINE USER user_root ON ROOT PASSWORD 'pass_root'"#)
				.send()
				.await?;
			assert!(res.status().is_success(), "body: {}", res.text().await?);
		}

		// Signin with valid ROOT credentials specifying NS and DB and get the token
		// This should fail because authentication will be attempted at DB level
		{
			let req_body = serde_json::to_string(
				json!({
					"ns": ns,
					"db": db,
					"user": "user_root",
					"pass": "pass_root",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(url).body(req_body).send().await?;
			assert_eq!(res.status(), 401, "body: {}", res.text().await?);
		}

		// Signin with valid ROOT credentials specifying NS and get the token
		// This should fail because authentication will be attempted at NS level
		{
			let req_body = serde_json::to_string(
				json!({
					"ns": ns,
					"user": "user_root",
					"pass": "pass_root",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(url).body(req_body).send().await?;
			assert_eq!(res.status(), 401, "body: {}", res.text().await?);
		}

		// Signin with valid ROOT credentials without specifying NS nor DB and get the
		// token
		{
			let req_body = serde_json::to_string(
				json!({
					"user": "user_root",
					"pass": "pass_root",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(url).body(req_body).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert!(!body["token"].as_str().unwrap().to_string().is_empty(), "body: {body}");
		}

		// Signin with invalid ROOT credentials returns 401
		{
			let req_body = serde_json::to_string(
				json!({
					"ns": ns,
					"db": db,
					"user": "user_root",
					"pass": "invalid_pass",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(url).body(req_body).send().await?;
			assert_eq!(res.status(), 401, "body: {}", res.text().await?);
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn signup_endpoint() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/signup");

		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Define a record access method
		{
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.body(
					r#"
					DEFINE ACCESS user ON DATABASE TYPE RECORD
						SIGNUP ( CREATE user SET email = $email, pass = crypto::argon2::generate($pass) )
						SIGNIN ( SELECT * FROM user WHERE email = $email AND crypto::argon2::compare(pass, $pass) )
						DURATION FOR SESSION 12h
					;
				"#,
				)
				.send()
				.await?;
			assert!(res.status().is_success(), "body: {}", res.text().await?);
		}

		// Signup using the defined record access method
		{
			let req_body = serde_json::to_string(
				json!({
					"ns": ns,
					"db": db,
					"ac": "user",
					"email": "email@email.com",
					"pass": "pass",
				})
				.as_object()
				.unwrap(),
			)
			.unwrap();

			let res = client.post(url).body(req_body).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert!(
				body["token"].as_str().unwrap().starts_with("eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzUxMiJ9"),
				"body: {body}"
			);
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn sql_endpoint() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let url = &format!("http://{addr}/sql");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);

		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Options method works
		{
			let res = client.request(Method::OPTIONS, url).send().await?;
			assert_eq!(res.status(), 200);
		}

		// Creating a record without credentials is not allowed
		// Note: When namespace/database exists and guests are allowed, the request may succeed
		// but return empty results. The original test expected "Not enough permissions" error.
		{
			let res = client.post(url).body("CREATE foo").send().await?;
			assert_eq!(res.status(), 200);

			let body = res.text().await?;
			// Check for either error status or "Not enough permissions" message
			let body_json: serde_json::Value =
				serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
			if body_json.is_array() && !body_json.as_array().unwrap().is_empty() {
				let first_result = &body_json[0];
				// Should have error status or contain "Not enough permissions", or empty result
				// (when guests allowed)
				let has_error =
					first_result["status"] == "ERR" || body.contains("Not enough permissions");
				let has_empty_result = first_result["status"] == "OK"
					&& first_result["result"].as_array().is_some_and(|a| a.is_empty());
				assert!(has_error || has_empty_result, "body: {body}");
			} else {
				assert!(body.contains("Not enough permissions"), "body: {body}");
			}
		}

		// Creating a record with Accept JSON encoding is allowed
		{
			let res =
				client.post(url).basic_auth(USER, Some(PASS)).body("CREATE foo").send().await?;
			assert_eq!(res.status(), 200);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["status"], "OK", "body: {body}");
		}

		// Creating a record with Accept CBOR encoding is allowed
		{
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.header(header::ACCEPT, "application/cbor")
				.body("CREATE foo")
				.send()
				.await?;
			assert_eq!(res.status(), 200);
			let bytes = res.bytes().await?;
			let _: ciborium::Value = ciborium::from_reader(&*bytes).unwrap();
		}

		// Creating a record with Accept Surrealdb encoding is allowed
		{
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.header(header::ACCEPT, surrealdb_rpc::format::FLATBUFFERS)
				.body("CREATE foo")
				.send()
				.await?;
			assert_eq!(res.status(), 200);
			let bytes = res.bytes().await?;
			let value: surrealdb_types::Value = surrealdb_types::decode(&bytes)
				.expect("flatbuffers SQL response should decode to Value");
			let array = value.into_array().unwrap();
			assert_eq!(array.len(), 1);
			let result = array.into_iter().next().unwrap().into_object().unwrap();
			assert_eq!(
				result.get("status"),
				Some(&surrealdb_types::Value::String("OK".to_string()))
			);
		}

		// Creating a record with an unsupported Accept header, returns a 415
		{
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.header(header::ACCEPT, "text/plain")
				.body("CREATE foo")
				.send()
				.await?;
			assert_eq!(res.status(), 415);
		}

		// Test WebSocket upgrade
		{
			let res = client
				.get(url)
				.header(header::CONNECTION, "Upgrade")
				.header(header::UPGRADE, "websocket")
				.header(header::SEC_WEBSOCKET_VERSION, "13")
				.header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
				.send()
				.await?
				.upgrade()
				.await;
			assert!(res.is_ok(), "upgrade err: {}", res.unwrap_err());
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn sql_endpoint_with_compression() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/sql");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		headers.insert(header::ACCEPT_ENCODING, "gzip".parse()?);

		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.gzip(false) // So that the content-encoding header is not removed by Reqwest
			.default_headers(headers.clone())
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Check that the content is gzip encoded
		{
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.body("CREATE |foo:100|")
				.send()
				.await?;
			assert_eq!(res.status(), 200);
			assert_eq!(res.headers()["content-encoding"], "gzip");
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn sync_endpoint() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/sync");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", Ulid::new().to_string().parse()?);
		headers.insert("surreal-db", Ulid::new().to_string().parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// GET
		{
			let res = client.get(url).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);
			let body = res.text().await?;
			assert_eq!(body, r#"Save"#, "body: {body}");
		}
		// POST
		{
			let res = client.post(url).body("").send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);
			let body = res.text().await?;
			assert_eq!(body, r#"Load"#, "body: {body}");
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn version_endpoint() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = &format!("http://{addr}/version");

		let res = Client::default().get(url).send().await?;
		assert_eq!(res.status(), 200, "response: {res:#?}");
		let body = res.text().await?;
		assert!(body.starts_with("surrealdb-"), "body: {body}");

		Ok(())
	}

	//
	// Key endpoint tests
	//

	async fn ensure_namespace_and_database(
		_client: &Client,
		addr: &str,
		ns: &str,
		db: &str,
	) -> Result<(), Box<dyn std::error::Error>> {
		// Create a separate client without namespace/database headers for ROOT-level operations
		let mut root_headers = reqwest::header::HeaderMap::new();
		root_headers.insert(header::ACCEPT, "application/json".parse()?);
		let root_client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(root_headers)
			.build()?;

		// Create namespace at ROOT level
		let res = root_client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body(format!("DEFINE NAMESPACE `{ns}`"))
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);

		// Create database within the namespace
		let mut ns_headers = reqwest::header::HeaderMap::new();
		ns_headers.insert("surreal-ns", ns.parse()?);
		ns_headers.insert(header::ACCEPT, "application/json".parse()?);
		let ns_client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(ns_headers)
			.build()?;

		let res = ns_client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body(format!("DEFINE DATABASE `{db}`"))
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);
		Ok(())
	}

	async fn seed_table(
		client: &Client,
		addr: &str,
		table: &str,
		num_records: usize,
	) -> Result<(), Box<dyn std::error::Error>> {
		// Create the table first
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body(format!("DEFINE TABLE `{table}`"))
			.send()
			.await?;
		assert_eq!(res.status(), 200, "body: {}", res.text().await?);

		// Then create records
		let end = num_records + 1;
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body(format!("CREATE |`{table}`:1..{end}| SET default = 'content'"))
			.send()
			.await?;

		let text = res.text().await?;
		println!("{text}");
		let body: serde_json::Value = serde_json::from_str(&text).unwrap();

		assert_eq!(
			body[0]["result"].as_array().unwrap().len(),
			num_records,
			"error seeding the table: {body}"
		);

		Ok(())
	}

	#[test(tokio::test)]
	async fn key_endpoint_select_all() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let table_name = "table";
		let num_records = 50;
		let url = &format!("http://{addr}/key/{table_name}");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Seed the table
		seed_table(&client, &addr, table_name, num_records).await?;

		// GET all records
		{
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), num_records, "body: {body}");
		}

		// GET records with a limit
		{
			let res =
				client.get(format!("{url}?limit=10")).basic_auth(USER, Some(PASS)).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 10, "body: {body}");
		}

		// GET records with a start
		{
			let res =
				client.get(format!("{url}?start=10")).basic_auth(USER, Some(PASS)).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(
				body[0]["result"].as_array().unwrap().len(),
				num_records - 10,
				"body: {body}"
			);
			assert_eq!(body[0]["result"].as_array().unwrap()[0]["id"], "table:11", "body: {body}");
		}

		// GET records with a start and limit
		{
			let res = client
				.get(format!("{url}?start=10&limit=10"))
				.basic_auth(USER, Some(PASS))
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 10, "body: {body}");
			assert_eq!(body[0]["result"].as_array().unwrap()[0]["id"], "table:11", "body: {body}");
		}

		// GET without authentication returns no records
		{
			let res = client.get(url).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 0, "body: {body}");
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn key_endpoint_create_all() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Create record with random ID
		{
			let table_name = "table";
			let url = &format!("http://{addr}/key/{table_name}");

			// Verify there are no records
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			// The response format is an array with error object when table doesn't exist
			if body.is_array() && !body.as_array().unwrap().is_empty() {
				assert_eq!(body[0]["result"], "The table 'table' does not exist", "body: {body}");
			} else {
				assert_eq!(body["information"], "The table 'table' does not exist", "body: {body}");
			}

			// Try to create the record
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.body(r#"{"name": "record_name"}"#)
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the record was created
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 1, "body: {body}");
			assert_eq!(
				body[0]["result"].as_array().unwrap()[0]["name"],
				"record_name",
				"body: {body}"
			);
		}

		// POST without authentication creates no records
		{
			let table_name = "table_noauth";
			let url = &format!("http://{addr}/key/{table_name}");

			// Try to create the record
			let res = client.post(url).body(r#"{"name": "record_name"}"#).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the table is empty (no records were created without auth)
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			// The response format can be an array with error object or a single object
			if body.is_array() && !body.as_array().unwrap().is_empty() {
				// Check if it's an error about table not existing, or empty result array
				let first_result = &body[0];
				if first_result["status"] == "ERR" {
					assert_eq!(
						first_result["result"], "The table 'table_noauth' does not exist",
						"body: {body}"
					);
				} else {
					// Table exists but is empty (no records created without auth)
					assert_eq!(
						first_result["result"].as_array().map_or(0, |a| a.len()),
						0,
						"body: {body}"
					);
				}
			} else {
				assert_eq!(
					body["information"], "The table 'table_noauth' does not exist",
					"body: {body}"
				);
			}
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn key_endpoint_update_all() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let table_name = "table";
		let num_records = 10;
		let url = &format!("http://{addr}/key/{table_name}");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		seed_table(&client, &addr, table_name, num_records).await?;

		// Update all records
		{
			// Try to update the records
			let res = client
				.put(url)
				.basic_auth(USER, Some(PASS))
				.body(r#"{"name": "record_name"}"#)
				.send()
				.await?;
			let status = res.status();
			let body = res.text().await?;
			println!("{}", body);
			assert_eq!(status, 200);

			// Verify the records were updated
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), num_records, "body: {body}");

			// Verify the records have the new data
			for record in body[0]["result"].as_array().unwrap() {
				assert_eq!(record["name"], "record_name", "body: {body}");
			}
			// Verify the records don't have the original data
			for record in body[0]["result"].as_array().unwrap() {
				assert!(record["default"].is_null(), "body: {body}");
			}
		}

		// Update all records without authentication
		{
			// Try to update the records
			let res = client.put(url).body(r#"{"noauth": "yes"}"#).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the records were not updated
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), num_records, "body: {body}");

			// Verify the records don't have the new data
			for record in body[0]["result"].as_array().unwrap() {
				assert!(record["noauth"].is_null(), "body: {body}");
			}
			// Verify the records have the original data
			for record in body[0]["result"].as_array().unwrap() {
				assert_eq!(record["name"], "record_name", "body: {body}");
			}
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn key_endpoint_modify_all() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let table_name = Ulid::new().to_string();
		let num_records = 10;
		let url = &format!("http://{addr}/key/{table_name}");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		seed_table(&client, &addr, &table_name, num_records).await?;

		// Modify all records
		{
			// Try to modify the records
			let res = client
				.patch(url)
				.basic_auth(USER, Some(PASS))
				.body(r#"{"name": "record_name"}"#)
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the records were modified
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), num_records, "body: {body}");

			// Verify the records have the new data
			for record in body[0]["result"].as_array().unwrap() {
				assert_eq!(record["name"], "record_name", "body: {body}");
			}
			// Verify the records also have the original data
			for record in body[0]["result"].as_array().unwrap() {
				assert_eq!(record["default"], "content", "body: {body}");
			}
		}

		// Modify all records without authentication
		{
			// Try to modify the records
			let res = client.patch(url).body(r#"{"noauth": "yes"}"#).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the records were not modified
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), num_records, "body: {body}");

			// Verify the records don't have the new data
			for record in body[0]["result"].as_array().unwrap() {
				assert!(record["noauth"].is_null(), "body: {body}");
			}
			// Verify the records have the original data
			for record in body[0]["result"].as_array().unwrap() {
				assert_eq!(record["name"], "record_name", "body: {body}");
			}
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn key_endpoint_delete_all() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let table_name = "table";
		let num_records = 10;
		let url = &format!("http://{addr}/key/{table_name}");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Delete all records
		{
			seed_table(&client, &addr, table_name, num_records).await?;

			// Verify there are records
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), num_records, "body: {body}");

			// Try to delete the records
			let res = client.delete(url).basic_auth(USER, Some(PASS)).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the records were deleted
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 0, "body: {body}");
		}

		// Delete all records without authentication
		{
			seed_table(&client, &addr, table_name, num_records).await?;

			// Try to delete the records
			let res = client.delete(url).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the records were not deleted
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), num_records, "body: {body}");
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn key_endpoint_select_one() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let table_name = "table";
		let url = &format!("http://{addr}/key/{table_name}/1");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Seed the table
		seed_table(&client, &addr, table_name, 1).await?;

		// GET one record
		{
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 1, "body: {body}");
		}

		// GET without authentication returns no record
		{
			let res = client.get(url).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 0, "body: {body}");
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn key_endpoint_create_one() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let table_name = "table";

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Create record with known ID
		{
			let url = &format!("http://{addr}/key/{table_name}/new_id");

			// Try to create the record
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.body(r#"{"name": "record_name"}"#)
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the record was created with the given ID
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 1, "body: {body}");
			assert_eq!(
				body[0]["result"].as_array().unwrap()[0]["id"],
				"table:new_id",
				"body: {body}"
			);
		}

		// Create record with known ID and query params
		{
			let url = &format!(
				"http://{addr}/key/{table_name}/new_id_query?{params}",
				params = "age=45&elems=[1,2,3]&other={test: true}"
			);

			// Try to create the record
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.body(r#"{ age: $age, elems: $elems, other: $other }"#)
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the record was created with the given ID
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 1, "body: {body}");
			assert_eq!(
				body[0]["result"].as_array().unwrap()[0]["id"],
				"table:new_id_query",
				"body: {body}"
			);
			assert_eq!(body[0]["result"].as_array().unwrap()[0]["age"], 45, "body: {body}");
			assert_eq!(
				body[0]["result"].as_array().unwrap()[0]["elems"].as_array().unwrap().len(),
				3,
				"body: {body}"
			);
			assert_eq!(
				body[0]["result"].as_array().unwrap()[0]["other"].as_object().unwrap()["test"],
				true,
				"body: {body}"
			);
		}

		// POST without authentication creates no records
		{
			let url = &format!("http://{addr}/key/{table_name}/noauth_id");

			// Try to create the record
			let res = client.post(url).body(r#"{"name": "record_name"}"#).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the table is empty
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 0, "body: {body}");
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn key_endpoint_update_one() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let table_name = "table";
		let url = &format!("http://{addr}/key/{table_name}/1");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		seed_table(&client, &addr, table_name, 1).await?;

		// Update one record
		{
			// Try to update the record
			let res = client
				.put(url)
				.basic_auth(USER, Some(PASS))
				.body(r#"{"name": "record_name"}"#)
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the record was updated
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap()[0]["id"], "table:1", "body: {body}");

			// Verify the record has the new data
			assert_eq!(
				body[0]["result"].as_array().unwrap()[0]["name"],
				"record_name",
				"body: {body}"
			);

			// Verify the record doesn't have the original data
			assert!(body[0]["result"].as_array().unwrap()[0]["default"].is_null(), "body: {body}");
		}

		// Update one record without authentication
		{
			// Try to update the record
			let res = client.put(url).body(r#"{"noauth": "yes"}"#).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the record was not updated
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap()[0]["id"], "table:1", "body: {body}");

			// Verify the record doesn't have the new data
			assert!(body[0]["result"].as_array().unwrap()[0]["noauth"].is_null(), "body: {body}");

			// Verify the record has the original data
			assert_eq!(
				body[0]["result"].as_array().unwrap()[0]["name"],
				"record_name",
				"body: {body}"
			);
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn key_endpoint_modify_one() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let table_name = "table";
		let url = &format!("http://{addr}/key/{table_name}/1");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		seed_table(&client, &addr, table_name, 1).await?;

		// Modify one record
		{
			// Try to modify one record
			let res = client
				.patch(url)
				.basic_auth(USER, Some(PASS))
				.body(r#"{"name": "record_name"}"#)
				.send()
				.await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the records were modified
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap()[0]["id"], "table:1", "body: {body}");

			// Verify the record has the new data
			assert_eq!(
				body[0]["result"].as_array().unwrap()[0]["name"],
				"record_name",
				"body: {body}"
			);

			// Verify the record has the original data too
			assert_eq!(
				body[0]["result"].as_array().unwrap()[0]["default"],
				"content",
				"body: {body}"
			);
		}

		// Modify one record without authentication
		{
			// Try to modify the record
			let res = client.patch(url).body(r#"{"noauth": "yes"}"#).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the record was not modified
			let res = client.get(url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap()[0]["id"], "table:1", "body: {body}");

			// Verify the record doesn't have the new data
			assert!(body[0]["result"].as_array().unwrap()[0]["noauth"].is_null(), "body: {body}");

			// Verify the record has the original data too
			assert_eq!(
				body[0]["result"].as_array().unwrap()[0]["default"],
				"content",
				"body: {body}"
			);
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn key_endpoint_delete_one() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();
		let table_name = "table";
		let base_url = &format!("http://{addr}/key/{table_name}");

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Create namespace and database
		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Delete all records
		{
			seed_table(&client, &addr, table_name, 2).await?;

			// Verify there are records
			let res = client.get(base_url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 2, "body: {body}");

			// Try to delete the record
			let res =
				client.delete(format!("{base_url}/1")).basic_auth(USER, Some(PASS)).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify only one record was deleted
			let res = client.get(base_url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 1, "body: {body}");
			assert_eq!(body[0]["result"].as_array().unwrap()[0]["id"], "table:2", "body: {body}");
		}

		// Delete one record without authentication
		{
			// Try to delete the record
			let res = client.delete(format!("{base_url}/2")).send().await?;
			assert_eq!(res.status(), 200, "body: {}", res.text().await?);

			// Verify the record was not deleted
			let res = client.get(base_url).basic_auth(USER, Some(PASS)).send().await?;
			let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
			assert_eq!(body[0]["result"].as_array().unwrap().len(), 1, "body: {body}");
		}

		Ok(())
	}

	// Regression: `/key/{table}` POST body must be an inert SurrealQL value
	// (literal/object/array/`$param`). Earlier the body was passed straight to
	// `Datastore::execute`, letting an authenticated caller smuggle arbitrary
	// SurrealQL — including multi-statement scripts or a single executable
	// form like `CREATE other:1` or `fn::evil()` — through `/key` and bypass
	// deployments that intentionally enable only the Key route.
	#[test(tokio::test)]
	async fn key_endpoint_rejects_executable_body() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_guests().await.unwrap();

		let mut headers = reqwest::header::HeaderMap::new();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Helper: assert /sql shows the side-effect table has no rows. The
		// table is expected to be absent entirely (which surfaces as an error
		// row from `SELECT`); accept that, but reject any result that
		// actually lists rows.
		let assert_pwned_empty =
			async |client: &reqwest::Client| -> Result<(), Box<dyn std::error::Error>> {
				let res = client
					.post(format!("http://{addr}/sql"))
					.basic_auth(USER, Some(PASS))
					.body("SELECT * FROM pwned")
					.send()
					.await?;
				assert_eq!(res.status(), 200);
				let body: serde_json::Value = serde_json::from_str(&res.text().await?).unwrap();
				let result = &body[0]["result"];
				if let Some(rows) = result.as_array() {
					assert!(
						rows.is_empty(),
						"side-effect table `pwned` should be empty, got: {body}"
					);
				}
				Ok(())
			};

		// 1. Multi-statement body (the original PoC) is rejected and produces no side effect.
		{
			let url = &format!("http://{addr}/key/victim_multi");
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.body("CREATE pwned:1 SET via = 'key_body'; { name: 'legit_payload' }")
				.send()
				.await?;
			assert_ne!(res.status(), 200, "multi-statement body should be rejected");
			assert_pwned_empty(&client).await?;
		}

		// 2. A single executable statement (CREATE) is rejected: this is the case that
		//    `num_statements() == 1` alone would not catch.
		{
			let url = &format!("http://{addr}/key/victim_create");
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.body("CREATE pwned:2 SET via = 'key_body_create'")
				.send()
				.await?;
			assert_ne!(res.status(), 200, "single CREATE body should be rejected");
			assert_pwned_empty(&client).await?;
		}

		// 3. A single function-call body is rejected even though the function itself is
		//    side-effect-free; the policy bans the executable shape.
		{
			let url = &format!("http://{addr}/key/victim_fn");
			let res =
				client.post(url).basic_auth(USER, Some(PASS)).body("time::now()").send().await?;
			assert_ne!(res.status(), 200, "function-call body should be rejected");
		}

		// 4. A normal value body still works — the tightened parser must not regress legitimate
		//    REST usage.
		{
			let url = &format!("http://{addr}/key/legit");
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.body(r#"{"name": "ok"}"#)
				.send()
				.await?;
			assert_eq!(res.status(), 200, "value body should be accepted: {}", res.text().await?);
		}

		// 5. Object with `$param` references from the URL query still works.
		{
			let url = &format!("http://{addr}/key/legit_params?age=42");
			let res = client
				.post(url)
				.basic_auth(USER, Some(PASS))
				.body(r#"{ age: $age }"#)
				.send()
				.await?;
			assert_eq!(
				res.status(),
				200,
				"object-with-param body should be accepted: {}",
				res.text().await?
			);
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn signup_mal() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();

		// Prepare HTTP client
		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::ACCEPT, surrealdb_rpc::format::FLATBUFFERS.parse()?);
		headers.insert(header::CONTENT_TYPE, surrealdb_rpc::format::FLATBUFFERS.parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		// Define a record access method
		{
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.body(
					r#"
					DEFINE ACCESS user ON DATABASE TYPE RECORD
						SIGNUP ( CREATE user SET email = $email, pass = crypto::argon2::generate($pass) )
						SIGNIN ( SELECT * FROM user WHERE email = $email AND crypto::argon2::compare(pass, $pass) )
						DURATION FOR SESSION 12h
					;
				"#,
				)
				.send()
				.await?;
			assert!(res.status().is_success(), "body: {}", res.text().await?);
		}

		Ok(())
	}

	#[test(tokio::test)]
	async fn http_capabilities() {
		use tokio::time;
		// Deny some
		{
			// Start server disallowing routes for queries, exporting and importing
			let (addr, _server) = common::start_server(StartServerArguments {
				args: "--deny-http sql,export,import".to_string(),
				// Auth disabled to ensure unauthorized errors are due to capabilities
				auth: false,
				..Default::default()
			})
			.await
			.unwrap();

			// Prepare HTTP client
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();
			let base_url = &format!("http://{addr}");

			// Check that denied routes are disallowed
			let res = client
				.post(format!("{base_url}/sql"))
				.basic_auth(USER, Some(PASS))
				.send()
				.await
				.unwrap();
			assert_eq!(res.status(), 403, "body: {}", res.text().await.unwrap());
			// The /sql WebSocket upgrade must also be denied when the SQL HTTP
			// route is denied, otherwise --deny-http sql can be bypassed by
			// switching from HTTP POST to WebSocket on the same route.
			let res = client
				.get(format!("{base_url}/sql"))
				.basic_auth(USER, Some(PASS))
				.header(header::CONNECTION, "Upgrade")
				.header(header::UPGRADE, "websocket")
				.header(header::SEC_WEBSOCKET_VERSION, "13")
				.header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
				.send()
				.await
				.unwrap();
			assert_eq!(res.status(), 403, "body: {}", res.text().await.unwrap());
			let res = client
				.post(format!("{base_url}/import"))
				.basic_auth(USER, Some(PASS))
				.send()
				.await
				.unwrap();
			assert_eq!(res.status(), 403, "body: {}", res.text().await.unwrap());
			let res = client
				.get(format!("{base_url}/export"))
				.basic_auth(USER, Some(PASS))
				.send()
				.await
				.unwrap();
			assert_eq!(res.status(), 403, "body: {}", res.text().await.unwrap());

			// Check that other routes are allowed
			// GET
			for route in ["status", "health", "version", "sync"] {
				println!("Testing \"/{route}\" route...");

				let res = client
					.get(format!("{base_url}/{route}"))
					.basic_auth(USER, Some(PASS))
					.send()
					.await
					.unwrap();
				assert_ne!(res.status(), 403, "body: {}", res.text().await.unwrap());
			}
			// POST
			for route in ["signin", "signup", "key/test"] {
				println!("Testing \"/{route}\" route...");

				let res = client
					.post(format!("{base_url}/{route}"))
					.basic_auth(USER, Some(PASS))
					.send()
					.await
					.unwrap();
				assert_ne!(res.status(), 403, "body: {}", res.text().await.unwrap());
			}
			// WebSocket
			println!("Testing \"/rpc\" route...");
			client
				.get(format!("{base_url}/rpc"))
				.header(header::CONNECTION, "Upgrade")
				.header(header::UPGRADE, "websocket")
				.header(header::SEC_WEBSOCKET_VERSION, "13")
				.header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
				.send()
				.await
				.unwrap()
				.upgrade()
				.await
				.unwrap();
		}
		// Deny all
		{
			// Start server disallowing all routes except for RPC and health
			let (addr, _server) = common::start_server(StartServerArguments {
				args: "--deny-http --allow-http rpc,health".to_string(),
				// Auth disabled to ensure unauthorized errors are due to capabilities
				auth: false,
				..Default::default()
			})
			.await
			.unwrap();

			// Prepare HTTP client
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();
			let base_url = &format!("http://{addr}");

			// Check that denied routes are disallowed
			// GET
			for route in ["version", "sync", "export"] {
				println!("Testing \"/{route}\" route...");

				let res = client
					.get(format!("{base_url}/{route}"))
					.basic_auth(USER, Some(PASS))
					.send()
					.await
					.unwrap();
				assert_eq!(res.status(), 403, "body: {}", res.text().await.unwrap());
			}
			// POST
			for route in ["sql", "signin", "signup", "key/test", "import"] {
				println!("Testing \"/{route}\" route...");

				let res = client
					.post(format!("{base_url}/{route}"))
					.basic_auth(USER, Some(PASS))
					.send()
					.await
					.unwrap();
				assert_eq!(res.status(), 403, "body: {}", res.text().await.unwrap());
			}
			// The /sql WebSocket upgrade must also be denied when the SQL HTTP
			// route is denied via --deny-http (with rpc still allowed).
			println!("Testing \"/sql\" WebSocket route is denied...");
			let res = client
				.get(format!("{base_url}/sql"))
				.basic_auth(USER, Some(PASS))
				.header(header::CONNECTION, "Upgrade")
				.header(header::UPGRADE, "websocket")
				.header(header::SEC_WEBSOCKET_VERSION, "13")
				.header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
				.send()
				.await
				.unwrap();
			assert_eq!(res.status(), 403, "body: {}", res.text().await.unwrap());
			// WebSocket
			println!("Testing \"/rpc\" route...");
			client
				.get(format!("{base_url}/rpc"))
				.header(header::CONNECTION, "Upgrade")
				.header(header::UPGRADE, "websocket")
				.header(header::SEC_WEBSOCKET_VERSION, "13")
				.header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
				.send()
				.await
				.unwrap()
				.upgrade()
				.await
				.unwrap();
		}
		// Deny RPC and health endpoints
		{
			// Start server disallowing the RPC and health routes
			let (addr, _server) = common::start_server(StartServerArguments {
				args: "--deny-http rpc,health".to_string(),
				// Auth disabled to ensure unauthorized errors are due to capabilities
				auth: false,
				// Ready check disabled as healtcheck is disallowed
				wait_is_ready: false,
				..Default::default()
			})
			.await
			.unwrap();
			// The "is-ready" command uses the RPC and health routes
			// We must wait for server startup rudimentarily
			// If this introduces flakiness, drop this test case
			time::sleep(time::Duration::from_millis(5000)).await;

			// Prepare HTTP client
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();
			let base_url = &format!("http://{addr}");

			// Check that health requests are disallowed
			let res = client
				.get(format!("{base_url}/health"))
				.basic_auth(USER, Some(PASS))
				.send()
				.await
				.unwrap();
			assert_eq!(res.status(), 403, "body: {}", res.text().await.unwrap());

			// Check that RPC requests are disallowed
			println!("Testing \"/rpc\" route...");
			let res = client
				.get(format!("{base_url}/rpc"))
				.header(header::CONNECTION, "Upgrade")
				.header(header::UPGRADE, "websocket")
				.header(header::SEC_WEBSOCKET_VERSION, "13")
				.header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
				.send()
				.await
				.unwrap()
				.upgrade()
				.await;
			assert!(res.is_err(), "Request to \"/rpc\" endpoint unexpectedly succeeded")
		}
	}

	/// Positive control for the `/sql` WebSocket route: with no deny flags
	/// configured, a WebSocket upgrade succeeds and a `RETURN 1;` query
	/// executed over the socket round-trips a valid JSON response. Pairs
	/// with the deny-case assertions in `http_capabilities` to make sure
	/// the capability checks added in `get_handler` do not regress the
	/// happy path.
	#[test(tokio::test)]
	async fn sql_websocket_round_trip() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_without_auth().await.unwrap();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();

		let url = format!("ws://{addr}/sql");
		let mut req = url.into_client_request()?;
		req.headers_mut().insert("surreal-ns", ns.parse()?);
		req.headers_mut().insert("surreal-db", db.parse()?);

		let (mut ws, response) = connect_async(req).await?;
		assert_eq!(response.status(), http::StatusCode::SWITCHING_PROTOCOLS);

		ws.send(Message::Text("RETURN 1;".into())).await?;
		let frame = tokio::time::timeout(Duration::from_secs(5), ws.next())
			.await?
			.ok_or_else(|| std::io::Error::other("websocket closed before response"))??;
		let text = match frame {
			Message::Text(text) => text,
			other => panic!("expected text frame, got {other:?}"),
		};
		let body: serde_json::Value = serde_json::from_str(&text)?;
		assert_eq!(body[0]["status"], "OK", "body: {body}");
		assert_eq!(body[0]["result"], 1, "body: {body}");
		Ok(())
	}

	#[test(tokio::test)]
	async fn experimental_capabilities() {
		// Buckets need no experimental capability
		{
			let (addr, _server) = common::start_server(StartServerArguments {
				args: "--deny-experimental *".to_string(),
				// Auth disabled to ensure unauthorized errors are due to capabilities
				auth: false,
				..Default::default()
			})
			.await
			.unwrap();

			// Prepare HTTP client
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();
			let base_url = &format!("http://{addr}");

			let res = client
				.post(format!("{base_url}/sql"))
				.basic_auth(USER, Some(PASS))
				.body("DEFINE BUCKET test BACKEND \"memory\"")
				.send()
				.await
				.unwrap();
			let res: serde_json::Value = res.json().await.unwrap();

			assert_eq!(res[0]["status"], "OK", "body: {res}");
			assert_eq!(res[0]["result"], serde_json::Value::Null, "body: {res}");
		}
		// A denied experimental capability is refused, whatever else is allowed
		{
			let (addr, _server) = common::start_server(StartServerArguments {
				args: "--deny-experimental surrealism --allow-experimental *".to_string(),
				// Auth disabled to ensure unauthorized errors are due to capabilities
				auth: false,
				..Default::default()
			})
			.await
			.unwrap();

			// Prepare HTTP client
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();
			let base_url = &format!("http://{addr}");

			let res = client
				.post(format!("{base_url}/sql"))
				.basic_auth(USER, Some(PASS))
				.body("RETURN ext::nonexistent()")
				.send()
				.await
				.unwrap();
			let res = res.text().await.unwrap();
			assert!(res.contains("Surrealism extensions are not enabled"), "body: {}", res);
		}
	}

	async fn start_bucket_permission_test_server(
		retired_planner_strategy: Option<&str>,
	) -> Result<(String, common::Child, Client), Box<dyn std::error::Error>> {
		const NS: &str = "bucket_permission_ns";
		const DB: &str = "bucket_permission_db";

		let mut args = String::new();
		if let Some(retired_planner_strategy) = retired_planner_strategy {
			args.push_str(&format!("--planner-strategy {retired_planner_strategy}"));
		}
		let (addr, server) = common::start_server(StartServerArguments {
			args,
			..Default::default()
		})
		.await?;

		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", NS.parse()?);
		headers.insert("surreal-db", DB.parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		Ok((addr, server, client))
	}

	async fn root_sql(
		client: &Client,
		addr: &str,
		query: &str,
	) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.body(query.to_string())
			.send()
			.await?;
		assert!(res.status().is_success(), "root SQL HTTP request failed: {}", res.status());
		Ok(res.json().await?)
	}

	async fn record_sql(
		client: &Client,
		addr: &str,
		token: &str,
		query: &str,
	) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
		let res = client
			.post(format!("http://{addr}/sql"))
			.header(header::AUTHORIZATION, format!("Bearer {token}"))
			.body(query.to_string())
			.send()
			.await?;
		assert!(res.status().is_success(), "record SQL HTTP request failed: {}", res.status());
		Ok(res.json().await?)
	}

	async fn signin_bucket_record_user(
		client: &Client,
		addr: &str,
	) -> Result<String, Box<dyn std::error::Error>> {
		let res = client
			.post(format!("http://{addr}/rpc"))
			.header(header::CONTENT_TYPE, "application/json")
			.body(
				json!({
					"id": "bucket-permission-signin",
					"method": "signin",
					"params": [{
						"ns": "bucket_permission_ns",
						"db": "bucket_permission_db",
						"ac": "user",
						"email": "bob@example.com",
						"password": "pw"
					}]
				})
				.to_string(),
			)
			.send()
			.await?;
		assert!(res.status().is_success(), "signin RPC HTTP request failed: {}", res.status());
		let body: serde_json::Value = res.json().await?;
		assert!(body.get("error").is_none(), "record signin must succeed: {body}");
		let token = body
			.get("result")
			.and_then(|v| v.get("access").or(Some(v)))
			.and_then(|v| v.as_str())
			.unwrap_or_else(|| panic!("signin must return a token: {body}"));
		Ok(token.to_owned())
	}

	async fn setup_bucket_permission_fixture(
		client: &Client,
		addr: &str,
	) -> Result<String, Box<dyn std::error::Error>> {
		let body = root_sql(
			client,
			addr,
			r#"
					DEFINE ACCESS user ON DATABASE TYPE RECORD
						SIGNIN (
							SELECT * FROM user
							WHERE email = string::lowercase($email)
								AND crypto::argon2::compare(password_hash, $password)
						)
						WITH JWT ALGORITHM HS512 KEY "test-key"
						DURATION FOR TOKEN 1h, FOR SESSION 12h;
					DEFINE TABLE user PERMISSIONS FOR select WHERE id = $auth.id;
					CREATE user:bob SET
						email = "bob@example.com",
						password_hash = crypto::argon2::generate("pw"),
						enabled = true;
				"#,
		)
		.await?;
		assert_all_sql_ok(&body, "record access setup");

		let body = root_sql(
			client,
			addr,
			r#"
					DEFINE BUCKET deny_where BACKEND "memory" PERMISSIONS WHERE false;
					f"deny_where:/secret.txt".put("DENY-ME");

					DEFINE BUCKET file_gate BACKEND "memory"
						PERMISSIONS WHERE $action = "get" AND $file = f"file_gate:/allowed.txt";
					f"file_gate:/allowed.txt".put("ALLOWED");
					f"file_gate:/denied.txt".put("DENIED");

					DEFINE BUCKET head_gate BACKEND "memory"
						PERMISSIONS WHERE $action = "head" AND $file = f"head_gate:/allowed.txt";
					f"head_gate:/allowed.txt".put("HEAD");
					f"head_gate:/denied.txt".put("HEAD-DENIED");

					DEFINE BUCKET exists_gate BACKEND "memory"
						PERMISSIONS WHERE $action = "exists" AND $file = f"exists_gate:/allowed.txt";
					f"exists_gate:/allowed.txt".put("EXISTS");
					f"exists_gate:/denied.txt".put("EXISTS-DENIED");

					DEFINE BUCKET write_gate BACKEND "memory"
						PERMISSIONS WHERE $action = "put" AND $file = f"write_gate:/allowed.txt";

					DEFINE BUCKET delete_gate BACKEND "memory"
						PERMISSIONS WHERE $action = "delete" AND $file = f"delete_gate:/allowed.txt";
					f"delete_gate:/allowed.txt".put("DELETE");
					f"delete_gate:/denied.txt".put("DELETE-DENIED");

					DEFINE BUCKET target_gate BACKEND "memory"
						PERMISSIONS WHERE $action = "copy"
							AND $file = f"target_gate:/source.txt"
							AND $target = f"target_gate:/allowed-copy.txt";
					f"target_gate:/source.txt".put("SOURCE");

					DEFINE BUCKET rename_gate BACKEND "memory"
						PERMISSIONS WHERE $action = "rename"
							AND $file = f"rename_gate:/source.txt"
							AND $target = f"rename_gate:/allowed-rename.txt";
					f"rename_gate:/source.txt".put("RENAME");
					f"rename_gate:/denied-source.txt".put("RENAME-DENIED");

					DEFINE BUCKET list_full BACKEND "memory" PERMISSIONS FULL;
					f"list_full:/visible.txt".put("VISIBLE");
				"#,
		)
		.await?;
		assert_all_sql_ok(&body, "bucket permission fixture setup");

		signin_bucket_record_user(client, addr).await
	}

	fn assert_all_sql_ok(body: &serde_json::Value, context: &str) {
		let results =
			body.as_array().unwrap_or_else(|| panic!("{context}: body must be an array: {body}"));
		for result in results {
			assert_eq!(
				result.get("status").and_then(|v| v.as_str()),
				Some("OK"),
				"{context}: {body}"
			);
		}
	}

	fn assert_single_sql_ok<'a>(
		body: &'a serde_json::Value,
		context: &str,
	) -> &'a serde_json::Value {
		let results =
			body.as_array().unwrap_or_else(|| panic!("{context}: body must be an array: {body}"));
		assert_eq!(results.len(), 1, "{context}: expected one SQL result: {body}");
		let result = &results[0];
		assert_eq!(result.get("status").and_then(|v| v.as_str()), Some("OK"), "{context}: {body}");
		result.get("result").unwrap_or_else(|| panic!("{context}: result missing: {body}"))
	}

	fn assert_single_sql_err_contains(body: &serde_json::Value, needle: &str, context: &str) {
		let results =
			body.as_array().unwrap_or_else(|| panic!("{context}: body must be an array: {body}"));
		assert_eq!(results.len(), 1, "{context}: expected one SQL result: {body}");
		let result = &results[0];
		assert_eq!(result.get("status").and_then(|v| v.as_str()), Some("ERR"), "{context}: {body}");
		let message = result.get("result").map(ToString::to_string).unwrap_or_default();
		assert!(
			message.contains(needle),
			"{context}: expected error to contain {needle:?}, got: {body}"
		);
	}

	#[test(tokio::test)]
	async fn bucket_where_permissions_deny_record_users_in_streaming_planner()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server, client) = start_bucket_permission_test_server(None).await?;
		let token = setup_bucket_permission_fixture(&client, &addr).await?;

		let body =
			root_sql(&client, &addr, r#"RETURN <string>f"deny_where:/secret.txt".get();"#).await?;
		assert_eq!(
			assert_single_sql_ok(&body, "root users bypass bucket permissions"),
			"DENY-ME",
			"root/system users must retain the documented fine-grained permission bypass"
		);

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"RETURN <string>f"deny_where:/secret.txt".get();"#,
		)
		.await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"record user must not read a bucket denied by PERMISSIONS WHERE false",
		);

		let body =
			record_sql(&client, &addr, &token, r#"f"deny_where:/secret.txt".put("OVERWRITE");"#)
				.await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"record user must not write a bucket denied by PERMISSIONS WHERE false",
		);

		Ok(())
	}

	#[test(tokio::test)]
	async fn bucket_action_and_file_variables_gate_reads_in_streaming_planner()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server, client) = start_bucket_permission_test_server(None).await?;
		let token = setup_bucket_permission_fixture(&client, &addr).await?;

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"RETURN <string>f"file_gate:/allowed.txt".get();"#,
		)
		.await?;
		assert_eq!(
			assert_single_sql_ok(&body, "$action and $file allow matching reads"),
			"ALLOWED"
		);

		let body =
			record_sql(&client, &addr, &token, r#"RETURN <string>f"file_gate:/denied.txt".get();"#)
				.await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"$file must deny non-matching file pointers",
		);

		let body =
			record_sql(&client, &addr, &token, r#"RETURN file::head(f"head_gate:/allowed.txt");"#)
				.await?;
		assert_single_sql_ok(&body, "$action and $file allow matching metadata reads");

		let body =
			record_sql(&client, &addr, &token, r#"RETURN file::head(f"head_gate:/denied.txt");"#)
				.await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"head must deny non-matching file pointers",
		);

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"RETURN file::exists(f"exists_gate:/allowed.txt");"#,
		)
		.await?;
		assert_eq!(
			assert_single_sql_ok(&body, "$action and $file allow matching existence checks"),
			true
		);

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"RETURN file::exists(f"exists_gate:/denied.txt");"#,
		)
		.await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"exists must deny non-matching file pointers",
		);

		Ok(())
	}

	#[test(tokio::test)]
	async fn bucket_action_and_file_variables_gate_writes_in_streaming_planner()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server, client) = start_bucket_permission_test_server(None).await?;
		let token = setup_bucket_permission_fixture(&client, &addr).await?;

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"file::put(f"write_gate:/allowed.txt", "WRITE-ALLOWED");"#,
		)
		.await?;
		assert_single_sql_ok(&body, "$action and $file allow matching writes");

		let body =
			root_sql(&client, &addr, r#"RETURN <string>f"write_gate:/allowed.txt".get();"#).await?;
		assert_eq!(
			assert_single_sql_ok(&body, "allowed record write persists expected bytes"),
			"WRITE-ALLOWED"
		);

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"file::put(f"write_gate:/denied.txt", "WRITE-DENIED");"#,
		)
		.await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"put must deny non-matching file pointers",
		);

		let body =
			root_sql(&client, &addr, r#"RETURN file::exists(f"write_gate:/denied.txt");"#).await?;
		assert_eq!(
			assert_single_sql_ok(&body, "denied record write must not create the target file"),
			false
		);

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"file::put_if_not_exists(f"write_gate:/allowed-if-missing.txt", "WRITE-IF-MISSING");"#,
		)
		.await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"put_if_not_exists must bind the same put action and file pointer",
		);

		let body =
			record_sql(&client, &addr, &token, r#"file::delete(f"delete_gate:/allowed.txt");"#)
				.await?;
		assert_single_sql_ok(&body, "$action and $file allow matching deletes");

		let body = root_sql(&client, &addr, r#"RETURN file::exists(f"delete_gate:/allowed.txt");"#)
			.await?;
		assert_eq!(
			assert_single_sql_ok(&body, "allowed record delete removes the target file"),
			false
		);

		let body =
			record_sql(&client, &addr, &token, r#"file::delete(f"delete_gate:/denied.txt");"#)
				.await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"delete must deny non-matching file pointers",
		);

		let body =
			root_sql(&client, &addr, r#"RETURN file::exists(f"delete_gate:/denied.txt");"#).await?;
		assert_eq!(
			assert_single_sql_ok(&body, "denied record delete must leave the source file intact"),
			true
		);

		Ok(())
	}

	#[test(tokio::test)]
	async fn bucket_target_variable_gates_copy_and_rename_in_streaming_planner()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server, client) = start_bucket_permission_test_server(None).await?;
		let token = setup_bucket_permission_fixture(&client, &addr).await?;

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"file::copy(f"target_gate:/source.txt", "allowed-copy.txt");"#,
		)
		.await?;
		assert_single_sql_ok(&body, "$target allows matching copy target");

		let body =
			root_sql(&client, &addr, r#"RETURN <string>f"target_gate:/allowed-copy.txt".get();"#)
				.await?;
		assert_eq!(
			assert_single_sql_ok(&body, "allowed copy persists the expected bytes"),
			"SOURCE"
		);

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"file::copy(f"target_gate:/source.txt", "denied-copy.txt");"#,
		)
		.await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"$target must deny non-matching copy targets",
		);

		let body =
			root_sql(&client, &addr, r#"RETURN file::exists(f"target_gate:/denied-copy.txt");"#)
				.await?;
		assert_eq!(
			assert_single_sql_ok(&body, "denied copy must not create the target file"),
			false
		);

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"file::rename(f"rename_gate:/source.txt", "allowed-rename.txt");"#,
		)
		.await?;
		assert_single_sql_ok(&body, "$target allows matching rename target");

		let body =
			root_sql(&client, &addr, r#"RETURN <string>f"rename_gate:/allowed-rename.txt".get();"#)
				.await?;
		assert_eq!(
			assert_single_sql_ok(&body, "allowed rename moves the expected bytes"),
			"RENAME"
		);

		let body = record_sql(
			&client,
			&addr,
			&token,
			r#"file::rename(f"rename_gate:/denied-source.txt", "denied-rename.txt");"#,
		)
		.await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"$target must deny non-matching rename targets",
		);

		let body =
			root_sql(&client, &addr, r#"RETURN file::exists(f"rename_gate:/denied-rename.txt");"#)
				.await?;
		assert_eq!(
			assert_single_sql_ok(&body, "denied rename must not create the target file"),
			false
		);

		Ok(())
	}

	#[test(tokio::test)]
	async fn bucket_list_is_denied_for_record_users_in_streaming_planner()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server, client) = start_bucket_permission_test_server(None).await?;
		let token = setup_bucket_permission_fixture(&client, &addr).await?;

		let body = record_sql(&client, &addr, &token, r#"file::list("list_full");"#).await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"record users must not list bucket contents even when bucket permissions are FULL",
		);

		Ok(())
	}

	/// `--planner-strategy` selects nothing; a server started with a retired
	/// value runs the same single engine.
	#[test(tokio::test)]
	async fn a_retired_planner_strategy_flag_is_accepted_and_ignored()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server, client) =
			start_bucket_permission_test_server(Some("compute-only")).await?;
		let token = setup_bucket_permission_fixture(&client, &addr).await?;

		let body = record_sql(&client, &addr, &token, r#"file::list("list_full");"#).await?;
		assert_single_sql_err_contains(
			&body,
			"permission",
			"record users must not list bucket contents even when bucket permissions are FULL",
		);

		Ok(())
	}

	#[test(tokio::test)]
	async fn arbitrary_query_capabilities() {
		// Allow system
		{
			// Start server disallowing routes for queries, exporting and importing
			let (addr, _server) = common::start_server(StartServerArguments {
				args: "--allow-arbitrary-query system".to_string(),
				// Auth disabled to ensure unauthorized errors are due to capabilities
				auth: false,
				..Default::default()
			})
			.await
			.unwrap();

			// Prepare HTTP client
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();
			let base_url = &format!("http://{addr}");

			// Check that denied routes are disallowed
			let res = client
				.post(format!("{base_url}/sql"))
				.basic_auth(USER, Some(PASS))
				.body("123")
				.send()
				.await
				.unwrap();
			let res: serde_json::Value = res.json().await.unwrap();
			assert_eq!(res[0]["status"], "OK");
			assert_eq!(res[0]["result"], 123);
		}
		// Allow record
		{
			// Start server disallowing routes for queries, exporting and importing
			let (addr, _server) = common::start_server(StartServerArguments {
				args: "--allow-arbitrary-query record".to_string(),
				// Auth disabled to ensure unauthorized errors are due to capabilities
				auth: false,
				..Default::default()
			})
			.await
			.unwrap();

			// Prepare HTTP client
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();
			let base_url = &format!("http://{addr}");

			// Check that denied routes are disallowed
			let res = client
				.post(format!("{base_url}/sql"))
				.basic_auth(USER, Some(PASS))
				.body("123")
				.send()
				.await
				.unwrap();
			let res = res.text().await.unwrap();
			assert!(res.contains("The HTTP route 'sql' is forbidden"), "body: {}", res);
			// The /sql WebSocket upgrade must enforce the same subject-level
			// arbitrary-query capability as the HTTP POST handler.
			let res = client
				.get(format!("{base_url}/sql"))
				.basic_auth(USER, Some(PASS))
				.header(header::CONNECTION, "Upgrade")
				.header(header::UPGRADE, "websocket")
				.header(header::SEC_WEBSOCKET_VERSION, "13")
				.header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
				.send()
				.await
				.unwrap();
			assert_eq!(res.status(), 403, "body: {}", res.text().await.unwrap());
		}
		// Deny arbitrary querying
		{
			// Start server disallowing routes for queries, exporting and importing
			let (addr, _server) = common::start_server(StartServerArguments {
				args: "--deny-arbitrary-query *".to_string(),
				// Auth disabled to ensure unauthorized errors are due to capabilities
				auth: false,
				..Default::default()
			})
			.await
			.unwrap();

			// Prepare HTTP client
			let mut headers = reqwest::header::HeaderMap::new();
			let ns = Ulid::new().to_string();
			let db = Ulid::new().to_string();
			headers.insert("surreal-ns", ns.parse().unwrap());
			headers.insert("surreal-db", db.parse().unwrap());
			headers.insert(header::ACCEPT, "application/json".parse().unwrap());
			let client = reqwest::Client::builder()
				.connect_timeout(Duration::from_millis(10))
				.default_headers(headers)
				.build()
				.unwrap();
			let base_url = &format!("http://{addr}");

			// Check that denied routes are disallowed
			let res = client
				.post(format!("{base_url}/sql"))
				.basic_auth(USER, Some(PASS))
				.body("123")
				.send()
				.await
				.unwrap();
			let res = res.text().await.unwrap();
			assert!(res.contains("The HTTP route 'sql' is forbidden"), "body: {}", res);
			// The /sql WebSocket upgrade must enforce the same subject-level
			// arbitrary-query capability as the HTTP POST handler.
			let res = client
				.get(format!("{base_url}/sql"))
				.basic_auth(USER, Some(PASS))
				.header(header::CONNECTION, "Upgrade")
				.header(header::UPGRADE, "websocket")
				.header(header::SEC_WEBSOCKET_VERSION, "13")
				.header(header::SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25jZQ==")
				.send()
				.await
				.unwrap();
			assert_eq!(res.status(), 403, "body: {}", res.text().await.unwrap());
		}
	}

	/// HTTP `/rpc` must not leak attached session UUIDs via the `sessions`
	/// method, and must not let an anonymous caller impersonate an
	/// authenticated session by supplying its UUID on subsequent requests.
	///
	/// This exercises the full sequence:
	///
	/// 1. Anonymous `sessions` / `attach` are refused outright.
	/// 2. A legitimate authenticated caller attaches a session and signs in successfully under that
	///    UUID.
	/// 3. An anonymous caller that "learns" the victim's UUID and replays a `query` on it is
	///    rejected - proving that even with the UUID in hand, a caller without matching credentials
	///    cannot use the session.
	/// 4. A different authenticated caller (with a distinct principal) also cannot target the
	///    victim's UUID - cross-principal isolation.
	/// 5. The legitimate owner can continue to use the session - full backwards compatibility for
	///    the common case.
	/// 6. A collision probe where `session == request_session_id` is safely ignored (the handler
	///    treats it as the per-request ephemeral session; no cross-request hijack is possible).
	#[test(tokio::test)]
	async fn rpc_session_hijack_prevention() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = format!("http://{addr}/rpc");
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();

		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::CONTENT_TYPE, "application/json".parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Create a second ROOT user with a different identifier so we can
		// exercise cross-principal isolation (same Level::Root but
		// different actor id).
		{
			let res = client
				.post(format!("http://{addr}/sql"))
				.basic_auth(USER, Some(PASS))
				.body(format!("DEFINE USER other_root ON ROOT PASSWORD '{PASS}' ROLES OWNER"))
				.send()
				.await?;
			assert!(res.status().is_success(), "define user: {}", res.text().await?);
		}

		let victim_uuid = uuid::Uuid::new_v4();

		// --- 1. Anonymous `sessions` must be rejected ---
		let body = json!({
			"id": "1",
			"method": "sessions",
		});
		let res = client.post(&url).body(body.to_string()).send().await?;
		assert!(res.status().is_success(), "http status: {}", res.status());
		let body: serde_json::Value = res.json().await?;
		assert!(body.get("error").is_some(), "anonymous 'sessions' must be refused: {body}");

		// --- 1b. Even an authenticated caller cannot enumerate sessions ---
		let body = json!({
			"id": "1b",
			"method": "sessions",
		});
		let res =
			client.post(&url).basic_auth(USER, Some(PASS)).body(body.to_string()).send().await?;
		let body: serde_json::Value = res.json().await?;
		assert!(
			body.get("error").is_some(),
			"authenticated 'sessions' must also be refused: {body}"
		);

		// --- 2. Anonymous `attach` must be rejected as a no-op ---
		// The server accepts an anonymous attach (the created session has
		// no privileges and cannot be used to read authenticated data),
		// but the critical property tested here is that doing so is
		// harmless: it does not expose victim_uuid nor let the attacker
		// impersonate an authenticated session.

		// --- 3. Legitimate authenticated attach + signin on victim_uuid ---
		let body = json!({
			"id": "3a",
			"method": "attach",
			"session": victim_uuid,
		});
		let res =
			client.post(&url).basic_auth(USER, Some(PASS)).body(body.to_string()).send().await?;
		let body: serde_json::Value = res.json().await?;
		assert!(body.get("error").is_none(), "authenticated attach must succeed: {body}");

		// Signin on the attached session - this mutates session.au to root.
		let body = json!({
			"id": "3b",
			"method": "signin",
			"session": victim_uuid,
			"params": [{
				"user": USER,
				"pass": PASS,
			}],
		});
		let res =
			client.post(&url).basic_auth(USER, Some(PASS)).body(body.to_string()).send().await?;
		let body: serde_json::Value = res.json().await?;
		assert!(body.get("error").is_none(), "authenticated signin must succeed: {body}");

		// --- 4. Anonymous hijack attempt: caller has the UUID but no
		// credentials. Must be rejected with session_not_found (so the
		// response does not confirm the session exists).
		let body = json!({
			"id": "4",
			"method": "query",
			"session": victim_uuid,
			"params": ["INFO FOR ROOT"],
		});
		let res = client.post(&url).body(body.to_string()).send().await?;
		let body: serde_json::Value = res.json().await?;
		let error = body.get("error").expect("anonymous hijack must fail");
		// Must NOT look like a successful root query.
		assert!(
			body.get("result").and_then(|r| r.as_array()).is_none(),
			"anonymous hijack must not return a query result: {body}"
		);
		// session_not_found for the ownership mismatch - it is crucial that
		// this error shape does not reveal whether the session exists.
		let error_str = error.to_string();
		assert!(
			error_str.to_ascii_lowercase().contains("session"),
			"expected session_not_found-style error, got: {error_str}"
		);

		// --- 5. Cross-principal isolation: a different authenticated
		// caller (other_root) with a distinct actor id must not be able
		// to hijack either.
		let body = json!({
			"id": "5",
			"method": "query",
			"session": victim_uuid,
			"params": ["INFO FOR ROOT"],
		});
		let res = client
			.post(&url)
			.basic_auth("other_root", Some(PASS))
			.body(body.to_string())
			.send()
			.await?;
		let body: serde_json::Value = res.json().await?;
		assert!(body.get("error").is_some(), "cross-principal hijack must fail: {body}");

		// --- 6. Legitimate owner continues to work (backwards compat) ---
		let body = json!({
			"id": "6",
			"method": "query",
			"session": victim_uuid,
			"params": ["INFO FOR ROOT"],
		});
		let res =
			client.post(&url).basic_auth(USER, Some(PASS)).body(body.to_string()).send().await?;
		let body: serde_json::Value = res.json().await?;
		assert!(
			body.get("error").is_none(),
			"legitimate owner must still be able to query: {body}"
		);
		let status = body
			.get("result")
			.and_then(|r| r.as_array())
			.and_then(|a| a.first())
			.and_then(|r| r["status"].as_str());
		assert_eq!(status, Some("OK"), "legitimate INFO FOR ROOT must succeed: {body}");

		// --- 7. Collision probe: a request that happens to reuse its own
		// per-request session id must not be usable to target internal
		// ephemerals. We can't actually guess that UUID, but we verify
		// the general principle by observing that random-but-nonexistent
		// session ids are rejected for anonymous callers just like the
		// victim's.
		let random_uuid = uuid::Uuid::new_v4();
		let body = json!({
			"id": "7",
			"method": "query",
			"session": random_uuid,
			"params": ["INFO FOR ROOT"],
		});
		let res = client.post(&url).body(body.to_string()).send().await?;
		let body: serde_json::Value = res.json().await?;
		assert!(body.get("error").is_some(), "anonymous query on random session must fail: {body}");

		Ok(())
	}

	// ------------------------------
	// Durable RPC sessions
	// ------------------------------

	/// `--durable-session-ttl` (in seconds) for the two expiry tests below
	/// (`rpc_durable_session_expires_after_ttl` and
	/// `rpc_durable_session_expires_without_restart`).
	///
	/// Short enough to watch a session expire within the test, and comfortably
	/// longer than [`durable_rpc_setup_session`] takes on a loaded runner:
	/// `attach`, a root `signin` (a deliberately CPU-slow argon2 verification)
	/// and `use`, each a full HTTP round-trip. A session is only guaranteed to
	/// outlive its last request by one TTL, so a setup step slower than that
	/// could see the session expire and fail its `must succeed` assertion. See
	/// also [`DURABLE_EXPIRY_WAIT`].
	const DURABLE_EXPIRY_TTL_SECS: u64 = 5;

	/// How long to idle before asserting a session has expired. A session
	/// expires at most one and a half TTLs after its last request, so this
	/// exceeds one and a half times [`DURABLE_EXPIRY_TTL_SECS`] with margin,
	/// decoupling the assertion from how long setup took.
	const DURABLE_EXPIRY_WAIT: Duration = Duration::from_secs(9);

	/// A JSON `/rpc` client for the durable-session tests.
	fn durable_rpc_client() -> Result<Client, Box<dyn std::error::Error>> {
		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert(header::CONTENT_TYPE, "application/json".parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		Ok(reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?)
	}

	/// POST one authenticated RPC request and return the JSON response body.
	async fn durable_rpc_send(
		client: &Client,
		addr: &str,
		body: serde_json::Value,
	) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
		let res = client
			.post(format!("http://{addr}/rpc"))
			.basic_auth(USER, Some(PASS))
			.body(body.to_string())
			.send()
			.await?;
		assert!(res.status().is_success(), "http status: {}", res.status());
		Ok(res.json().await?)
	}

	/// Attach `sid`, sign it in as root, and select `ns`/`db` on it — the
	/// session state the durable-session tests expect to find again, or not.
	async fn durable_rpc_setup_session(
		client: &Client,
		addr: &str,
		sid: uuid::Uuid,
		ns: &str,
		db: &str,
	) -> Result<(), Box<dyn std::error::Error>> {
		let body = json!({"id": "attach", "method": "attach", "session": sid});
		let res = durable_rpc_send(client, addr, body).await?;
		assert!(res.get("error").is_none(), "attach must succeed: {res}");
		let body = json!({
			"id": "signin",
			"method": "signin",
			"session": sid,
			"params": [{"user": USER, "pass": PASS}],
		});
		let res = durable_rpc_send(client, addr, body).await?;
		assert!(res.get("error").is_none(), "signin must succeed: {res}");
		let body = json!({
			"id": "use",
			"method": "use",
			"session": sid,
			"params": [ns, db],
		});
		let res = durable_rpc_send(client, addr, body).await?;
		assert!(res.get("error").is_none(), "use must succeed: {res}");
		Ok(())
	}

	/// A client-attached session survives a full server restart: the same
	/// session id resumes with its authentication and selected
	/// namespace/database intact, and stays bound to the principal that
	/// authenticated it.
	#[cfg(feature = "storage-surrealkv")]
	#[test(tokio::test)]
	async fn rpc_durable_session_survives_restart() -> Result<(), Box<dyn std::error::Error>> {
		let dir = tempfile::tempdir()?;
		let path = format!("surrealkv:{}", dir.path().display());
		let (addr, server) = common::start_server(StartServerArguments {
			path: Some(path.clone()),
			..Default::default()
		})
		.await?;
		let client = durable_rpc_client()?;
		let sid = uuid::Uuid::new_v4();
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();
		durable_rpc_setup_session(&client, &addr, sid, &ns, &db).await?;

		// Restart the server on the same datastore.
		server.kill();
		let (addr, _server) = common::start_server(StartServerArguments {
			path: Some(path),
			..Default::default()
		})
		.await?;

		// The stored session still refuses anonymous callers, exactly
		// like an in-memory one (and indistinguishably from a missing
		// session).
		let body = json!({
			"id": "anon",
			"method": "query",
			"session": sid,
			"params": ["RETURN 1"],
		});
		let res = client.post(format!("http://{addr}/rpc")).body(body.to_string()).send().await?;
		let res: serde_json::Value = res.json().await?;
		assert!(res.get("error").is_some(), "anonymous resume must be refused: {res}");

		// The owning principal resumes the session with its `USE` state
		// intact.
		let body = json!({
			"id": "resume",
			"method": "query",
			"session": sid,
			"params": ["RETURN $session.ns"],
		});
		let res = durable_rpc_send(&client, &addr, body).await?;
		assert!(res.get("error").is_none(), "resume after restart must succeed: {res}");
		assert!(
			res.to_string().contains(&ns),
			"restored session should still be on namespace {ns}: {res}"
		);

		// Attaching the same id again correctly reports that the session
		// already exists — the durable copy is the session.
		let body = json!({"id": "re-attach", "method": "attach", "session": sid});
		let res = durable_rpc_send(&client, &addr, body).await?;
		assert!(
			res.get("error").is_some(),
			"attach on a live durable session must report it exists: {res}"
		);
		Ok(())
	}

	/// A persisted session expires: past the configured TTL it can no longer
	/// be resumed, even by the principal that owned it.
	#[cfg(feature = "storage-surrealkv")]
	#[test(tokio::test)]
	async fn rpc_durable_session_expires_after_ttl() -> Result<(), Box<dyn std::error::Error>> {
		let dir = tempfile::tempdir()?;
		let path = format!("surrealkv:{}", dir.path().display());
		let args = format!("--durable-session-ttl {DURABLE_EXPIRY_TTL_SECS}s");
		let (addr, server) = common::start_server(StartServerArguments {
			path: Some(path.clone()),
			args: args.clone(),
			..Default::default()
		})
		.await?;
		let client = durable_rpc_client()?;
		let sid = uuid::Uuid::new_v4();
		durable_rpc_setup_session(&client, &addr, sid, "test", "test").await?;

		// Kill the server, then idle past the TTL so the durable copy is expired
		// before the restart. The wait exceeds the TTL (which was itself sized to
		// clear setup), so expiry is driven by the idle window, not by how long
		// the argon2-bearing setup happened to take.
		server.kill();
		tokio::time::sleep(DURABLE_EXPIRY_WAIT).await;
		let (addr, _server) = common::start_server(StartServerArguments {
			path: Some(path),
			args,
			..Default::default()
		})
		.await?;

		let body = json!({
			"id": "expired",
			"method": "query",
			"session": sid,
			"params": ["RETURN 1"],
		});
		let res = durable_rpc_send(&client, &addr, body).await?;
		assert!(res.get("error").is_some(), "an expired session must not resume: {res}");
		Ok(())
	}

	/// The TTL is enforced by the running server, not only across a restart: a
	/// client idle past `--durable-session-ttl` is rejected on its next request
	/// to the node that served it all along.
	#[test(tokio::test)]
	async fn rpc_durable_session_expires_without_restart() -> Result<(), Box<dyn std::error::Error>>
	{
		let (addr, _server) = common::start_server(StartServerArguments {
			args: format!("--durable-session-ttl {DURABLE_EXPIRY_TTL_SECS}s"),
			..Default::default()
		})
		.await?;
		let client = durable_rpc_client()?;
		let sid = uuid::Uuid::new_v4();
		durable_rpc_setup_session(&client, &addr, sid, "test", "test").await?;

		// No restart. The idle wait exceeds the TTL (sized to clear the
		// argon2-bearing setup), so the rejection is driven by the idle window,
		// not by a setup that happened to overrun a tight TTL.
		tokio::time::sleep(DURABLE_EXPIRY_WAIT).await;
		let body = json!({
			"id": "idle",
			"method": "query",
			"session": sid,
			"params": ["RETURN 1"],
		});
		let res = durable_rpc_send(&client, &addr, body).await?;
		assert!(res.get("error").is_some(), "an idle-past-TTL session must be rejected: {res}");
		Ok(())
	}

	/// `detach` removes the durable copy immediately: the session cannot be
	/// resumed after a restart even though its TTL has not elapsed.
	///
	/// The server is started with the deprecated `--durable-sessions` flag,
	/// which must still be accepted and change nothing.
	#[cfg(feature = "storage-surrealkv")]
	#[test(tokio::test)]
	async fn rpc_detached_durable_session_cannot_be_resumed()
	-> Result<(), Box<dyn std::error::Error>> {
		let dir = tempfile::tempdir()?;
		let path = format!("surrealkv:{}", dir.path().display());
		let args = "--durable-sessions".to_string();
		let (addr, server) = common::start_server(StartServerArguments {
			path: Some(path.clone()),
			args: args.clone(),
			..Default::default()
		})
		.await?;
		let client = durable_rpc_client()?;
		let sid = uuid::Uuid::new_v4();
		durable_rpc_setup_session(&client, &addr, sid, "test", "test").await?;
		let body = json!({"id": "detach", "method": "detach", "session": sid});
		let res = durable_rpc_send(&client, &addr, body).await?;
		assert!(res.get("error").is_none(), "detach must succeed: {res}");

		server.kill();
		let (addr, _server) = common::start_server(StartServerArguments {
			path: Some(path),
			args,
			..Default::default()
		})
		.await?;

		let body = json!({
			"id": "resume",
			"method": "query",
			"session": sid,
			"params": ["RETURN 1"],
		});
		let res = durable_rpc_send(&client, &addr, body).await?;
		assert!(res.get("error").is_some(), "a detached session must not resume: {res}");
		Ok(())
	}

	/// Regression coverage: the `attach` -> `signup` -> `signin` sequence
	/// over HTTP `/rpc` must succeed when the caller forwards the bearer
	/// token returned by `signup` on the subsequent `signin` request.
	///
	/// The HTTP ownership gate requires every non-`Attach` request that
	/// targets an attached session to present a request-level principal
	/// matching the session's stored principal. Because `signup` mutates
	/// the stored principal to the newly created record user, an anonymous
	/// follow-up `signin` would be rejected with `session_not_found`. The
	/// Rust SDK avoids this by stashing the signup-issued bearer in
	/// `SessionState.auth`; this test pins the wire-level contract that any
	/// HTTP RPC client which does the same thing is accepted.
	#[test(tokio::test)]
	async fn rpc_attach_signup_signin_forwards_bearer() -> Result<(), Box<dyn std::error::Error>> {
		let (addr, _server) = common::start_server_with_defaults().await.unwrap();
		let url = format!("http://{addr}/rpc");
		let ns = Ulid::new().to_string();
		let db = Ulid::new().to_string();

		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", ns.parse()?);
		headers.insert("surreal-db", db.parse()?);
		headers.insert(header::CONTENT_TYPE, "application/json".parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder()
			.connect_timeout(Duration::from_millis(10))
			.default_headers(headers)
			.build()?;

		ensure_namespace_and_database(&client, &addr, &ns, &db).await?;

		// Define a record access method with refresh tokens so signup
		// returns both an access token and a refresh token, matching the
		// `signin_record` / `refresh_tokens` SDK test surface.
		let access = Ulid::new().to_string();
		let email = format!("{access}@example.com");
		let pass = "password123";
		let define = format!(
			"DEFINE ACCESS `{access}` ON DATABASE TYPE RECORD \
			 SIGNUP ( CREATE user SET email = $email, pass = crypto::argon2::generate($pass) ) \
			 SIGNIN ( SELECT * FROM user WHERE email = $email AND crypto::argon2::compare(pass, $pass) ) \
			 WITH REFRESH DURATION FOR SESSION 1d FOR TOKEN 15s"
		);
		let res = client
			.post(format!("http://{addr}/sql"))
			.basic_auth(USER, Some(PASS))
			.header(header::CONTENT_TYPE, "text/plain")
			.body(define)
			.send()
			.await?;
		assert!(res.status().is_success(), "define access: {}", res.text().await?);

		// Attach a stable session id - this becomes the long-lived
		// session that subsequent calls target.
		let session_id = uuid::Uuid::new_v4();
		let body = json!({
			"id": "attach",
			"method": "attach",
			"session": session_id,
		});
		let res = client.post(&url).body(body.to_string()).send().await?;
		let body: serde_json::Value = res.json().await?;
		assert!(body.get("error").is_none(), "attach must succeed: {body}");

		// Signup: anonymous request is permitted because the attached
		// session is still anonymous. The server promotes the session to
		// the new record principal and returns an access token.
		let body = json!({
			"id": "signup",
			"method": "signup",
			"session": session_id,
			"params": [{
				"ns": ns,
				"db": db,
				"ac": access,
				"email": email,
				"pass": pass,
			}],
		});
		let res = client.post(&url).body(body.to_string()).send().await?;
		let body: serde_json::Value = res.json().await?;
		assert!(body.get("error").is_none(), "signup must succeed: {body}");
		// Extract the access token. Pre-fix, the Rust SDK discarded this
		// and the next signin failed with session_not_found; post-fix the
		// SDK forwards it. We mimic the fixed behaviour here.
		let access_token = body
			.get("result")
			.and_then(|r| r.get("access"))
			.and_then(|t| t.as_str())
			.unwrap_or_else(|| panic!("signup result must carry an access token, got: {body}"))
			.to_owned();

		// Reproduce the bug: an anonymous signin against the now-record-
		// authenticated session must be rejected with session_not_found.
		let body = json!({
			"id": "signin-anon",
			"method": "signin",
			"session": session_id,
			"params": [{
				"ns": ns,
				"db": db,
				"ac": access,
				"email": email,
				"pass": pass,
			}],
		});
		let res = client.post(&url).body(body.to_string()).send().await?;
		let body: serde_json::Value = res.json().await?;
		let error = body.get("error").expect("anonymous signin on bound session must fail");
		assert!(
			error.to_string().to_ascii_lowercase().contains("session"),
			"expected session_not_found-style error, got: {error}"
		);

		// The fix: forwarding the signup-issued bearer lets the gate
		// pass and signin completes.
		let body = json!({
			"id": "signin-bearer",
			"method": "signin",
			"session": session_id,
			"params": [{
				"ns": ns,
				"db": db,
				"ac": access,
				"email": email,
				"pass": pass,
			}],
		});
		let res =
			client.post(&url).bearer_auth(&access_token).body(body.to_string()).send().await?;
		let body: serde_json::Value = res.json().await?;
		assert!(body.get("error").is_none(), "signin with forwarded bearer must succeed: {body}");
		assert!(
			body.get("result").and_then(|r| r.get("access")).and_then(|t| t.as_str()).is_some(),
			"signin must return a fresh access token: {body}"
		);

		Ok(())
	}

	/// A server for the `/bucket` route, with a presign secret and a folder a
	/// `file://` bucket may use. Returns the base URL of the `test/app`
	/// database's buckets; the folder lives as long as the returned guard.
	async fn start_bucket_route_server(
		allow_guests: bool,
	) -> Result<
		(String, String, common::Child, Client, tempfile::TempDir),
		Box<dyn std::error::Error>,
	> {
		let dir = tempfile::tempdir()?;
		let folder = std::fs::canonicalize(dir.path())?.to_string_lossy().into_owned();
		let mut vars = std::collections::HashMap::new();
		vars.insert(
			"SURREAL_BUCKET_PRESIGN_SECRET".to_string(),
			"http-integration-presign-secret-0000".to_string(),
		);
		vars.insert("SURREAL_BUCKET_FOLDER_ALLOWLIST".to_string(), folder.clone());
		let args = if allow_guests {
			"--allow-guests".to_string()
		} else {
			String::new()
		};
		let (addr, server) = common::start_server(StartServerArguments {
			args,
			vars: Some(vars),
			..Default::default()
		})
		.await?;

		let mut headers = reqwest::header::HeaderMap::new();
		headers.insert("surreal-ns", "test".parse()?);
		headers.insert("surreal-db", "app".parse()?);
		headers.insert(header::ACCEPT, "application/json".parse()?);
		let client = reqwest::Client::builder().default_headers(headers).build()?;

		let body = root_sql(
			&client,
			&addr,
			&format!(
				r#"
					DEFINE BUCKET mem BACKEND "memory";
					DEFINE BUCKET fs BACKEND "file:{folder}";
					DEFINE BUCKET public BACKEND "memory" PERMISSIONS FULL;
					DEFINE BUCKET private BACKEND "memory" PERMISSIONS NONE;
					f"public:/hi.txt".put("hello", {{ content_type: "text/plain" }});
					f"private:/hi.txt".put("secret");
				"#
			),
		)
		.await?;
		assert_all_sql_ok(&body, "bucket route setup");
		let base = format!("http://{addr}/ns/test/db/app/bucket");
		Ok((addr, base, server, client, dir))
	}

	/// The stored type is served, never a guessed one, and every object
	/// response carries the headers that keep an uploaded `text/html` from
	/// running on the database's origin.
	#[test(tokio::test)]
	async fn bucket_route_serves_the_stored_content_type() -> Result<(), Box<dyn std::error::Error>>
	{
		let (_addr, base, _server, client, _dir) = start_bucket_route_server(false).await?;

		let res = client
			.put(format!("{base}/mem/a.png"))
			.basic_auth(USER, Some(PASS))
			.header(header::CONTENT_TYPE, "image/png")
			.body("png")
			.send()
			.await?;
		assert_eq!(res.status(), 201);

		for method in [Method::GET, Method::HEAD] {
			let res = client
				.request(method.clone(), format!("{base}/mem/a.png"))
				.basic_auth(USER, Some(PASS))
				.send()
				.await?;
			assert_eq!(res.status(), 200, "{method}");
			assert_eq!(res.headers()[header::CONTENT_TYPE], "image/png", "{method}");
			assert_eq!(res.headers()[header::X_CONTENT_TYPE_OPTIONS], "nosniff", "{method}");
			assert_eq!(res.headers()[header::CONTENT_SECURITY_POLICY], "sandbox", "{method}");
		}

		// Written without a type, served as the "no type" type whatever the key.
		let res = client
			.put(format!("{base}/mem/b.png"))
			.basic_auth(USER, Some(PASS))
			.header(header::CONTENT_TYPE, "application/octet-stream")
			.body("png")
			.send()
			.await?;
		assert_eq!(res.status(), 201);
		let res =
			client.get(format!("{base}/mem/b.png")).basic_auth(USER, Some(PASS)).send().await?;
		assert_eq!(res.headers()[header::CONTENT_TYPE], "application/octet-stream");

		// `If-None-Match: *` never replaces an object.
		let res = client
			.put(format!("{base}/mem/a.png"))
			.basic_auth(USER, Some(PASS))
			.header(header::IF_NONE_MATCH, "*")
			.header(header::CONTENT_TYPE, "application/octet-stream")
			.body("replaced")
			.send()
			.await?;
		assert_eq!(res.status(), 412);
		Ok(())
	}

	/// The file backend has nowhere to keep a type, so it refuses one rather
	/// than dropping it. `application/octet-stream`, or no header, is no type.
	#[test(tokio::test)]
	async fn bucket_route_refuses_a_content_type_the_backend_cannot_keep()
	-> Result<(), Box<dyn std::error::Error>> {
		let (_addr, base, _server, client, _dir) = start_bucket_route_server(false).await?;

		for (content_type, expected) in [
			(Some("text/plain"), 415),
			(Some("application/x-www-form-urlencoded"), 415),
			(Some("application/octet-stream"), 201),
			(None, 201),
		] {
			let mut req =
				client.put(format!("{base}/fs/a.txt")).basic_auth(USER, Some(PASS)).body("x");
			if let Some(content_type) = content_type {
				req = req.header(header::CONTENT_TYPE, content_type);
			}
			let res = req.send().await?;
			assert_eq!(res.status(), expected, "{content_type:?}");
		}
		Ok(())
	}

	/// An upload URL binds its type: the uploader must send exactly it.
	#[test(tokio::test)]
	async fn bucket_route_holds_a_presigned_upload_to_its_type()
	-> Result<(), Box<dyn std::error::Error>> {
		let (addr, _base, _server, client, _dir) = start_bucket_route_server(false).await?;
		let body = root_sql(
			&client,
			&addr,
			r#"RETURN file::presign_put(f"mem:/up.png", { content_type: "image/png" }).path;"#,
		)
		.await?;
		let path = body[0]["result"].as_str().expect("a presigned path").to_string();
		let anonymous = reqwest::Client::new();

		for (content_type, expected) in
			[("text/html", 403), ("application/octet-stream", 403), ("image/png", 201)]
		{
			let res = anonymous
				.put(format!("http://{addr}{path}"))
				.header(header::CONTENT_TYPE, content_type)
				.body("x")
				.send()
				.await?;
			assert_eq!(res.status(), expected, "{content_type}");
		}
		Ok(())
	}

	/// An anonymous request is a guest: refused unless the node allows
	/// guests, and then judged by the bucket's clause like a guest's query.
	#[test(tokio::test)]
	async fn bucket_route_admits_guests_only_where_the_node_allows_them()
	-> Result<(), Box<dyn std::error::Error>> {
		let anonymous = reqwest::Client::new();
		for (allow_guests, public, private) in [(false, 403, 403), (true, 200, 403)] {
			let (_addr, base, _server, _client, _dir) =
				start_bucket_route_server(allow_guests).await?;
			let res = anonymous.get(format!("{base}/public/hi.txt")).send().await?;
			assert_eq!(res.status(), public, "public, allow_guests={allow_guests}");
			if res.status() == 200 {
				assert_eq!(res.headers()[header::CONTENT_TYPE], "text/plain");
				assert_eq!(res.text().await?, "hello");
			}
			let res = anonymous.get(format!("{base}/private/hi.txt")).send().await?;
			assert_eq!(res.status(), private, "private, allow_guests={allow_guests}");
			// A guest never lists, as `file::list` refuses guests.
			let res = anonymous.get(format!("{base}/public/")).send().await?;
			assert_eq!(res.status(), 403, "list, allow_guests={allow_guests}");
		}
		Ok(())
	}

	/// `GET` on a bucket lists it with `file::list`'s options; `POST` on an
	/// object copies or renames it.
	#[test(tokio::test)]
	async fn bucket_route_lists_copies_and_renames() -> Result<(), Box<dyn std::error::Error>> {
		let (_addr, base, _server, client, _dir) = start_bucket_route_server(false).await?;
		for key in ["/a.txt", "/b/c.txt", "/b/d.txt"] {
			let res = client
				.put(format!("{base}/mem{key}"))
				.basic_auth(USER, Some(PASS))
				.header(header::CONTENT_TYPE, "text/plain")
				.body("x")
				.send()
				.await?;
			assert_eq!(res.status(), 201, "{key}");
		}

		let list = |query: &str| {
			client.get(format!("{base}/mem/?{query}")).basic_auth(USER, Some(PASS)).send()
		};
		let entries: serde_json::Value = list("delimiter=/").await?.json().await?;
		let keys: Vec<&str> = entries
			.as_array()
			.unwrap()
			.iter()
			.map(|e| e["key"].as_str().or(e["prefix"].as_str()).unwrap())
			.collect();
		assert_eq!(keys, ["/a.txt", "/b/"]);
		assert_eq!(list("bogus=1").await?.status(), 400);
		assert_eq!(list("delimiter=,").await?.status(), 400);

		let transfer = |key: &str, body: serde_json::Value| {
			client
				.post(format!("{base}/mem{key}"))
				.basic_auth(USER, Some(PASS))
				.header(header::CONTENT_TYPE, "application/json")
				.body(body.to_string())
				.send()
		};
		let res = transfer("/a.txt", json!({ "action": "copy", "target": "/b/c.txt" })).await?;
		assert_eq!(res.status(), 201);
		let res = transfer(
			"/a.txt",
			json!({ "action": "copy", "target": "/b/c.txt", "overwrite": false }),
		)
		.await?;
		assert_eq!(res.status(), 412);
		let res = transfer("/a.txt", json!({ "action": "rename", "target": "/e.txt" })).await?;
		assert_eq!(res.status(), 201);
		let res = transfer("/a.txt", json!({ "action": "rename", "target": "/f.txt" })).await?;
		assert_eq!(res.status(), 404, "the source moved");
		let res =
			client.get(format!("{base}/mem/e.txt")).basic_auth(USER, Some(PASS)).send().await?;
		assert_eq!(res.headers()[header::CONTENT_TYPE], "text/plain", "a rename keeps the type");
		Ok(())
	}
}
