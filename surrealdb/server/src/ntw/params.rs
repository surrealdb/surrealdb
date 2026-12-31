use std::collections::BTreeMap;

use serde::Deserialize;
use surrealdb_core::syn::runtime::ParserSettings;
use surrealdb_types::Value;

#[derive(Default, Deserialize, Debug, Clone)]
pub struct Params {
	#[serde(flatten)]
	pub inner: BTreeMap<String, String>,
}

impl Params {
	pub fn parse(self) -> BTreeMap<String, Value> {
		self.into()
	}
}

impl From<Params> for BTreeMap<String, Value> {
	fn from(v: Params) -> BTreeMap<String, Value> {
		v.inner
			.into_iter()
			.map(|(k, v)| {
				let value = surrealdb_core::syn::runtime::json_with_settings(
					&v,
					ParserSettings {
						legacy_strands: true,
						..Default::default()
					},
				)
				.unwrap_or_else(|_| Value::String(v));
				(k, value)
			})
			.collect::<BTreeMap<_, _>>()
	}
}

/// Query parameters for a `DEFINE API` endpoint, exposed as `$request.query`.
///
/// A key sent once keeps its string value, so existing handlers are
/// unaffected. A repeated key (`?tag=a&tag=b`) collects every value into an
/// array in request order instead of silently keeping only the last one.
#[derive(Default, Debug, Clone)]
pub struct ApiQuery(pub surrealdb_types::Object);

impl<'de> Deserialize<'de> for ApiQuery {
	fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
	where
		D: serde::Deserializer<'de>,
	{
		struct Visitor;

		impl<'de> serde::de::Visitor<'de> for Visitor {
			type Value = ApiQuery;

			fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
				formatter.write_str("query parameters")
			}

			fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
			where
				A: serde::de::MapAccess<'de>,
			{
				let mut query = surrealdb_types::Object::new();
				while let Some((key, value)) = map.next_entry::<String, String>()? {
					match query.get_mut(&key) {
						Some(Value::Array(values)) => values.push(Value::String(value)),
						Some(existing) => {
							let first = std::mem::replace(existing, Value::None);
							*existing = Value::Array(vec![first, Value::String(value)].into());
						}
						None => {
							query.insert(key, Value::String(value));
						}
					}
				}
				Ok(ApiQuery(query))
			}
		}

		deserializer.deserialize_map(Visitor)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn repeated_query_keys_collect_into_an_array() {
		// Duplicate keys in the input map, as `?tag=a&tag=b&name=x` produces.
		let ApiQuery(query) =
			serde_json::from_str::<ApiQuery>(r#"{"tag":"a","name":"x","tag":"b","tag":"c"}"#)
				.unwrap();
		assert_eq!(query.get("name"), Some(&Value::String("x".to_owned())));
		assert_eq!(
			query.get("tag"),
			Some(&Value::Array(
				vec![
					Value::String("a".to_owned()),
					Value::String("b".to_owned()),
					Value::String("c".to_owned()),
				]
				.into()
			))
		);
	}

	#[test]
	fn single_query_keys_stay_strings() {
		let ApiQuery(query) = serde_json::from_str::<ApiQuery>(r#"{"tag":"a"}"#).unwrap();
		assert_eq!(query.get("tag"), Some(&Value::String("a".to_owned())));
	}
}
