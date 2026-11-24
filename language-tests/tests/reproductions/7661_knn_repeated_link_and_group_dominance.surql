/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
reason = "A KNN query whose parenthesised AND group repeats a record-link expression must pass IR verification"
issue = 7661

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[{ id: doc:open, state: 'ready' }]"

[[test.results]]
value = "[{ embedding: [1f, 0f, 0.01f], file: doc:open, id: chunk:1, t: 'acme' }]"

[[test.results]]
value = "[{ id: 1 }]"
*/

DEFINE TABLE doc SCHEMALESS;
DEFINE TABLE chunk SCHEMALESS;
DEFINE INDEX idx_vec ON chunk FIELDS embedding HNSW DIMENSION 3 DIST COSINE;
CREATE doc:open SET state = 'ready';
CREATE chunk:1 SET t = 'acme', file = doc:open, embedding = [1.0, 0.0, 0.01];
SELECT meta::id(id) AS id FROM chunk WHERE embedding <|2,64|> [1.0, 0.0, 0.01] AND (t = 'acme') AND (file.state != 'quarantined' AND file.state != 'deleted');
