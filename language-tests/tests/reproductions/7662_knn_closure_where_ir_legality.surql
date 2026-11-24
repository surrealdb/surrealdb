/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
reason = "A KNN WHERE that calls a function with a closure must plan instead of failing IR legality verification"
issue = 7662

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[{ id: item:1, tags: ['legal::contract'], vector: [1f, 0f, 0f] }]"

[[test.results]]
value = "[{ id: item:2, tags: ['hr::policy'], vector: [0.9f, 0.1f, 0f] }]"

[[test.results]]
value = "[{ id: item:1 }]"

[[test.results]]
value = "[{ id: item:1 }]"

[[test.results]]
value = "[{ id: item:1 }]"

[[test.results]]
value = "[{ id: item:1 }, { id: item:2 }]"

[[test.results]]
value = "[{ id: item:1 }]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[{ id: doc:a, tags: ['legal::contract'] }]"

[[test.results]]
value = "[{ id: doc:b, tags: ['hr::policy'] }]"

[[test.results]]
value = "[{ doc: doc:a, id: part:1, vector: [1f, 0f, 0f] }]"

[[test.results]]
value = "[{ doc: doc:b, id: part:2, vector: [0.9f, 0.1f, 0f] }]"

[[test.results]]
value = "[{ id: part:1 }]"

[[test.results]]
value = "[{ id: part:1 }]"
*/

DEFINE TABLE item SCHEMAFULL;
DEFINE FIELD tags ON item TYPE array<string>;
DEFINE FIELD vector ON item TYPE array<float>;
DEFINE INDEX item_vector ON item FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item:1 SET tags = ['legal::contract'], vector = [1.0, 0.0, 0.0];
CREATE item:2 SET tags = ['hr::policy'], vector = [0.9, 0.1, 0.0];
SELECT id FROM item WHERE vector <|2,10|> [1.0, 0.0, 0.0] AND array::any(tags, |$tag| string::starts_with($tag, 'legal::'));
SELECT id FROM item WHERE array::any(tags, |$tag| string::starts_with($tag, 'legal::'));
SELECT id FROM item WHERE vector <|2,10|> [1.0, 0.0, 0.0] AND array::len(array::filter(tags, |$tag| string::starts_with($tag, 'legal::'))) > 0;
SELECT id FROM item WHERE vector <|2,10|> [1.0, 0.0, 0.0] AND array::any(tags, |$tag| true);
SELECT id FROM item WHERE vector <|2,10|> [1.0, 0.0, 0.0] AND tags.any(|$tag| string::starts_with($tag, 'legal::'));
DEFINE TABLE doc SCHEMAFULL;
DEFINE FIELD tags ON doc TYPE array<string>;
DEFINE TABLE part SCHEMAFULL;
DEFINE FIELD doc ON part TYPE record<doc>;
DEFINE FIELD vector ON part TYPE array<float>;
DEFINE INDEX part_vector ON part FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE doc:a SET tags = ['legal::contract'];
CREATE doc:b SET tags = ['hr::policy'];
CREATE part:1 SET doc = doc:a, vector = [1.0, 0.0, 0.0];
CREATE part:2 SET doc = doc:b, vector = [0.9, 0.1, 0.0];
SELECT id FROM part WHERE vector <|2,10|> [1.0, 0.0, 0.0] AND array::any(doc.tags, |$tag| string::starts_with($tag, 'legal::'));
SELECT id FROM part WHERE vector <|2,10|> [1.0, 0.0, 0.0] AND doc.tags.any(|$tag| string::starts_with($tag, 'legal::'));
