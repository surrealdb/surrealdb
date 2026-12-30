/**
[env]
namespace = "test"
database = "test"

[test]
reason = "A full-text index naming a missing analyzer must be refused on an empty table, as it is on a populated one."

[[test.results]]
value = "NONE"

[[test.results]]
error = "The analyzer 'nope' does not exist"

[[test.results]]
error = "The analyzer 'nope' does not exist"

[[test.results]]
value = "{ events: {  }, fields: {  }, indexes: {  }, lives: {  }, tables: {  } }"

[[test.results]]
value = "[{ content: 'hello world', id: article:1 }]"
*/

DEFINE TABLE article SCHEMALESS;
DEFINE INDEX ft ON article FIELDS content FULLTEXT ANALYZER nope BM25;
DEFINE INDEX ft ON article FIELDS content FULLTEXT ANALYZER nope BM25 CONCURRENTLY;
INFO FOR TABLE article;
CREATE article:1 SET content = 'hello world';
