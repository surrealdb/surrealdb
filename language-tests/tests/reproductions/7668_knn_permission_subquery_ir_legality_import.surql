/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
reason = "Setup for 7668_knn_permission_subquery_ir_legality: HNSW vector tables whose select permissions exercise uncorrelated and $parent-correlated subqueries, aggregates, IN/CONTAINS subqueries, closures, graph walks and COMPUTED fields for a record user"
run = false
*/

DEFINE TABLE user SCHEMALESS PERMISSIONS FULL;
DEFINE ACCESS account ON DATABASE TYPE RECORD SIGNIN (SELECT * FROM user WHERE name = $name);
DEFINE TABLE grant SCHEMALESS PERMISSIONS FULL;

CREATE user:alice SET name = 'alice';
CREATE user:bob SET name = 'bob';
CREATE grant:1 SET owner = user:alice, tag = 'open', item_key = 2;
CREATE grant:2 SET owner = user:alice, tag = 'extra', item_key = 3;
CREATE grant:3 SET owner = user:bob, tag = 'secret', item_key = 1;

-- 1. Exact #7668 repro: uncorrelated subquery in PERMISSIONS FOR select
DEFINE TABLE item SCHEMALESS PERMISSIONS FOR select WHERE (SELECT VALUE id FROM grant LIMIT 1) != NONE;
DEFINE INDEX item_vector ON item FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item:1 SET tag = 'secret', vector = [1.0, 0.0, 0.0];
CREATE item:2 SET tag = 'open', vector = [0.9, 0.1, 0.0];

-- 2. $parent-correlated subquery + negative permission gating nearest hit out of K=2 HNSW search
DEFINE TABLE item_correlated SCHEMALESS PERMISSIONS FOR select WHERE count((SELECT VALUE id FROM grant WHERE owner = $auth.id AND item_key = $parent.key)) > 0;
DEFINE INDEX item_correlated_vector ON item_correlated FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item_correlated:1 SET key = 1, vector = [1.0, 0.0, 0.0];
CREATE item_correlated:2 SET key = 2, vector = [0.9, 0.1, 0.0];
CREATE item_correlated:3 SET key = 3, vector = [0.8, 0.2, 0.0];

-- 3. $parent-correlated GROUP ALL aggregate subquery (exercises ErrorScope inside copied region)
DEFINE TABLE item_grouped SCHEMALESS PERMISSIONS FOR select WHERE ((SELECT count() AS c FROM grant WHERE owner = $auth.id AND tag = $parent.tag GROUP ALL)[0].c ?? 0) > 0;
DEFINE INDEX item_grouped_vector ON item_grouped FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item_grouped:1 SET tag = 'secret', vector = [1.0, 0.0, 0.0];
CREATE item_grouped:2 SET tag = 'open', vector = [0.9, 0.1, 0.0];

-- 4. field IN (SELECT ...) and (SELECT ...) CONTAINS field in PERMISSIONS FOR select
DEFINE TABLE item_in SCHEMALESS PERMISSIONS FOR select WHERE tag IN (SELECT VALUE tag FROM grant WHERE owner = $auth.id);
DEFINE INDEX item_in_vector ON item_in FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item_in:1 SET tag = 'secret', vector = [1.0, 0.0, 0.0];
CREATE item_in:2 SET tag = 'open', vector = [0.9, 0.1, 0.0];

DEFINE TABLE item_contains SCHEMALESS PERMISSIONS FOR select WHERE (SELECT VALUE tag FROM grant WHERE owner = $auth.id) CONTAINS tag;
DEFINE INDEX item_contains_vector ON item_contains FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item_contains:1 SET tag = 'secret', vector = [1.0, 0.0, 0.0];
CREATE item_contains:2 SET tag = 'open', vector = [0.9, 0.1, 0.0];

-- 5. Closure containing a subquery in PERMISSIONS FOR select
DEFINE TABLE item_closure SCHEMALESS PERMISSIONS FOR select WHERE tags.any(|$t| (SELECT VALUE id FROM grant WHERE owner = $auth.id AND tag = $t LIMIT 1)[0] != NONE);
DEFINE INDEX item_closure_vector ON item_closure FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item_closure:1 SET tags = ['secret'], vector = [1.0, 0.0, 0.0];
CREATE item_closure:2 SET tags = ['none', 'open'], vector = [0.9, 0.1, 0.0];

-- 6. Graph walk in PERMISSIONS FOR select
DEFINE TABLE can_read TYPE RELATION FROM user TO item_graph ENFORCED PERMISSIONS FULL;
DEFINE TABLE item_graph SCHEMALESS PERMISSIONS FOR select WHERE <-can_read<-user CONTAINS $auth.id;
DEFINE INDEX item_graph_vector ON item_graph FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item_graph:1 SET vector = [1.0, 0.0, 0.0];
CREATE item_graph:2 SET vector = [0.9, 0.1, 0.0];
RELATE user:bob->can_read->item_graph:1;
RELATE user:alice->can_read->item_graph:2;

-- 7. Read-time COMPUTED field containing a subquery referenced by PERMISSIONS FOR select
DEFINE TABLE item_computed SCHEMALESS PERMISSIONS FOR select WHERE allowed = true;
DEFINE FIELD allowed ON item_computed COMPUTED (SELECT VALUE id FROM grant WHERE owner = $auth.id AND tag = $parent.tag LIMIT 1)[0] != NONE;
DEFINE INDEX item_computed_vector ON item_computed FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item_computed:1 SET tag = 'secret', vector = [1.0, 0.0, 0.0];
CREATE item_computed:2 SET tag = 'open', vector = [0.9, 0.1, 0.0];

-- 8. Nested subquery inside subquery in PERMISSIONS FOR select
DEFINE TABLE item_nested SCHEMALESS PERMISSIONS FOR select WHERE (SELECT VALUE id FROM grant WHERE owner IN (SELECT VALUE id FROM user WHERE id = $auth.id) AND tag = $parent.tag LIMIT 1)[0] != NONE;
DEFINE INDEX item_nested_vector ON item_nested FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item_nested:1 SET tag = 'secret', vector = [1.0, 0.0, 0.0];
CREATE item_nested:2 SET tag = 'open', vector = [0.9, 0.1, 0.0];

-- 9. Combined KNN prefilter (indexed permission + indexed WHERE) + residual WHERE + permission subquery
DEFINE TABLE item_prefilter SCHEMALESS PERMISSIONS FOR select WHERE tier = 1 AND (SELECT VALUE id FROM grant WHERE owner = $auth.id AND tag = $parent.tag LIMIT 1)[0] != NONE;
DEFINE FIELD tier ON item_prefilter TYPE int;
DEFINE FIELD flag ON item_prefilter TYPE bool;
DEFINE INDEX item_prefilter_tier ON item_prefilter FIELDS tier;
DEFINE INDEX item_prefilter_flag ON item_prefilter FIELDS flag;
DEFINE INDEX item_prefilter_vector ON item_prefilter FIELDS vector HNSW DIMENSION 3 DIST COSINE;
CREATE item_prefilter:1 SET tier = 1, flag = true, tag = 'secret', note = 'keep', vector = [1.0, 0.0, 0.0];
CREATE item_prefilter:2 SET tier = 1, flag = true, tag = 'open', note = 'skip', vector = [0.95, 0.05, 0.0];
CREATE item_prefilter:3 SET tier = 1, flag = false, tag = 'open', note = 'keep', vector = [0.9, 0.1, 0.0];
CREATE item_prefilter:4 SET tier = 1, flag = true, tag = 'open', note = 'keep', vector = [0.85, 0.15, 0.0];
CREATE item_prefilter:5 SET tier = 2, flag = true, tag = 'open', note = 'keep', vector = [0.99, 0.01, 0.0];
