/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
reason = "Setup for 2975_knn_graph_walk_permission: an HNSW table whose select permission compares a field with a graph walk starting at $auth, read by a record user"
run = false
*/

DEFINE TABLE user SCHEMAFULL PERMISSIONS FOR select WHERE id = $auth;
DEFINE FIELD name ON user TYPE string;
DEFINE ACCESS account ON DATABASE TYPE RECORD SIGNIN (SELECT * FROM user WHERE name = $name);

DEFINE TABLE team PERMISSIONS NONE;
DEFINE TABLE member_of TYPE RELATION PERMISSIONS NONE;

DEFINE TABLE mem SCHEMAFULL PERMISSIONS FOR select WHERE team IN $auth->member_of->team;
DEFINE FIELD team ON mem TYPE record<team>;
DEFINE FIELD embedding ON mem TYPE array<float, 3>;
DEFINE INDEX mem_emb ON mem FIELDS embedding HNSW DIMENSION 3 DIST COSINE;

CREATE user:alice SET name = 'alice';
CREATE user:bob SET name = 'bob';
RELATE user:alice->member_of->team:t0;
RELATE user:bob->member_of->team:t1;

-- Each team's rows lie along its own axis, so the nearest rows to [1, 0, 0]
-- belong to team t1, which alice cannot read.
CREATE mem:1 SET team = team:t1, embedding = [1.0, 0.0, 0.0];
CREATE mem:2 SET team = team:t1, embedding = [0.99, 0.01, 0.0];
CREATE mem:3 SET team = team:t0, embedding = [0.7, 0.3, 0.0];
CREATE mem:4 SET team = team:t0, embedding = [0.5, 0.5, 0.0];
CREATE mem:5 SET team = team:t0, embedding = [0.0, 1.0, 0.0];
CREATE mem:6 SET team = team:t1, embedding = [0.0, 0.0, 1.0];

-- The reported shape at the reported size: 200 rows over ten teams, so the
-- planner weighs the HNSW walk against the permission rather than a handful of rows.
DEFINE TABLE mem_wide SCHEMAFULL PERMISSIONS FOR select WHERE team IN $auth->member_of->team;
DEFINE FIELD team ON mem_wide TYPE record<team>;
DEFINE FIELD embedding ON mem_wide TYPE array<float, 3>;
DEFINE INDEX mem_wide_emb ON mem_wide FIELDS embedding HNSW DIMENSION 3 DIST COSINE;
FOR $i IN 0..200 {
	CREATE type::record('mem_wide', $i) SET
		team = type::record('team', 't' + <string>($i % 10)),
		embedding = [math::sin($i), math::cos($i), math::sin($i * 2)];
};
