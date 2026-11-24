/**
[env]
imports = ["reproductions/2975_knn_graph_walk_permission_import.surql"]
auth = { namespace = "test", database = "test", access = "account", rid = "user:alice" }

[test]
reason = "A record user's HNSW KNN query on a table whose select permission is `team IN $auth->member_of->team` returns the nearest rows the user may read, ranked by distance"
issue = 2975

[[test.results]]
value = "[mem:3, mem:4]"

[[test.results]]
value = "[mem:3, mem:4, mem:5]"

[[test.results]]
value = "[mem:3, mem:4]"

[[test.results]]
value = "[mem:3, mem:4, mem:5]"

[[test.results]]
value = "[mem_wide:120, mem_wide:70, mem_wide:170, mem_wide:20, mem_wide:0]"

[[test.results]]
value = "20"
*/

SELECT VALUE id FROM mem WHERE embedding <|2,64|> [1.0, 0.0, 0.0];
SELECT VALUE id FROM mem WHERE embedding <|5,64|> [1.0, 0.0, 0.0];
SELECT VALUE id FROM mem WHERE embedding <|2,64|> [1.0, 0.0, 0.0] AND team = team:t0;
SELECT VALUE id FROM mem ORDER BY id;
SELECT VALUE id FROM mem_wide WHERE embedding <|5,64|> [0.1, 0.2, 0.3];
count(SELECT * FROM mem_wide);
