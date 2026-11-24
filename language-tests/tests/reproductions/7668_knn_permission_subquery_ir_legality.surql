/**
[env]
imports = ["reproductions/7668_knn_permission_subquery_ir_legality_import.surql"]
auth = { namespace = "test", database = "test", access = "account", rid = "user:alice" }

[test]
reason = "HNSW KNN queries run by a record user must convert subqueries, closures, aggregates, graph walks and computed fields inside PERMISSIONS FOR select and WHERE before copying them onto KnnScan"
issue = 7668

[[test.results]]
value = "[{ id: item:1 }, { id: item:2 }]"

[[test.results]]
value = "[{ id: item:2 }]"

[[test.results]]
value = "[item_correlated:2, item_correlated:3]"

[[test.results]]
value = "[item_grouped:2]"

[[test.results]]
value = "[item_in:2]"

[[test.results]]
value = "[item_contains:2]"

[[test.results]]
value = "[item_closure:2]"

[[test.results]]
value = "[item_graph:2]"

[[test.results]]
value = "[item_computed:2]"

[[test.results]]
value = "[item_nested:2]"

[[test.results]]
value = "[item_prefilter:4]"

[[test.results]]
value = "[item_nested:2]"
*/

SELECT id FROM item WHERE vector <|2,10|> [1.0, 0.0, 0.0];
SELECT id FROM item WHERE vector <|2,10|> [1.0, 0.0, 0.0] AND tag IN (SELECT VALUE tag FROM grant WHERE owner = $auth.id);
SELECT VALUE id FROM item_correlated WHERE vector <|2,10|> [1.0, 0.0, 0.0];
SELECT VALUE id FROM item_grouped WHERE vector <|2,10|> [1.0, 0.0, 0.0];
SELECT VALUE id FROM item_in WHERE vector <|2,10|> [1.0, 0.0, 0.0];
SELECT VALUE id FROM item_contains WHERE vector <|2,10|> [1.0, 0.0, 0.0];
SELECT VALUE id FROM item_closure WHERE vector <|2,10|> [1.0, 0.0, 0.0];
SELECT VALUE id FROM item_graph WHERE vector <|2,10|> [1.0, 0.0, 0.0];
SELECT VALUE id FROM item_computed WHERE vector <|2,10|> [1.0, 0.0, 0.0];
SELECT VALUE id FROM item_nested WHERE vector <|2,10|> [1.0, 0.0, 0.0];
SELECT VALUE id FROM item_prefilter WHERE vector <|2,10|> [1.0, 0.0, 0.0] AND flag = true AND note != 'skip';
RETURN (SELECT VALUE id FROM item_nested WHERE vector <|2,10|> [1.0, 0.0, 0.0]);
