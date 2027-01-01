/**
[env]
timeout = 30000

[test]
reason = "An event that writes its own table stays bounded where a COMPUTED field of the table holds a statement. A chain of events with no base case spends the computation-depth budget and one with a base case runs to it, over one table and over two; and a COMPUTED field that derives itself on each record it reads raises the depth error when the write of an event derives it. Each failure undoes every write of its statement."

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[{ id: spin:a, n: 0, total: 1 }]"

[[test.results]]
error = "Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Reached excessive computation depth due to functions, subqueries, or computed values"

[[test.results]]
value = "[{ id: spin:a, n: 0, total: 1 }]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[]"

[[test.results]]
value = "[0, 0, 1, 2, 3]"

[[test.results]]
value = "[5]"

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
value = "[]"

[[test.results]]
value = "[[0, 2], [1, 2], [2, 2], [3, 2]]"

[[test.results]]
value = "NONE"

[[test.results]]
error = "Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Error while processing event again: Reached excessive computation depth due to functions, subqueries, or computed values"

[[test.results]]
value = "[{ count: 4 }]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[]"

[[test.results]]
value = "[]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
error = "Reached excessive computation depth due to functions, subqueries, or computed values"

[[test.results]]
value = "[{ id: ring:a, n: 0 }, { id: ring:b, n: 0 }]"

[[test.results]]
value = "[]"

*/


-- A chain of events with no base case, and one with.
DEFINE TABLE spin SCHEMALESS;
DEFINE FIELD total ON spin COMPUTED { RETURN count(SELECT VALUE id FROM spin); };
DEFINE EVENT again ON spin THEN { UPDATE spin:b SET n += 1 RETURN NONE; };
CREATE spin:a SET n = 0;
CREATE spin:b SET n = 0;
SELECT * FROM spin;
DEFINE EVENT OVERWRITE again ON spin WHEN $after.n > 0 THEN { CREATE spin SET n = $after.n - 1 RETURN NONE; };
CREATE spin:start SET n = 3 RETURN NONE;
SELECT VALUE n FROM spin ORDER BY n;
SELECT VALUE total FROM spin:start;

-- Events of two tables that write each other's, each with a field that reads its own.
DEFINE TABLE ping SCHEMALESS;
DEFINE TABLE pong SCHEMALESS;
DEFINE FIELD total ON ping COMPUTED { RETURN count(SELECT VALUE id FROM ping); };
DEFINE FIELD total ON pong COMPUTED { RETURN count(SELECT VALUE id FROM pong); };
DEFINE EVENT again ON ping WHEN $after.n > 0 THEN { CREATE pong SET n = $after.n - 1 RETURN NONE; };
DEFINE EVENT again ON pong WHEN $after.n > 0 THEN { CREATE ping SET n = $after.n - 1 RETURN NONE; };
CREATE ping:one SET n = 3 RETURN NONE;
SELECT VALUE [n, total] FROM ping, pong ORDER BY n;
DEFINE EVENT OVERWRITE again ON pong THEN { CREATE ping SET n = 1 RETURN NONE; };
CREATE ping:two SET n = 1 RETURN NONE;
SELECT count() FROM ping, pong GROUP ALL;

-- A COMPUTED field that derives itself on each record it reads.
DEFINE TABLE ring SCHEMALESS;
DEFINE FIELD members ON ring COMPUTED { RETURN count(SELECT * FROM ring); };
CREATE ring:a SET n = 0 RETURN NONE;
CREATE ring:b SET n = 0 RETURN NONE;
DEFINE TABLE seen SCHEMALESS;
DEFINE EVENT again ON ring WHEN $after.n = 1 THEN { LET $r = (UPDATE ring:b SET n = 2 RETURN AFTER); CREATE seen SET r = $r RETURN NONE; };
UPDATE ring:a SET n = 1 RETURN NONE;
SELECT id, n FROM ring ORDER BY id;
SELECT * FROM seen;
