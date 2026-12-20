/**
[test]
issue = 7737
reason = """
Blocking indexes built together on an empty table must report zero progress
counters when ready and include the first write after the schema commits.
"""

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
match = "$result.building.{ initial, pending, status, updated } == { initial: 0, pending: 0, status: 'ready', updated: 0 }"

[[test.results]]
match = "$result.building.{ initial, pending, status, updated } == { initial: 0, pending: 0, status: 'ready', updated: 0 }"

[[test.results]]
value = "[]"

[[test.results]]
value = "[item:1]"

[[test.results]]
value = "[item:1]"
*/

DEFINE TABLE item SCHEMALESS;
BEGIN;
DEFINE INDEX by_a ON item FIELDS a;
DEFINE INDEX by_b ON item FIELDS b;
COMMIT;
INFO FOR INDEX by_a ON item;
INFO FOR INDEX by_b ON item;
CREATE item:1 SET a = 1, b = 2 RETURN NONE;
SELECT VALUE id FROM item WITH INDEX by_a WHERE a = 1;
SELECT VALUE id FROM item WITH INDEX by_b WHERE b = 2;
