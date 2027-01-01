/**
[test]
reason = "An event that writes its own table runs where the table's field permission, ASSERT and VALUE clauses hold statements that read the table. A clause that comes to write the table, through a function defined again after the clause, is refused under the event as it is outside one, and every write of its statement is undone."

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
value = "[]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[{ f: 5, g: 1, h: 2, id: gate:a }]"

[[test.results]]
value = "[{ f: 5, g: 1, h: 2, id: gate:a }, { f: 2, g: 1, h: 2, id: gate:b }]"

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
value = "[]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
error = "The COMPUTED clause must not have effects: `UPDATE` writes data"

[[test.results]]
error = "The VALUE clause must not have effects: `UPDATE` writes data"

[[test.results]]
value = "[{ id: knot:a, n: 0 }, { id: knot:b, n: 0 }]"

*/

-- Every kind of field clause that reads the table runs.
DEFINE TABLE gate SCHEMALESS;
DEFINE FIELD f ON gate TYPE int PERMISSIONS FOR update WHERE (SELECT VALUE id FROM gate) != NONE;
DEFINE FIELD g ON gate TYPE int ASSERT { RETURN count(SELECT VALUE id FROM gate) < 3; };
DEFINE FIELD h ON gate VALUE { RETURN count(SELECT VALUE id FROM gate); };
CREATE gate:a SET f = 1, g = 1 RETURN NONE;
CREATE gate:b SET f = 1, g = 1 RETURN NONE;
DEFINE EVENT again ON gate WHEN $event = 'UPDATE' AND $after.id = gate:a THEN { UPDATE gate:b SET f = 2; };
UPDATE gate:a SET f = 5;
SELECT * FROM gate ORDER BY id;

-- Clauses that come to write their own table.
DEFINE TABLE knot SCHEMALESS;
DEFINE FUNCTION fn::w() { RETURN 1; };
DEFINE FIELD v ON knot VALUE { RETURN (SELECT VALUE fn::w() FROM ONLY { a: 1 }); };
DEFINE FIELD c ON knot COMPUTED { RETURN (SELECT VALUE fn::w() FROM ONLY { a: 1 }); };
CREATE knot:a SET n = 0 RETURN NONE;
CREATE knot:b SET n = 0 RETURN NONE;
DEFINE EVENT again ON knot WHEN $event = 'UPDATE' THEN { UPDATE knot:b SET n = 3; };
DEFINE FUNCTION OVERWRITE fn::w() { UPDATE knot:b SET n = 1 RETURN AFTER; RETURN 1; };
UPDATE knot:a SET n = 2;
CREATE knot:c SET n = 2;
SELECT id, n FROM knot ORDER BY id;
