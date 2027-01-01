/**
[env]
timeout = 30000

[test]
reason = "An event that writes the table it is defined on runs where a COMPUTED field of the table holds a statement: the clauses of an event are no clause of the write that fires them, so the write they make derives the field as any write does. The write selects its records by an index, names one record, or is made by a function the event calls. It is atomic with the write that fired it, and leaves every other record as it was."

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
value = "[]"

[[test.results]]
value = "[]"

[[test.results]]
value = "[{ chosen: NONE, derived: '', id: item:a }, { chosen: item:a, derived: 'A', id: item:b }, { chosen: item:b, derived: 'B', id: item:c }]"

[[test.results]]
value = "[{ active: false, derived: '', id: item:a, label: 'A' }]"

[[test.results]]
value = "[{ active: false, chosen: NONE, derived: '', id: item:a }, { active: true, chosen: NONE, derived: '', id: item:b }, { active: true, chosen: item:b, derived: 'B', id: item:c }]"

[[test.results]]
value = "[]"

[[test.results]]
value = "[item:c]"

[[test.results]]
value = "NONE"

[[test.results]]
error = "The query was not executed due to a cancelled transaction"

[[test.results]]
error = "The query was not executed due to a cancelled transaction"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[{ active: false, chosen: NONE, derived: '', id: item:a }, { active: true, chosen: NONE, derived: '', id: item:b }, { active: true, chosen: item:b, derived: 'B', id: item:c }]"

[[test.results]]
value = "NONE"

[[test.results]]
error = "Error while processing event clear_ref: An error occurred: stop"

[[test.results]]
value = "[{ active: false, chosen: NONE, derived: '', id: item:a }, { active: true, chosen: NONE, derived: '', id: item:b }, { active: true, chosen: item:b, derived: 'B', id: item:c }]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[{ active: false, derived: '', id: item:b, label: 'B' }]"

[[test.results]]
value = "[{ active: false, chosen: NONE, derived: '', id: item:a }, { active: false, chosen: NONE, derived: '', id: item:b }, { active: true, chosen: NONE, derived: '', id: item:c }]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[]"

[[test.results]]
value = "[]"

[[test.results]]
value = "[{ active: false, chosen: NONE, derived: '', id: item:a }, { active: true, chosen: NONE, derived: '', id: item:b }, { active: false, chosen: NONE, derived: '', id: item:c }]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[]"

[[test.results]]
value = "[]"

[[test.results]]
value = "[]"

[[test.results]]
value = "[{ id: log:one, was: ['B'] }]"

[[test.results]]
value = "NONE"

[[test.results]]
value = "NONE"

[[test.results]]
value = "[]"

[[test.results]]
value = "[]"

[[test.results]]
value = "[{ chosen: NONE, derived: '', id: item:a }, { chosen: NONE, derived: '', id: item:b }, { chosen: NONE, derived: '', id: item:c }]"

*/

DEFINE TABLE item SCHEMALESS;
DEFINE FIELD chosen ON item TYPE option<record<item>>;
DEFINE INDEX chosen ON item FIELDS chosen;
DEFINE FIELD derived ON item TYPE string COMPUTED { LET $link = chosen; RETURN ((SELECT VALUE label FROM $link)[0]) ?? ''; };
DEFINE EVENT clear_ref ON item WHEN $event = 'UPDATE' AND $before.active = true AND $after.active = false THEN { UPDATE item SET chosen = NONE WHERE chosen = $before.id RETURN NONE; };
CREATE item:a SET label = 'A', active = true RETURN NONE;
CREATE item:b SET label = 'B', active = true, chosen = item:a RETURN NONE;
CREATE item:c SET label = 'C', active = true, chosen = item:b RETURN NONE;
SELECT id, chosen, derived FROM item ORDER BY id;
UPDATE item:a SET active = false;
SELECT id, active, chosen, derived FROM item ORDER BY id;
-- The index entry of the cleared link is gone, and that of the other is not.
SELECT VALUE id FROM item WHERE chosen = item:a;
SELECT VALUE id FROM item WHERE chosen = item:b;

-- The write is undone with the transaction that fired it.
BEGIN;
UPDATE item:b SET active = false RETURN NONE;
SELECT VALUE derived FROM item:c;
CANCEL;
SELECT id, active, chosen, derived FROM item ORDER BY id;

-- An event that fails after it has written undoes its write and the write that fired it.
DEFINE EVENT OVERWRITE clear_ref ON item WHEN $event = 'UPDATE' AND $before.active = true AND $after.active = false THEN { UPDATE item SET chosen = NONE WHERE chosen = $before.id RETURN NONE; THROW 'stop'; };
UPDATE item:b SET active = false;
SELECT id, active, chosen, derived FROM item ORDER BY id;

-- The record is named.
DEFINE EVENT OVERWRITE clear_ref ON item WHEN $event = 'UPDATE' AND $before.active = true AND $after.active = false THEN { UPDATE item:c SET chosen = NONE RETURN NONE; };
UPDATE item:b SET active = false;
SELECT id, active, chosen, derived FROM item ORDER BY id;

-- The write is made by a function.
DEFINE FUNCTION fn::clear_ref($of: record<item>) { UPDATE item SET chosen = NONE WHERE chosen = $of RETURN NONE; };
DEFINE EVENT OVERWRITE clear_ref ON item WHEN $event = 'UPDATE' AND $before.active = true AND $after.active = false THEN { fn::clear_ref($before.id); };
UPDATE item:b SET active = true, chosen = item:c RETURN NONE;
UPDATE item:c SET active = false RETURN NONE;
SELECT id, active, chosen, derived FROM item ORDER BY id;

-- The write shows the records it changes, derived.
DEFINE TABLE log SCHEMALESS;
DEFINE EVENT OVERWRITE clear_ref ON item WHEN $event = 'UPDATE' AND $before.active = true AND $after.active = false THEN { LET $was = (UPDATE item SET chosen = NONE WHERE chosen = $before.id RETURN BEFORE); CREATE log:one SET was = $was.derived RETURN NONE; };
UPDATE item:a SET active = true, chosen = item:b RETURN NONE;
UPDATE item:b SET active = true RETURN NONE;
UPDATE item:b SET active = false RETURN NONE;
SELECT * FROM log;

-- The event of another table writes the table.
DEFINE TABLE source SCHEMALESS;
DEFINE EVENT clear_ref ON source THEN { UPDATE item SET chosen = NONE WHERE chosen = $after.of RETURN NONE; };
UPDATE item:a SET chosen = item:c RETURN NONE;
CREATE source:one SET of = item:c RETURN NONE;
SELECT id, chosen, derived FROM item ORDER BY id;
