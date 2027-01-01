/**
[test]
reason = "Setup for the reproduction of an event that writes its own table, whose COMPUTED field holds a statement, fired by a record user."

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
value = "[]"

[[test.results]]
value = "[]"

[[test.results]]
value = "[]"

*/

DEFINE ACCESS user ON DATABASE TYPE RECORD;
DEFINE TABLE item SCHEMALESS PERMISSIONS FOR select WHERE owner = $auth.id OR open = true, FOR create, delete NONE, FOR update WHERE owner = $auth.id;
DEFINE FIELD chosen ON item TYPE option<record<item>>;
DEFINE INDEX chosen ON item FIELDS chosen;
DEFINE FIELD derived ON item TYPE string COMPUTED { LET $link = chosen; RETURN ((SELECT VALUE label FROM $link)[0]) ?? ''; };
DEFINE EVENT clear_ref ON item WHEN $event = 'UPDATE' AND $before.active = true AND $after.active = false THEN { UPDATE item SET chosen = NONE WHERE chosen = $before.id RETURN NONE; };
CREATE item:mine SET label = 'mine', owner = account:alice, active = true RETURN NONE;
CREATE item:other SET label = 'other', owner = account:bob, active = true, open = true, chosen = item:mine RETURN NONE;
CREATE item:hidden SET label = 'hidden', owner = account:bob, active = true, chosen = item:mine RETURN NONE;
CREATE item:reader SET label = 'reader', owner = account:alice, active = true, chosen = item:hidden RETURN NONE;
