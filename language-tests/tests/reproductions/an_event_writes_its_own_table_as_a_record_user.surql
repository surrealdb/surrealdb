/**
[env]
imports = ["reproductions/an_event_writes_its_own_table_as_a_record_user_import.surql"]
auth = { namespace = "test", database = "test", access = "user", rid = "account:alice" }

[test]
reason = "An event that writes its own table, whose COMPUTED field holds a statement, is definer code: fired by a record user's write it clears the links of records the user may not update. The user's own statements stay under the table's permissions: a record the user may not update is not written and fires nothing, and one the user may not select is not shown."

[[test.results]]
value = "[{ chosen: NONE, derived: '', id: item:mine }, { chosen: item:mine, derived: 'mine', id: item:other }, { chosen: item:hidden, derived: '', id: item:reader }]"

[[test.results]]
value = "[]"

[[test.results]]
value = "[]"

[[test.results]]
value = "[{ active: true, chosen: NONE, id: item:mine }, { active: true, chosen: item:mine, id: item:other }, { active: true, chosen: item:hidden, id: item:reader }]"

[[test.results]]
value = "[{ active: false, derived: '', id: item:mine }]"

[[test.results]]
value = "[{ active: false, chosen: NONE, derived: '', id: item:mine }, { active: true, chosen: NONE, derived: '', id: item:other }, { active: true, chosen: item:hidden, derived: '', id: item:reader }]"

*/

SELECT id, chosen, derived FROM item ORDER BY id;
UPDATE item:other SET active = false;
UPDATE item:hidden SET active = false;
SELECT id, active, chosen FROM item ORDER BY id;
UPDATE item:mine SET active = false RETURN id, active, derived;
SELECT id, active, chosen, derived FROM item ORDER BY id;
