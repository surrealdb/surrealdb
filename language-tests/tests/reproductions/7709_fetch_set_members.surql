/**
[test]
reason = "FETCH expands selected set members while preserving the set"
issue = 7709

[[test.results]]
value = "'OK'"

[[test.results]]
value = "[{ id: holder:array, refs: [{ id: person:a, name: 'A' }, { id: person:b, name: 'B' }] }]"

[[test.results]]
value = "[{ id: holder:array, refs: [person:a, { id: person:b, name: 'B' }] }]"

[[test.results]]
value = "[{ first: person:a, last: person:b, all: {{ id: person:a, name: 'A' }, { id: person:b, name: 'B' }} }]"

[[test.results]]
value = "true"

[[test.results]]
value = "[{ id: holder:set, refs: {{ id: person:a, name: 'A' }, { id: person:b, name: 'B' }} }]"

[[test.results]]
value = "[{ id: holder:set, refs: {{ id: person:b, name: 'B' }, person:a} }]"

[[test.results]]
value = "[{ id: holder:set, refs: {{ id: person:a, name: 'A' }, person:b} }]"

[[test.results]]
value = "[{ id: holder:set, refs: {{ id: person:a, name: 'A' }, { id: person:b, name: 'B' }} }]"

[[test.results]]
value = "[{ id: holder:set, refs: {{ id: person:a, name: 'A' }, { id: person:b, name: 'B' }} }]"

[[test.results]]
value = "[{ id: holder:set, refs: {{ id: person:b, name: 'B' }, person:a} }]"

[[test.results]]
value = "true"

[[test.results]]
value = "1"

[[test.results]]
value = "true"
*/

{
	CREATE person:a SET name = 'A' RETURN NONE;
	CREATE person:b SET name = 'B' RETURN NONE;
	CREATE holder:array SET refs = [person:a, person:b] RETURN NONE;
	CREATE holder:set SET refs = <set>[person:b, person:a] RETURN NONE;
	CREATE holder:missing SET refs = <set>[person:missing_a, person:missing_b] RETURN NONE;
	CREATE holder:nested SET refs = <set>[<set>[person:missing_a], <set>[person:missing_b, person:missing_c]] RETURN NONE;
	RETURN 'OK';
};

SELECT * FROM holder:array FETCH refs[*];
SELECT * FROM holder:array FETCH refs[$];
SELECT refs[0] AS first, refs[$] AS last, refs.* AS all FROM holder:set;
RETURN (SELECT * FROM holder:set FETCH refs)[0].refs == <set>[person:a, person:b];
SELECT * FROM holder:set FETCH refs[*];
SELECT * FROM holder:set FETCH refs[$];
SELECT * FROM holder:set FETCH refs[0];

-- Paths in one FETCH clause select members at their original positions.
SELECT * FROM holder:set FETCH refs[$], refs[0];
SELECT * FROM holder:set FETCH refs[0], refs[$];
SELECT * FROM holder:set FETCH refs[$], refs[$];

-- Check normalization inside the query, before converting the result to an API value.
RETURN (SELECT * FROM holder:set FETCH refs[$])[0].refs == {{ id: person:b, name: 'B' }, person:a};
RETURN set::len((SELECT * FROM holder:missing FETCH refs[*])[0].refs);
RETURN (SELECT * FROM holder:nested FETCH refs[*][*])[0].refs == {{NONE,},};
