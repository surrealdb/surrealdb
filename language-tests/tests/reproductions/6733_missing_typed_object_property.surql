/**
[test]
reason = "Field coercion errors give the path to a missing required property, including inside sibling objects with the same shape."
issue = 6733

[[test.results]]
value = "NONE"

[[test.results]]
error = "Couldn't coerce value for field `biggly.prop17` of `foo:one`: Expected `string` but found `NONE`"

[[test.results]]
value = "[{ biggly: { prop16: '', prop17: '', prop18: '' }, id: foo:one }]"

[[test.results]]
value = "NONE"

[[test.results]]
error = "Couldn't coerce value for field `pair.right.`display.name`` of `siblings:1`: Expected `string` but found `NONE`"

[[test.results]]
value = "[{ id: siblings:1, pair: { left: { 'display.name': 'left' }, right: { 'display.name': 'right' } } }]"
*/
DEFINE FIELD biggly ON foo TYPE { prop16: string, prop17: string, prop18: string };
CREATE foo:one SET biggly = { prop16: "", prop18: "" };
CREATE foo:one SET biggly = { prop16: "", prop17: "", prop18: "" };

DEFINE FIELD pair ON siblings TYPE {
    left: { `display.name`: string, note: option<string> },
    right: { `display.name`: string, note: option<string> }
};
CREATE siblings:1 SET pair = { left: { "display.name": "left" }, right: {} };
CREATE siblings:1 SET pair = { left: { "display.name": "left" }, right: { "display.name": "right" } };
