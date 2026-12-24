# The golden questions (golden.json, doc 14 s10 guard G1) against the data in files/data.json.
# The same questions are asked of a real OPA by access-console/e2e/opa_e2e.py, with the data from the console's bundle.
package aml.golden_test

import rego.v1

import data.aml.uc

resource(q) := {"id": "m", "type": "METASTORE", "name": "metastore", "parents": []} if q.metastore

resource(q) := {"id": "e", "type": "EXTERNAL_LOCATION", "name": q.external_location, "parents": []} if q.external_location

resource(q) := {"id": "c", "type": "CATALOG", "name": q.catalog, "parents": []} if {
	q.catalog
	not q.schema
}

resource(q) := {"id": "s", "type": "SCHEMA", "name": q.schema, "parents": [{"id": "c", "type": "CATALOG", "name": q.catalog}]} if {
	q.schema
	not q.table
}

resource(q) := {
	"id": "t", "type": "TABLE", "name": q.table,
	"parents": [{"id": "s", "type": "SCHEMA", "name": q.schema}, {"id": "c", "type": "CATALOG", "name": q.catalog}],
} if q.table

answer(q) := allowed if {
	allowed := uc.decision.allow with input as {"principal": {"id": "u", "email": q.principal}, "privilege": q.privilege, "resource": resource(q)}
}

wrong contains q.why if {
	some q in data.golden_questions
	answer(q) != q.allow
}

test_every_golden_question_keeps_its_answer if count(wrong) == 0

test_there_are_golden_questions if count(data.golden_questions) >= 30
