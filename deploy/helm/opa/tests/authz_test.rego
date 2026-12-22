package system.authz_test

import rego.v1

import data.system.authz

test_the_decision_question_is_allowed if authz.allow with input as {"method": "POST", "path": ["v1", "data", "aml", "uc", "decision"]}

test_the_health_probe_is_allowed if authz.allow with input as {"method": "GET", "path": ["health"]}

test_a_new_policy_is_refused if not authz.allow with input as {"method": "PUT", "path": ["v1", "policies", "evil"]}

test_replacing_the_data_is_refused if not authz.allow with input as {"method": "PUT", "path": ["v1", "data", "roles"]}

test_reading_the_data_is_refused if not authz.allow with input as {"method": "GET", "path": ["v1", "data", "grants"]}

test_other_decisions_are_refused if not authz.allow with input as {"method": "POST", "path": ["v1", "data", "aml", "uc"]}

test_the_metrics_for_prometheus_are_allowed if authz.allow with input as {"method": "GET", "path": ["metrics"]}

test_the_metrics_cannot_be_written if not authz.allow with input as {"method": "PUT", "path": ["metrics"]}

test_the_metrics_cannot_be_posted if not authz.allow with input as {"method": "POST", "path": ["metrics"]}

test_a_path_below_the_metrics_is_refused if not authz.allow with input as {"method": "GET", "path": ["metrics", "x"]}
