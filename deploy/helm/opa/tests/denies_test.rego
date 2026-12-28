# Denies with exceptions and grants with an end date (doc 14 s16.1, s16.2), on the real data.json plus test grants.
package aml.denies_test

import rego.v1

import data.aml.uc

table(cat, sch, name) := {
	"id": "t", "type": "TABLE", "name": name,
	"parents": [{"id": "s", "type": "SCHEMA", "name": sch}, {"id": "c", "type": "CATALOG", "name": cat}],
}

catalog(name) := {"id": "c", "type": "CATALOG", "name": name, "parents": []}

input_for(email, privilege, resource) := {"principal": {"id": "u", "email": email}, "privilege": privilege, "resource": resource}

labels := table("aml_labels", "ibm", "txn_label")

bronze := table("aml_ibm", "bronze", "trans")

# a grant that a careless admin could write in the console, to a Keycloak group or user (golden_identities.json)
extra(group, cats, schema, privileges) := array.concat(data.grants, [{"groups": [group], "catalogs": cats, "schema": schema, "privileges": privileges}])

extra_user(user, cats, schema, privileges) := array.concat(data.grants, [{"users": [user], "catalogs": cats, "schema": schema, "privileges": privileges}])

test_a_fixed_deny_beats_a_grant_that_names_the_labels if {
	not uc.allow with input as input_for("svc-detect@aml.local", "SELECT", labels)
		with data.grants as extra_user("service-account-svc-detect", ["aml_labels"], "*", ["SELECT"])
}

test_a_fixed_deny_beats_a_grant_that_names_bronze if {
	not uc.allow with input as input_for("analyst1@aml.local", "SELECT", bronze)
		with data.grants as extra("grp_analyst", ["aml_ibm"], "bronze", ["SELECT"])
}

test_only_svc_pipeline_writes_the_labels_even_with_a_grant if {
	not uc.allow with input as input_for("svc-eval@aml.local", "MODIFY", labels)
	not uc.allow with input as input_for("analyst1@aml.local", "MODIFY", labels)
		with data.grants as extra("grp_analyst", ["aml_labels"], "*", ["MODIFY"])
	uc.allow with input as input_for("svc-pipeline@aml.local", "MODIFY", labels)
}

names := table("aml_amlgentex", "silver", "account_ext")

test_a_fixed_deny_beats_a_grant_that_names_the_customer_names if {
	not uc.allow with input as input_for("svc-detect@aml.local", "SELECT", names)
		with data.grants as extra_user("service-account-svc-detect", ["aml_amlgentex"], "silver", ["SELECT"])
	not uc.allow with input as input_for("analyst1@aml.local", "SELECT", names)
		with data.grants as extra("grp_analyst", ["aml_amlgentex"], "silver", ["SELECT"])
}

test_the_customer_names_stay_open_to_screening_and_the_pipeline_only if {
	uc.allow with input as input_for("svc-screen@aml.local", "SELECT", names)
	uc.allow with input as input_for("svc-pipeline@aml.local", "SELECT", names)
	uc.allow with input as input_for("svc-pipeline@aml.local", "MODIFY", names)
}

test_the_deny_on_the_customer_names_leaves_the_rest_of_silver if {
	uc.allow with input as input_for("svc-detect@aml.local", "SELECT", table("aml_amlgentex", "silver", "transaction_ext"))
	uc.allow with input as input_for("analyst1@aml.local", "SELECT", table("aml_ibm", "silver", "account"))
}

test_the_exceptions_keep_their_grants if {
	uc.allow with input as input_for("validator1@aml.local", "SELECT", labels)
	uc.allow with input as input_for("svc-mlops@aml.local", "SELECT", labels)
	uc.allow with input as input_for("svc-pipeline@aml.local", "SELECT", bronze)
}

test_an_investigator_gets_nothing_whatever_the_grants if {
	not uc.allow with input as input_for("investigator1@aml.local", "BROWSE", catalog("aml_ibm"))
		with data.grants as extra("grp_investigator", ["aml_ibm"], "*", ["BROWSE", "SELECT"])
	not uc.allow with input as input_for("investigator1@aml.local", "SELECT", table("aml_ibm", "gold", "aml_case"))
		with data.grants as extra("grp_investigator", ["aml_ibm"], "*", ["BROWSE", "SELECT"])
}

test_the_bootstrap_admin_is_above_the_denies if uc.allow with input as input_for("admin", "SELECT", labels)

test_a_deny_of_the_console_refuses_but_its_exceptions_pass if {
	deny := [{"name": "gold-read", "users": ["*"], "except_groups": ["grp_auditor"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}]
	not uc.allow with input as input_for("analyst1@aml.local", "SELECT", table("aml_ibm", "gold", "x")) with data.denies as deny
	uc.allow with input as input_for("auditor1@aml.local", "SELECT", table("aml_ibm", "gold", "x")) with data.denies as deny
	uc.allow with input as input_for("analyst1@aml.local", "SELECT", table("aml_amlgentex", "gold", "x")) with data.denies as deny
}

test_a_deny_of_one_group_leaves_the_others if {
	deny := [{"name": "no-silver", "groups": ["grp_analyst"], "catalogs": ["*"], "schema": "silver", "privileges": ["*"]}]
	not uc.allow with input as input_for("analyst1@aml.local", "SELECT", table("aml_ibm", "silver", "t")) with data.denies as deny
	uc.allow with input as input_for("svc-detect@aml.local", "SELECT", table("aml_ibm", "silver", "t")) with data.denies as deny
}

# --- grants with an end date; time.now_ns is replaced to fix "now" at 2027-01-15T00:00:00Z
now := time.parse_rfc3339_ns("2027-01-15T00:00:00Z")

dated(from, until) := array.concat(data.grants, [object.union(
	{"groups": ["grp_auditor"], "catalogs": ["aml_ibm"], "schema": "features", "privileges": ["SELECT"]},
	object.union({k: v | some k, v in {"valid_from": from}; v != ""}, {k: v | some k, v in {"valid_until": until}; v != ""}),
)])

features := table("aml_ibm", "features", "account_daily_agg")

test_a_grant_before_its_end_date_works if {
	uc.allow with input as input_for("auditor1@aml.local", "SELECT", features)
		with data.grants as dated("", "2027-01-22T00:00:00Z") with time.now_ns as now
}

test_a_grant_after_its_end_date_stops_without_a_new_version if {
	not uc.allow with input as input_for("auditor1@aml.local", "SELECT", features)
		with data.grants as dated("", "2027-01-10T00:00:00Z") with time.now_ns as now
}

test_a_grant_before_its_start_date_does_not_work_yet if {
	not uc.allow with input as input_for("auditor1@aml.local", "SELECT", features)
		with data.grants as dated("2027-02-01T00:00:00Z", "") with time.now_ns as now
}

test_without_dates_a_grant_works_as_before if {
	uc.allow with input as input_for("auditor1@aml.local", "SELECT", features)
		with data.grants as dated("", "") with time.now_ns as now
}

test_a_grant_or_deny_left_with_a_role_gives_nothing_and_refuses_everyone if {
	not uc.allow with input as input_for("auditor1@aml.local", "SELECT", features)
		with data.grants as [{"role": "auditor", "catalogs": ["aml_ibm"], "schema": "features", "privileges": ["SELECT"]}]
	not uc.allow with input as input_for("svc-detect@aml.local", "SELECT", table("aml_ibm", "silver", "t"))
		with data.denies as [{"name": "old", "roles": ["analyst"], "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["*"]}]
}
