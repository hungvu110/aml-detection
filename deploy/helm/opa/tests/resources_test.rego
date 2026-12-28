# Resources down to the table and the column, as Ranger's (doc 14 s16.8). Unity Catalog asks about a table, never about a
# column, so a grant limited to some columns gives nothing through it (the Spark extension of phase 6 will read the columns),
# and a deny limited to some columns refuses the whole table: both fail closed.
package aml.resources_test

import rego.v1

import data.aml.uc

table(cat, sch, name) := {
	"id": "t", "type": "TABLE", "name": name,
	"parents": [{"id": "s", "type": "SCHEMA", "name": sch}, {"id": "c", "type": "CATALOG", "name": cat}],
}

schema(cat, name) := {"id": "s", "type": "SCHEMA", "name": name, "parents": [{"id": "c", "type": "CATALOG", "name": cat}]}

catalog(name) := {"id": "c", "type": "CATALOG", "name": name, "parents": []}

ask(email, privilege, resource) := {"principal": {"id": "u", "email": email}, "privilege": privilege, "resource": resource}

users := {"carol": "carol@aml.local"}

on_alert := {"users": ["carol"], "catalogs": ["aml_ibm"], "schema": "gold", "tables": ["alert"], "privileges": ["SELECT"]}

with_grant(grant) := array.concat(data.grants, [grant])

test_a_table_grant_gives_that_table_and_the_way_to_it_only if {
	uc.allow with input as ask("carol@aml.local", "SELECT", table("aml_ibm", "gold", "alert"))
		with data.grants as with_grant(on_alert) with data.users as users
	uc.allow with input as ask("carol@aml.local", "USE_SCHEMA", schema("aml_ibm", "gold"))
		with data.grants as with_grant(on_alert) with data.users as users
	uc.allow with input as ask("carol@aml.local", "USE_CATALOG", catalog("aml_ibm"))
		with data.grants as with_grant(on_alert) with data.users as users
	not uc.allow with input as ask("carol@aml.local", "SELECT", table("aml_ibm", "gold", "aml_case"))
		with data.grants as with_grant(on_alert) with data.users as users
	not uc.allow with input as ask("carol@aml.local", "USE_SCHEMA", schema("aml_ibm", "silver"))
		with data.grants as with_grant(on_alert) with data.users as users
}

test_a_table_grant_gives_no_right_on_the_schema_itself if {
	grant := object.union(on_alert, {"privileges": ["CREATE_TABLE", "SELECT"]})
	not uc.allow with input as ask("carol@aml.local", "CREATE_TABLE", schema("aml_ibm", "gold"))
		with data.grants as with_grant(grant) with data.users as users
}

test_a_grant_limited_to_columns_gives_nothing_through_unity_catalog if {
	columns := object.union(on_alert, {"columns": ["alert_id", "score"]})
	not uc.allow with input as ask("carol@aml.local", "SELECT", table("aml_ibm", "gold", "alert"))
		with data.grants as with_grant(columns) with data.users as users
	not uc.allow with input as ask("carol@aml.local", "USE_CATALOG", catalog("aml_ibm"))
		with data.grants as with_grant(columns) with data.users as users
	every_column := object.union(on_alert, {"columns": ["*"]})
	uc.allow with input as ask("carol@aml.local", "SELECT", table("aml_ibm", "gold", "alert"))
		with data.grants as with_grant(every_column) with data.users as users
}

test_a_table_deny_refuses_that_table_only if {
	deny := {"name": "d", "groups": ["grp_analyst"], "catalogs": ["aml_ibm"], "schema": "gold", "tables": ["alert"], "privileges": ["*"]}
	not uc.allow with input as ask("analyst1@aml.local", "SELECT", table("aml_ibm", "gold", "alert")) with data.denies as [deny]
	uc.allow with input as ask("analyst1@aml.local", "SELECT", table("aml_ibm", "gold", "aml_case")) with data.denies as [deny]
	uc.allow with input as ask("analyst1@aml.local", "USE_SCHEMA", schema("aml_ibm", "gold")) with data.denies as [deny]
}

test_a_deny_limited_to_columns_refuses_the_whole_table if {
	deny := {
		"name": "d", "groups": ["grp_analyst"], "catalogs": ["aml_ibm"], "schema": "gold", "tables": ["alert"],
		"columns": ["score"], "privileges": ["SELECT"],
	}
	not uc.allow with input as ask("analyst1@aml.local", "SELECT", table("aml_ibm", "gold", "alert")) with data.denies as [deny]
}

test_a_table_grant_in_every_schema_follows_the_table_name if {
	grant := object.union(on_alert, {"schema": "*"})
	uc.allow with input as ask("carol@aml.local", "SELECT", table("aml_ibm", "silver", "alert"))
		with data.grants as with_grant(grant) with data.users as users
	not uc.allow with input as ask("carol@aml.local", "SELECT", table("aml_ibm", "silver", "transaction"))
		with data.grants as with_grant(grant) with data.users as users
}

test_a_table_list_that_is_not_a_list_gives_nothing_and_denies_everything if {
	broken := object.union(on_alert, {"tables": "alert"})
	not uc.allow with input as ask("carol@aml.local", "SELECT", table("aml_ibm", "gold", "alert"))
		with data.grants as with_grant(broken) with data.users as users
	deny := {"name": "d", "groups": ["grp_analyst"], "catalogs": ["aml_ibm"], "schema": "gold", "tables": "alert", "privileges": ["*"]}
	not uc.allow with input as ask("analyst1@aml.local", "SELECT", table("aml_ibm", "gold", "aml_case")) with data.denies as [deny]
}

test_a_table_grant_does_not_reach_a_volume_or_function_of_that_name if {
	grant := object.union(on_alert, {"privileges": ["SELECT", "READ_VOLUME", "EXECUTE"]})
	volume := object.union(table("aml_ibm", "gold", "alert"), {"type": "VOLUME"})
	function := object.union(table("aml_ibm", "gold", "alert"), {"type": "FUNCTION"})
	not uc.allow with input as ask("carol@aml.local", "READ_VOLUME", volume)
		with data.grants as with_grant(grant) with data.users as users
	not uc.allow with input as ask("carol@aml.local", "EXECUTE", function)
		with data.grants as with_grant(grant) with data.users as users
}

test_tables_or_columns_that_are_not_lists_give_not_even_the_way_in if {
	every broken in [
		object.union(on_alert, {"tables": "alert"}), object.union(on_alert, {"tables": {"a": "*"}}),
		object.union(on_alert, {"tables": null}), object.union(on_alert, {"columns": {"a": "*"}}),
	] {
		not uc.allow with input as ask("carol@aml.local", "USE_CATALOG", catalog("aml_ibm"))
			with data.grants as with_grant(broken) with data.users as users
		not uc.allow with input as ask("carol@aml.local", "USE_SCHEMA", schema("aml_ibm", "gold"))
			with data.grants as with_grant(broken) with data.users as users
		not uc.allow with input as ask("carol@aml.local", "SELECT", table("aml_ibm", "gold", "alert"))
			with data.grants as with_grant(broken) with data.users as users
	}
}

test_a_deny_with_an_empty_table_list_refuses_every_table_it_covers if {
	deny := {"name": "d", "groups": ["grp_analyst"], "catalogs": ["aml_ibm"], "schema": "gold", "tables": [], "privileges": ["*"]}
	not uc.allow with input as ask("analyst1@aml.local", "SELECT", table("aml_ibm", "gold", "aml_case")) with data.denies as [deny]
}
