# Grants and denies that name Keycloak users (by username) and groups (doc 14 s16.7), next to the roles they replace.
# Unity Catalog sends only the e-mail: the console's bundle maps usernames to e-mails (data.users) and groups to usernames
# (data.groups). These tests give both roots by hand; the real data.json has neither yet, so its rules keep their answers.
package aml.subjects_test

import rego.v1

import data.aml.uc

table(cat, sch, name) := {
	"id": "t", "type": "TABLE", "name": name,
	"parents": [{"id": "s", "type": "SCHEMA", "name": sch}, {"id": "c", "type": "CATALOG", "name": cat}],
}

catalog(name) := {"id": "c", "type": "CATALOG", "name": name, "parents": []}

input_for(email, privilege, resource) := {"principal": {"id": "u", "email": email}, "privilege": privilege, "resource": resource}

gold := table("aml_ibm", "gold", "alert")

labels := table("aml_labels", "ibm", "txn_label")

users := {
	"carol": "carol@aml.local", "dave": "dave@aml.local",
	"twin-a": "twin@aml.local", "twin-b": "twin@aml.local", # two accounts, one e-mail
}

groups := {"grp_reporting": ["carol"], "grp_twins": ["twin-a", "twin-b"]}

with_grant(grant) := array.concat(data.grants, [grant])

by_user := {"users": ["carol"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}

by_group := {"groups": ["grp_reporting"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}

test_a_grant_to_a_username_is_found_through_the_email_unity_catalog_sends if {
	uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_user) with data.users as users with data.groups as groups
	uc.allow with input as input_for("carol@aml.local", "USE_CATALOG", catalog("aml_ibm"))
		with data.grants as with_grant(by_user) with data.users as users with data.groups as groups
	not uc.allow with input as input_for("dave@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_user) with data.users as users with data.groups as groups
}

test_a_grant_to_a_group_reaches_its_members_only if {
	uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_group) with data.users as users with data.groups as groups
	not uc.allow with input as input_for("dave@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_group) with data.users as users with data.groups as groups
}

test_without_the_maps_a_user_or_group_grant_gives_nothing if {
	not uc.allow with input as input_for("carol@aml.local", "SELECT", gold) with data.grants as with_grant(by_user)
	not uc.allow with input as input_for("carol@aml.local", "SELECT", gold) with data.grants as with_grant(by_group)
}

test_two_accounts_with_one_email_get_no_user_or_group_grant if {
	not uc.allow with input as input_for("twin@aml.local", "SELECT", gold)
		with data.grants as with_grant({"users": ["twin-a"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
		with data.users as users with data.groups as groups
	not uc.allow with input as input_for("twin@aml.local", "SELECT", gold)
		with data.grants as with_grant({"groups": ["grp_twins"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
		with data.users as users with data.groups as groups
}

test_a_role_grant_still_works_next_to_the_new_subjects if {
	uc.allow with input as input_for("analyst1@aml.local", "SELECT", gold) with data.users as users with data.groups as groups
}

test_a_deny_on_a_user_or_a_group_beats_their_grant if {
	uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_user) with data.users as users with data.groups as groups
	not uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_user) with data.users as users with data.groups as groups
		with data.denies as [{"users": ["carol"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}]
	not uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_user) with data.users as users with data.groups as groups
		with data.denies as [{"groups": ["grp_reporting"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

test_a_deny_on_everyone_spares_only_its_excepted_users_and_groups if {
	deny := {"users": ["*"], "except_users": ["carol"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
	uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_group) with data.users as users with data.groups as groups with data.denies as [deny]
	not uc.allow with input as input_for("analyst1@aml.local", "SELECT", gold)
		with data.users as users with data.groups as groups with data.denies as [deny]
	by_group_deny := {"groups": ["*"], "except_groups": ["grp_reporting"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
	uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_group) with data.users as users with data.groups as groups with data.denies as [by_group_deny]
}

test_a_deny_reaches_an_account_that_shares_its_email if {
	# an exception or a grant needs one account; a deny reaches every account the e-mail could be
	not uc.allow with input as input_for("twin@aml.local", "SELECT", gold)
		with data.grants as with_grant({"role": "analyst", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
		with data.roles as object.union(data.roles, {"analyst": ["twin@aml.local"]})
		with data.users as users with data.groups as groups
		with data.denies as [{"groups": ["grp_twins"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

test_the_fixed_denies_still_hold_for_a_user_grant if {
	not uc.allow with input as input_for("carol@aml.local", "SELECT", labels)
		with data.grants as with_grant({"users": ["carol"], "catalogs": ["aml_labels"], "schema": "*", "privileges": ["SELECT"]})
		with data.users as users with data.groups as groups
}

test_a_location_grant_may_name_a_user if {
	location := {"id": "l", "type": "EXTERNAL_LOCATION", "name": "lake", "parents": []}
	uc.allow with input as input_for("carol@aml.local", "CREATE_EXTERNAL_TABLE", location)
		with data.location_grants as [{"users": ["carol"], "locations": ["lake"], "privileges": ["CREATE_EXTERNAL_TABLE"]}]
		with data.users as users with data.groups as groups
}

# --- a deny fails closed: when the maps cannot say who asks, a deny that names users or groups still applies

role_grant := {"role": "analyst", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}

test_a_user_or_group_deny_applies_when_there_are_no_maps if {
	not uc.allow with input as input_for("analyst1@aml.local", "SELECT", gold) with data.grants as with_grant(role_grant)
		with data.denies as [{"users": ["someone"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
	not uc.allow with input as input_for("analyst1@aml.local", "SELECT", gold) with data.grants as with_grant(role_grant)
		with data.denies as [{"groups": ["grp_reporting"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

test_a_group_deny_applies_when_only_the_users_map_is_there if {
	not uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_user) with data.users as users
		with data.denies as [{"groups": ["grp_reporting"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

test_a_group_member_missing_from_the_users_map_is_still_denied if {
	not uc.allow with input as input_for("analyst1@aml.local", "SELECT", gold) with data.grants as with_grant(role_grant)
		with data.users as users with data.groups as {"grp_x": ["analyst1"]}
		with data.denies as [{"groups": ["grp_x"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

test_a_deny_on_one_user_leaves_another_resolved_user_alone if {
	uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_user) with data.users as users with data.groups as groups
		with data.denies as [{"users": ["dave"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

test_a_deny_with_a_subject_that_is_not_a_list_applies_to_everyone if {
	not uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_user) with data.users as users with data.groups as groups
		with data.denies as [{"users": "dave", "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

# --- e-mails: compared without case; an empty e-mail is nobody

test_the_email_is_compared_without_case if {
	uc.allow with input as input_for("Carol@AML.local", "SELECT", gold)
		with data.grants as with_grant(by_user) with data.users as users with data.groups as groups
	not uc.allow with input as input_for("analyst1@aml.local", "SELECT", gold)
		with data.users as object.union(users, {"an": "Analyst1@aml.local"}) with data.groups as groups
		with data.denies as [{"users": ["an"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

test_an_empty_email_is_nobody if {
	not uc.allow with input as input_for("", "SELECT", gold)
		with data.grants as with_grant({"users": ["ghost"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
		with data.users as {"ghost": ""} with data.groups as {}
}

# --- a shared e-mail: a deny reaches any of its accounts, an exception spares none

test_a_deny_on_one_of_two_accounts_of_an_email_reaches_the_email if {
	not uc.allow with input as input_for("twin@aml.local", "SELECT", gold) with data.grants as with_grant(role_grant)
		with data.roles as object.union(data.roles, {"analyst": ["twin@aml.local"]})
		with data.users as users with data.groups as {"grp_b": ["twin-b"]}
		with data.denies as [{"groups": ["grp_b"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
	not uc.allow with input as input_for("twin@aml.local", "SELECT", gold) with data.grants as with_grant(role_grant)
		with data.roles as object.union(data.roles, {"analyst": ["twin@aml.local"]})
		with data.users as users with data.groups as groups
		with data.denies as [{"users": ["twin-b"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

test_an_exception_does_not_spare_a_shared_email if {
	not uc.allow with input as input_for("twin@aml.local", "SELECT", gold) with data.grants as with_grant(role_grant)
		with data.roles as object.union(data.roles, {"analyst": ["twin@aml.local"]})
		with data.users as users with data.groups as groups
		with data.denies as [{"users": ["*"], "except_users": ["twin-a"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
	not uc.allow with input as input_for("twin@aml.local", "SELECT", gold) with data.grants as with_grant(role_grant)
		with data.roles as object.union(data.roles, {"analyst": ["twin@aml.local"]})
		with data.users as users with data.groups as groups
		with data.denies as [{"users": ["*"], "except_groups": ["grp_twins"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

# --- exceptions are exact; a "*" in them spares nobody

test_an_excepted_group_spares_only_its_members if {
	deny := {"groups": ["*"], "except_groups": ["grp_reporting"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
	not uc.allow with input as input_for("dave@aml.local", "SELECT", gold)
		with data.grants as with_grant({"users": ["dave"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
		with data.users as users with data.groups as groups with data.denies as [deny]
}

test_a_star_in_an_exception_spares_nobody if {
	not uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(by_user) with data.users as users with data.groups as groups
		with data.denies as [{"users": ["*"], "except_users": ["*"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
}

# --- the other parts of a grant still count

test_an_ended_user_or_group_grant_gives_nothing if {
	not uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(object.union(by_user, {"valid_until": "2020-01-01T00:00:00Z"}))
		with data.users as users with data.groups as groups
	not uc.allow with input as input_for("carol@aml.local", "SELECT", gold)
		with data.grants as with_grant(object.union(by_group, {"valid_until": "2020-01-01T00:00:00Z"}))
		with data.users as users with data.groups as groups
}

test_a_location_grant_may_name_a_group if {
	location := {"id": "l", "type": "EXTERNAL_LOCATION", "name": "lake", "parents": []}
	uc.allow with input as input_for("carol@aml.local", "CREATE_EXTERNAL_TABLE", location)
		with data.location_grants as [{"groups": ["grp_reporting"], "locations": ["lake"], "privileges": ["CREATE_EXTERNAL_TABLE"]}]
		with data.users as users with data.groups as groups
	not uc.allow with input as input_for("dave@aml.local", "CREATE_EXTERNAL_TABLE", location)
		with data.location_grants as [{"groups": ["grp_reporting"], "locations": ["lake"], "privileges": ["CREATE_EXTERNAL_TABLE"]}]
		with data.users as users with data.groups as groups
}
