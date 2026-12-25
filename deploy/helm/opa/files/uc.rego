# Rights on the catalog (doc 06 s3, s7.5). Unity Catalog OSS 0.8 asks one question for each privilege it needs and takes
# `result.allow`; it does not send groups. A grant or a deny names its subjects: Keycloak users by username and Keycloak groups
# (`users`, `groups`; doc 14 s16.7), which the console's bundle resolves (data.users: username -> e-mail, data.groups: group ->
# usernames), or a role of data.roles (`role`, `roles`), the older form that the console replaces.
#
# The question (https://github.com/unitycatalog/unitycatalog/blob/v0.8.0/docs/server/auth.md):
#   input.principal = {id, email}          the UC user; `email` is what data.json lists
#   input.privilege                        USE_CATALOG, USE_SCHEMA, SELECT, MODIFY, BROWSE, READ_METADATA, OWNER, ...
#   input.resource = {id, type, name, parents}   parents run from the schema up to the catalog; a catalog has none
#
# Only the catalog, the schema and what is below a schema (table, volume, function, model) are decided by data.json. Everything
# else (the metastore, credentials, OWNER, MANAGE, creating catalogs) is for the bootstrap admin only; external locations have
# their own list (location_grants).
# Column masks and row filters are not here: UC cannot carry them (doc 06 s6.6), the Spark extension does.
package aml.uc

import rego.v1

# URL for decision-url: /v1/data/aml/uc/decision
default decision := {"allow": false}

decision := {"allow": allow}

default allow := false

# The break-glass admin of Git (data.bootstrap_admin) is above everything, denies included.
allow if input.principal.email == data.bootstrap_admin

# The lookup identity of the AML Access Console (data.console_lookup, in Git like the admin; doc 14 s9, Ranger's "lookup user")
# finds the names of catalogs, schemas and tables for the Resources page: BROWSE only, so it never reads a row nor uses a
# catalog. A deny does not hide a name from it, or the console could not show what the deny covers.
allow if {
	input.principal.email == data.console_lookup
	input.privilege == "BROWSE"
	scope.catalog
}

# Everyone else needs a grant, and no deny (doc 14 s16.1, Ranger's order): a deny that covers the request refuses it unless one
# of the principal's roles is among its except_roles, whatever the grants say.
allow if {
	granted
	not denied
}

# Seeing the catalog or the schema needs a right somewhere below it (UC asks USE_CATALOG and USE_SCHEMA before anything else).
granted if {
	input.privilege == "USE_CATALOG"
	some grant in grants
	scope.catalog in grant.catalogs
	not metadata_only(grant)
}

granted if {
	input.privilege == "USE_SCHEMA"
	some grant in grants
	grant_schema(grant)
	not metadata_only(grant)
}

# Any other privilege must be written in a grant that covers the resource.
granted if {
	not input.privilege in {"USE_CATALOG", "USE_SCHEMA"}
	some grant in grants
	grant_covers(grant)
	input.privilege in grant.privileges
}

# External locations have no catalog: who may put a table on one is listed by name (data.location_grants). Only the identity that
# creates the tables of the contracts is there.
granted if {
	input.resource.type == "EXTERNAL_LOCATION"
	some grant in data.location_grants
	names_principal(grant)
	active(grant)
	input.resource.name in grant.locations
	input.privilege in grant.privileges
}

# --- helpers

roles contains role if {
	some role, members in data.roles
	input.principal.email in members
}

grants contains grant if {
	some grant in data.grants
	names_principal(grant)
	active(grant)
	not column_limited(grant)
	not malformed_resource(grant)
}

# Tables or columns that are not lists cannot be read: such a grant gives nothing, not even the way in.
malformed_resource(entry) if {
	some field in ["tables", "columns"]
	field in object.keys(entry)
	not is_array(entry[field])
}

# Unity Catalog asks about a table, never a column (doc 14 s16.8): a grant limited to some columns gives nothing here, the
# Spark extension of phase 6 reads it. Columns that are not a list count as limited.
column_limited(entry) if not "*" in object.get(entry, "columns", ["*"])

# Who the principal is in Keycloak: Unity Catalog sends the e-mail, the bundle says which username has it.
default users := {}

users := data.users

default groups := {}

groups := data.groups

# E-mails are compared without case; an empty e-mail is nobody.
usernames contains name if {
	input.principal.email != ""
	some name, email in users
	lower(email) == lower(input.principal.email)
}

# A right goes to one account: when two accounts share the e-mail neither gets a user or group grant (a deny reaches both).
username := name if {
	count(usernames) == 1
	some name in usernames
}

member_of contains group if {
	some group, members in groups
	username in members
}

# Every group any account of that e-mail is in, for the denies.
any_member_of contains group if {
	some group, members in groups
	some name in usernames
	name in members
}

names_principal(entry) if entry.role in roles

names_principal(entry) if username in object.get(entry, "users", [])

names_principal(entry) if {
	some group in object.get(entry, "groups", [])
	group in member_of
}

# A grant may have an end date (and a start date), RFC 3339 (doc 14 s16.2): it stops at that moment, with no new version.
active(grant) if {
	started(grant)
	not ended(grant)
}

started(grant) if not grant.valid_from

started(grant) if time.parse_rfc3339_ns(grant.valid_from) <= time.now_ns()

ended(grant) if time.now_ns() >= time.parse_rfc3339_ns(grant.valid_until)

# --- denies: the fixed ones of Git (data.fixed_denies, next to bootstrap_admin: the console cannot remove them) and those of the
# console (data.denies, a root of its bundle). A deny names roles, users or groups; "*" in any of them means everyone, and
# privileges may be "*" too. Its exceptions (except_roles, except_users, except_groups) spare one account, like a grant.

default fixed_denies := []

fixed_denies := data.fixed_denies

default console_denies := []

console_denies := data.denies

denied if {
	some deny in array.concat(fixed_denies, console_denies)
	deny_names_principal(deny)
	not excepted(deny)
	deny_covers(deny)
	deny_names_privilege(deny)
}

deny_names_principal(deny) if {
	some kind in ["roles", "users", "groups"]
	"*" in object.get(deny, kind, [])
}

deny_names_principal(deny) if {
	some role in roles
	role in object.get(deny, "roles", [])
}

deny_names_principal(deny) if {
	some name in usernames
	name in object.get(deny, "users", [])
}

deny_names_principal(deny) if {
	some group in any_member_of
	group in object.get(deny, "groups", [])
}

# Fail closed: when the maps cannot place who asks (no account with that e-mail, or no group map at all), a deny that names
# users or groups applies to them; so does a deny whose subjects are not a list.
deny_names_principal(deny) if {
	count(usernames) == 0
	some kind in ["users", "groups"]
	count(object.get(deny, kind, [])) > 0
}

deny_names_principal(deny) if {
	count(object.get(deny, "groups", [])) > 0
	not data.groups
}

deny_names_principal(deny) if {
	some kind in ["roles", "users", "groups"]
	kind in object.keys(deny)
	not is_array(deny[kind])
}

excepted(deny) if {
	some role in roles
	role in object.get(deny, "except_roles", [])
}

excepted(deny) if username in object.get(deny, "except_users", [])

excepted(deny) if {
	some group in member_of
	group in object.get(deny, "except_groups", [])
}

deny_covers(deny) if {
	deny_catalog(deny)
	deny.schema == "*"
	deny_table(deny)
}

deny_covers(deny) if {
	deny_catalog(deny)
	deny.schema == scope.schema
	deny_table(deny)
}

# A deny on some tables refuses those tables; one on some columns refuses the whole table (Unity Catalog cannot do less);
# tables that are not a list refuse everything the deny covers otherwise.
deny_table(deny) if "*" in object.get(deny, "tables", ["*"])

deny_table(deny) if {
	scope.table != ""
	scope.table in deny.tables
}

deny_table(deny) if not is_array(object.get(deny, "tables", ["*"]))

deny_table(deny) if count(object.get(deny, "tables", ["*"])) == 0 # an empty list (a slip in Git) refuses every table

deny_catalog(deny) if "*" in deny.catalogs

deny_catalog(deny) if scope.catalog in deny.catalogs

deny_names_privilege(deny) if "*" in deny.privileges

deny_names_privilege(deny) if input.privilege in deny.privileges

# Where the resource sits. The metastore and the objects outside the three levels have no scope, so only the admin passes.
scope := {"catalog": input.resource.name, "schema": "", "table": ""} if input.resource.type == "CATALOG"

scope := {"catalog": input.resource.parents[0].name, "schema": input.resource.name, "table": ""} if {
	input.resource.type == "SCHEMA"
}

scope := {"catalog": input.resource.parents[1].name, "schema": input.resource.parents[0].name, "table": input.resource.name} if {
	input.resource.type in {"TABLE", "VOLUME", "FUNCTION", "REGISTERED_MODEL"}
	count(input.resource.parents) == 2
}

# A grant on `schema: "*"` covers the whole catalog (a catalog-level privilege, like BROWSE, only exists there). A grant on
# some tables (`tables`, doc 14 s16.8) covers those tables only, in its schema or in every schema; on the schema itself it
# opens the way (USE_SCHEMA) and nothing else.
grant_covers(grant) if {
	grant_schema(grant)
	grant_table(grant)
}

grant_schema(grant) if {
	scope.catalog in grant.catalogs
	grant.schema == "*"
}

grant_schema(grant) if {
	scope.catalog in grant.catalogs
	grant.schema == scope.schema
}

grant_table(grant) if "*" in object.get(grant, "tables", ["*"])

grant_table(grant) if {
	input.resource.type == "TABLE" # not a volume, function or model that has the name of a table
	scope.table != ""
	scope.table in grant.tables
}

# BROWSE and READ_METADATA let a user find an object, not read it, so they do not make the catalog usable.
metadata_only(grant) if {
	every privilege in grant.privileges {
		privilege in {"BROWSE", "READ_METADATA"}
	}
}
