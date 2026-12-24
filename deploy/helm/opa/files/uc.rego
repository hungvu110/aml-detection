# Rights on the catalog (doc 06 s3, s7.5). Unity Catalog OSS 0.8 asks one question for each privilege it needs and takes
# `result.allow`; it does not send groups, so the roles of a user come from data.json (doc 06 s7.4: the generator will write
# that file from policy.yaml and the Keycloak groups; until then it is kept by hand and checked by the tests in tests/).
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
	grant_covers(grant)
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
	grant.role in roles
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
	grant.role in roles
	active(grant)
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
# console (data.denies, a root of its bundle). roles and privileges may be "*" (every role, every privilege).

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

deny_names_principal(deny) if "*" in deny.roles

deny_names_principal(deny) if {
	some role in roles
	role in deny.roles
}

excepted(deny) if {
	some role in roles
	role in object.get(deny, "except_roles", [])
}

deny_covers(deny) if {
	deny_catalog(deny)
	deny.schema == "*"
}

deny_covers(deny) if {
	deny_catalog(deny)
	deny.schema == scope.schema
}

deny_catalog(deny) if "*" in deny.catalogs

deny_catalog(deny) if scope.catalog in deny.catalogs

deny_names_privilege(deny) if "*" in deny.privileges

deny_names_privilege(deny) if input.privilege in deny.privileges

# Where the resource sits. The metastore and the objects outside the three levels have no scope, so only the admin passes.
scope := {"catalog": input.resource.name, "schema": ""} if input.resource.type == "CATALOG"

scope := {"catalog": input.resource.parents[0].name, "schema": input.resource.name} if input.resource.type == "SCHEMA"

scope := {"catalog": input.resource.parents[1].name, "schema": input.resource.parents[0].name} if {
	input.resource.type in {"TABLE", "VOLUME", "FUNCTION", "REGISTERED_MODEL"}
	count(input.resource.parents) == 2
}

# A grant on `schema: "*"` covers the whole catalog (a catalog-level privilege, like BROWSE, only exists there).
grant_covers(grant) if {
	scope.catalog in grant.catalogs
	grant.schema == "*"
}

grant_covers(grant) if {
	scope.catalog in grant.catalogs
	grant.schema == scope.schema
}

# BROWSE and READ_METADATA let a user find an object, not read it, so they do not make the catalog usable.
metadata_only(grant) if {
	every privilege in grant.privileges {
		privilege in {"BROWSE", "READ_METADATA"}
	}
}
