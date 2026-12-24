#!/usr/bin/env bash
# Makes the Postgres role and the database `aml_access` of the AML Access Console (doc 14). Run it once, AFTER create-secrets.sh
# made the key `aml_access` of the Secret postgres-users, and before the console's pod can start (it restarts until the database exists).
# The role owns its database and nothing else: no superuser, no CREATEDB, no CREATEROLE, at most 5 connections. The console creates
# its own tables at start (access-console/src/aml_access_console/store.py).
# Idempotent: running it again resets the password to the one in the Secret. The passwords are never printed.
# Undo (as the superuser; this deletes every version of the policy): DROP DATABASE aml_access; DROP ROLE aml_access;
set -euo pipefail
PLATFORM="${PLATFORM_NS:-platform}"
password="$(kubectl -n "$PLATFORM" get secret postgres-users -o 'jsonpath={.data.aml_access}' | base64 -d)"
admin="$(kubectl -n "$PLATFORM" get secret postgres-admin -o jsonpath='{.data.password}' | base64 -d)"
[[ "$password" =~ ^[A-Za-z0-9]+$ ]] || { echo "the key aml_access of postgres-users must be letters and digits only (run create-secrets.sh)" >&2; exit 1; }
psql_admin() {
  kubectl -n "$PLATFORM" exec -i postgres-0 -- env PGPASSWORD="$admin" psql -v ON_ERROR_STOP=1 -q --username postgres --dbname postgres "$@"
}
psql_admin <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'aml_access') THEN CREATE ROLE aml_access LOGIN; END IF;
END \$\$;
ALTER ROLE aml_access WITH LOGIN PASSWORD '$password' NOSUPERUSER NOCREATEDB NOCREATEROLE CONNECTION LIMIT 5;
SQL
# CREATE DATABASE cannot run inside a DO block or a transaction: check first, then create.
if [ "$(psql_admin -tA -c "SELECT 1 FROM pg_database WHERE datname = 'aml_access'")" != "1" ]; then
  psql_admin -c "CREATE DATABASE aml_access OWNER aml_access"
fi
psql_admin -c "REVOKE ALL ON DATABASE aml_access FROM PUBLIC"
echo "database aml_access ready (owner aml_access)"
