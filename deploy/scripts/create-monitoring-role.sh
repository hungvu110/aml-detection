#!/usr/bin/env bash
# Makes the Postgres role `monitoring` that the postgres-exporter and the pipeline-exporter log in with. Run it once, AFTER
# create-secrets.sh made the Secret postgres-monitoring and BEFORE the exporters are deployed (they would only restart until the role exists).
# What the role can do, and nothing else:
#   - pg_monitor: read the statistics views of the whole server (connections, sizes, locks). It cannot read the tables of Keycloak or Unity Catalog.
#   - in the database `airflow`: SELECT on the two tables `dag` and `dag_run` (days done, failed runs, paused).
#   - every session is read-only, has a statement timeout of 10 s and at most 5 connections.
# Idempotent: running it again resets the password to the one in the Secret and repeats the grants. The passwords are never printed.
# Undo: DROP OWNED BY monitoring; DROP ROLE monitoring;   (as the superuser, in each database where it was granted: postgres and airflow)
set -euo pipefail
PLATFORM="${PLATFORM_NS:-platform}"; MONITORING="${MONITORING_NS:-monitoring}"
password="$(kubectl -n "$MONITORING" get secret postgres-monitoring -o jsonpath='{.data.password}' | base64 -d)"
admin="$(kubectl -n "$PLATFORM" get secret postgres-admin -o jsonpath='{.data.password}' | base64 -d)"
[[ "$password" =~ ^[A-Za-z0-9]+$ ]] || { echo "the password of postgres-monitoring must be letters and digits only" >&2; exit 1; }
psql_in() {  # psql_in <database>: the SQL comes on stdin
  kubectl -n "$PLATFORM" exec -i postgres-0 -- env PGPASSWORD="$admin" psql -v ON_ERROR_STOP=1 -q --username postgres --dbname "$1"
}
psql_in postgres <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'monitoring') THEN CREATE ROLE monitoring LOGIN; END IF;
END \$\$;
ALTER ROLE monitoring WITH LOGIN PASSWORD '$password' NOSUPERUSER NOCREATEDB NOCREATEROLE CONNECTION LIMIT 5;
ALTER ROLE monitoring SET default_transaction_read_only = on;
ALTER ROLE monitoring SET statement_timeout = '10s';
GRANT pg_monitor TO monitoring;
SQL
psql_in airflow <<'SQL'
GRANT CONNECT ON DATABASE airflow TO monitoring;
GRANT USAGE ON SCHEMA public TO monitoring;
GRANT SELECT ON dag, dag_run TO monitoring;
SQL
echo "role monitoring ready (pg_monitor, SELECT on airflow.dag and airflow.dag_run)"
