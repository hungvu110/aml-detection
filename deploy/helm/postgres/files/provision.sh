#!/bin/sh
# Main container of the provisioner Job: for each name in $WORK/names, make the role and the database of that name, owned by
# that role, idempotently. The password is read by psql from $WORK/<name>.password (never on a command line); the role is set
# again to exactly: LOGIN, that password, no SUPERUSER/CREATEDB/CREATEROLE, CONNECTION LIMIT $WORK/<name>.limit. PUBLIC loses
# every right on the database. Connection: PGHOST, PGUSER (the superuser), PGPASSWORD. CI runs it twice against a real Postgres.
# Optional files (fetch_passwords.py writes them; missing means the default): <name>.database "no" makes a login role only;
# <name>.member_of and <name>.connect are comma lists of roles to join (a role_* that is no longer listed is left) and of databases to CONNECT to (one that does not exist yet
# is skipped, the next run grants it); <name>.read_only "on" and <name>.timeout (10s) are set on the role, or reset.
# Before the names, because a login can be a member of a role that they make: each <database>.<schema>.sql beside this script, run as the
# superuser in one transaction, in a database that is owned by a role of its name without a login. They too do nothing the second time.
set -eu
WORK="${WORK:-/work}"
SCHEMAS="${SCHEMAS:-$(dirname "$0")}"
for file in "$SCHEMAS"/*.*.sql; do
  [ -f "$file" ] || continue
  database="$(basename "$file" | cut -d. -f1)"
  psql -v ON_ERROR_STOP=1 -q -X --dbname postgres -v name="$database" <<'SQL'
SELECT format('CREATE ROLE %I NOLOGIN', :'name') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'name') \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'name', :'name') WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'name') \gexec
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'name') \gexec
SQL
  PGOPTIONS="-c client_min_messages=warning" psql -v ON_ERROR_STOP=1 -q -X --single-transaction --dbname "$database" -f "$file"
  echo "schema ready: $(basename "$file" .sql)"
done
while read -r name; do
  [ -n "$name" ] || continue
  opt() { if [ -f "$WORK/$name.$1" ]; then cat "$WORK/$name.$1"; else printf '%s' "$2"; fi; }
  psql -v ON_ERROR_STOP=1 -q -X --dbname postgres -v name="$name" -v limit="$(cat "$WORK/$name.limit")" \
    -v database="$(opt database yes)" -v memberof="$(opt member_of '')" -v readonly="$(opt read_only off)" \
    -v timeout="$(opt timeout '')" -v connect="$(opt connect '')" <<SQL
\set password \`cat "$WORK/$name.password"\`
SELECT format('CREATE ROLE %I LOGIN', :'name') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'name') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE CONNECTION LIMIT %s',
              :'name', :'password', (:'limit')::int) \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'name', :'name')
  WHERE :'database' = 'yes' AND NOT EXISTS (SELECT FROM pg_database WHERE datname = :'name') \gexec
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'name') WHERE :'database' = 'yes' \gexec
SELECT format('GRANT %I TO %I', r, :'name') FROM unnest(string_to_array(:'memberof', ',')) AS r
  WHERE r <> '' AND NOT pg_has_role(:'name', r, 'member') \gexec
SELECT format('REVOKE %I FROM %I', r.rolname, :'name') FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.roleid JOIN pg_roles l ON l.oid = m.member
  WHERE l.rolname = :'name' AND r.rolname LIKE 'role\_%' AND r.rolname <> ALL (string_to_array(:'memberof', ',')) \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO %I', d, :'name') FROM unnest(string_to_array(:'connect', ',')) AS d
  WHERE d <> '' AND EXISTS (SELECT FROM pg_database WHERE datname = d) \gexec
SELECT format('ALTER ROLE %I SET default_transaction_read_only = on', :'name') WHERE :'readonly' = 'on' \gexec
SELECT format('ALTER ROLE %I RESET default_transaction_read_only', :'name') WHERE :'readonly' <> 'on' \gexec
SELECT format('ALTER ROLE %I SET statement_timeout = %L', :'name', :'timeout') WHERE :'timeout' <> '' \gexec
SELECT format('ALTER ROLE %I RESET statement_timeout', :'name') WHERE :'timeout' = '' \gexec
SQL
  echo "role ready: $name ($(opt database yes | sed 's/yes/with its database/;s/no/login only/'))"
done < "$WORK/names"
