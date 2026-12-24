#!/bin/sh
# Main container of the provisioner Job: for each name in $WORK/names, make the role and the database of that name, owned by
# that role, idempotently. The password is read by psql from $WORK/<name>.password (never on a command line); the role is set
# again to exactly: LOGIN, that password, no SUPERUSER/CREATEDB/CREATEROLE, CONNECTION LIMIT $WORK/<name>.limit. PUBLIC loses
# every right on the database. Connection: PGHOST, PGUSER (the superuser), PGPASSWORD. CI runs it twice against a real Postgres.
set -eu
WORK="${WORK:-/work}"
while read -r name; do
  [ -n "$name" ] || continue
  psql -v ON_ERROR_STOP=1 -q -X --dbname postgres -v name="$name" -v limit="$(cat "$WORK/$name.limit")" <<SQL
\set password \`cat "$WORK/$name.password"\`
SELECT format('CREATE ROLE %I LOGIN', :'name') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'name') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE CONNECTION LIMIT %s',
              :'name', :'password', (:'limit')::int) \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'name', :'name') WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'name') \gexec
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'name') \gexec
SQL
  echo "database and role ready: $name"
done < "$WORK/names"
