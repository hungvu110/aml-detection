#!/usr/bin/env bash
# What Airflow needs once, after its first sync, and cannot declare itself. Idempotent.
#   1. Keycloak: the scopes, resources, permissions and roles of the auth manager (the provider's own command), then which group of
#      the realm aml gets which Airflow role: admin -> Admin; analyst and auditor -> Viewer; the other groups get nothing.
#   2. Airflow: the pool `spark` with one slot (doc 08 s3.2).
# The password of the Keycloak admin is read from the cluster and passed on stdin; it is not printed.
set -euo pipefail
kc_user="$(kubectl -n platform get secret keycloak-admin -o jsonpath='{.data.username}' | base64 -d)"
kubectl -n platform get secret keycloak-admin -o jsonpath='{.data.password}' | base64 -d |
  kubectl -n aml exec -i deploy/airflow-api-server -c api-server -- bash -c '
    read -r pw || true
    airflow keycloak-auth-manager create-all --username "$0" --password "$pw" --user-realm master' "$kc_user" 2>&1 |
  grep -iE "success|error|already" || true

kubectl -n platform exec deploy/keycloak -- sh -c '
K=/opt/keycloak/bin/kcadm.sh
$K config credentials --server http://localhost:8080 --realm master --user "$KC_BOOTSTRAP_ADMIN_USERNAME" --password "$KC_BOOTSTRAP_ADMIN_PASSWORD" >/dev/null 2>&1 || { echo "keycloak login failed"; exit 1; }
# A new resource server decides UNANIMOUS: every permission on a resource would have to agree, so Admin would be refused on a Dag by the
# permission of the role User. Each permission grants to its own roles, so one of them saying yes must be enough. A user with no
# Airflow role matches no permission and stays refused.
id="$($K get clients -r aml -q clientId=airflow --fields id --format csv --noquotes)"
$K update "clients/$id/authz/resource-server" -r aml -s decisionStrategy=AFFIRMATIVE || { echo "failed: decision strategy"; exit 1; }
for pair in grp_admin:Admin grp_analyst:Viewer grp_auditor:Viewer; do
  group="${pair%:*}"; role="${pair#*:}"
  # the roles that the permissions use are roles of the client `airflow`, not the realm roles `admin`, `analyst`, ...
  $K add-roles -r aml --gname "$group" --cclientid airflow --rolename "$role" || { echo "failed: $group -> $role"; exit 1; }
  echo "$group -> airflow client role $role"
done'

kubectl -n aml exec deploy/airflow-api-server -c api-server -- airflow pools set spark 1 "One Spark job at a time (doc 08 s3.2)" 2>&1 | tail -1
