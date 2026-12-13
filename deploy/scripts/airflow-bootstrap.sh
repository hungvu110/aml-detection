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
for pair in grp_admin:Admin grp_analyst:Viewer grp_auditor:Viewer; do
  group="${pair%:*}"; role="${pair#*:}"
  id="$($K get clients -r aml -q clientId=airflow --fields id --format csv --noquotes)"
  if $K get-roles -r aml --cclientid airflow 2>/dev/null | grep -q "\"$role\""; then
    $K add-roles -r aml --gname "$group" --cclientid airflow --rolename "$role"
  else
    $K add-roles -r aml --gname "$group" --rolename "$role"
  fi && echo "$group -> $role"
done'

kubectl -n aml exec deploy/airflow-api-server -c api-server -- airflow pools set spark 1 "One Spark job at a time (doc 08 s3.2)" 2>&1 | tail -1
