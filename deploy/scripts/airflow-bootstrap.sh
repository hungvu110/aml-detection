#!/usr/bin/env bash
# What Airflow needs once, after its first sync, and cannot declare itself. Idempotent.
#   1. Keycloak: the scopes, resources, permissions and roles of the auth manager (the provider's own command), then which group of
#      the realm aml gets which Airflow role: admin -> Admin; analyst and auditor -> Viewer; the other groups get nothing.
#   2. Airflow: the pool `spark` with one slot (doc 08 s3.2).
#   3. Keycloak: the client airflow-disk-guard of the disk guard (deploy/k8s/monitoring/disk-guard.yaml). Its service account gets one Airflow role,
#      DiskGuard, whose only permission is Pool with the scopes GET, LIST and PUT: it can read the pools and set their slots, nothing else. Its token
#      carries the audience `airflow`, and Airflow accepts it by the jwt-bearer grant (keycloak_auth_manager.jwt_federated_client_ids). The secret
#      comes from the Secret keycloak-clients (key CLIENT_AIRFLOW_DISK_GUARD, made by deploy/helm/platform-secrets) and is passed on stdin.
#      Undo: delete the client airflow-disk-guard, the permission "Pool for DiskGuard", the policy DiskGuard and the client role DiskGuard of the client airflow.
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

# ---- 3. the disk guard: its client, its audience, and the one Airflow permission it holds
kubectl -n platform get secret keycloak-clients -o jsonpath='{.data.CLIENT_AIRFLOW_DISK_GUARD}' | base64 -d |
  kubectl -n platform exec -i deploy/keycloak -- sh -c '
read -r secret || true
[ -n "$secret" ] || { echo "no CLIENT_AIRFLOW_DISK_GUARD in keycloak-clients: sync the platform-secrets Application first"; exit 1; }
K=/opt/keycloak/bin/kcadm.sh
$K config credentials --server http://localhost:8080 --realm master --user "$KC_BOOTSTRAP_ADMIN_USERNAME" --password "$KC_BOOTSTRAP_ADMIN_PASSWORD" >/dev/null 2>&1 || { echo "keycloak login failed"; exit 1; }
one() { "$@" --format csv --noquotes | head -1; }
gid="$(one $K get clients -r aml -q clientId=airflow-disk-guard --fields id)"
if [ -z "$gid" ]; then
  $K create clients -r aml -s clientId=airflow-disk-guard -s "description=Disk guard: sets the Airflow pool spark to 0 when a disk is nearly full" \
    -s publicClient=false -s serviceAccountsEnabled=true -s standardFlowEnabled=false -s directAccessGrantsEnabled=false -s implicitFlowEnabled=false >/dev/null
  gid="$(one $K get clients -r aml -q clientId=airflow-disk-guard --fields id)"
fi
$K update "clients/$gid" -r aml -s "secret=$secret" || { echo "failed: secret"; exit 1; }
$K get "clients/$gid/protocol-mappers/models" -r aml --fields name --format csv --noquotes | grep -qx "audience airflow" ||
  $K create "clients/$gid/protocol-mappers/models" -r aml -s "name=audience airflow" -s protocol=openid-connect -s protocolMapper=oidc-audience-mapper \
    -s "config.\"included.client.audience\"=airflow" -s "config.\"access.token.claim\"=true" -s "config.\"id.token.claim\"=false" >/dev/null
aid="$(one $K get clients -r aml -q clientId=airflow --fields id)"
$K get "clients/$aid/roles/DiskGuard" -r aml >/dev/null 2>&1 ||
  $K create "clients/$aid/roles" -r aml -s name=DiskGuard -s "description=Read the pools and set their slots (the disk guard)" >/dev/null
rid="$(one $K get "clients/$aid/roles/DiskGuard" -r aml --fields id)"
RS="clients/$aid/authz/resource-server"
pid="$($K get "$RS/policy" -r aml -q name=DiskGuard --fields id,name --format csv --noquotes | grep ",DiskGuard$" | cut -d, -f1)"
if [ -z "$pid" ]; then
  echo "{\"name\":\"DiskGuard\",\"logic\":\"POSITIVE\",\"roles\":[{\"id\":\"$rid\",\"required\":true}]}" | $K create "$RS/policy/role" -r aml -f - >/dev/null
  pid="$($K get "$RS/policy" -r aml -q name=DiskGuard --fields id,name --format csv --noquotes | grep ",DiskGuard$" | cut -d, -f1)"
fi
# the permission has its own name: Keycloak keeps policies and permissions in one name space
if ! $K get "$RS/permission" -r aml -q "name=Pool for DiskGuard" --fields name --format csv --noquotes | grep -qx "Pool for DiskGuard"; then
  pool="$(one $K get "$RS/resource" -r aml -q name=Pool --fields _id)"
  scopes=""   # the image of Keycloak has no awk: look each scope up by its name
  for name in GET LIST PUT; do
    sid="$($K get "$RS/scope" -r aml -q "name=$name" --fields id,name --format csv --noquotes | grep ",$name\$" | cut -d, -f1)"
    [ -n "$sid" ] && scopes="$scopes${scopes:+,}\"$sid\""
  done
  [ -n "$pool" ] && [ -n "$scopes" ] || { echo "failed: resource Pool or its scopes not found (run step 1 first)"; exit 1; }
  echo "{\"name\":\"Pool for DiskGuard\",\"type\":\"scope\",\"resources\":[\"$pool\"],\"scopes\":[$scopes],\"policies\":[\"$pid\"],\"decisionStrategy\":\"AFFIRMATIVE\"}" |
    $K create "$RS/permission/scope" -r aml -f - >/dev/null || { echo "failed: permission"; exit 1; }
fi
$K add-roles -r aml --uusername service-account-airflow-disk-guard --cclientid airflow --rolename DiskGuard || { echo "failed: role of the service account"; exit 1; }
echo "disk guard: client airflow-disk-guard -> airflow role DiskGuard (Pool: GET, LIST, PUT)"'
