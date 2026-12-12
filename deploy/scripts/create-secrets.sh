#!/usr/bin/env bash
# Creates the namespace and every Secret the charts read: the MinIO root login and the key of each machine identity, the
# PostgreSQL passwords, the Keycloak admin, the passwords of the 9 realm users, the secrets of the realm clients and the
# cookie secret of the login proxy.
# Idempotent: an existing Secret is never rotated, only missing keys are added. Nothing is printed.
set -euo pipefail
NS="${NS:-aml}"

pw() { openssl rand -base64 48 | tr -dc 'A-Za-z0-9' | head -c 32; }

# ensure_keys <secret> <key>...   create the Secret if it is missing, then add every missing key with a random value
ensure_keys() {
  local name="$1"; shift
  if ! kubectl -n "$NS" get secret "$name" >/dev/null 2>&1; then
    local args=() k
    for k in "$@"; do args+=(--from-literal="$k=$(pw)"); done
    kubectl -n "$NS" create secret generic "$name" "${args[@]}" >/dev/null
  else
    local k have
    for k in "$@"; do
      have="$(kubectl -n "$NS" get secret "$name" -o "jsonpath={.data['$k']}")"
      [ -n "$have" ] || kubectl -n "$NS" patch secret "$name" -p "{\"stringData\":{\"$k\":\"$(pw)\"}}" >/dev/null
    done
  fi
}

# ensure_fixed_user <secret> <user>   a Secret with a fixed `username` and a random `password`
ensure_fixed_user() {
  kubectl -n "$NS" get secret "$1" >/dev/null 2>&1 ||
    kubectl -n "$NS" create secret generic "$1" --from-literal=username="$2" --from-literal=password="$(pw)" >/dev/null
}

kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create ns "$NS"

# MinIO (doc 06 s2.2: one key per machine identity; the access key is the user name)
kubectl -n "$NS" get secret minio-root >/dev/null 2>&1 ||
  kubectl -n "$NS" create secret generic minio-root --from-literal=rootUser=minio-admin --from-literal=rootPassword="$(pw)" >/dev/null
ensure_keys minio-users svc-pipeline svc-detect svc-screen svc-case svc-eval svc-mlops svc-metadata svc-history mlflow-server validator-app access-sync

# PostgreSQL: the superuser, and one password per database (the key is the database name)
ensure_keys postgres-admin password
ensure_keys postgres-users keycloak

# Keycloak: the admin of the master realm, then the values that fill the ${...} placeholders of the realm file
ensure_fixed_user keycloak-admin admin
ensure_keys keycloak-users PW_INVESTIGATOR1 PW_INVESTIGATOR2 PW_ANALYST1 PW_ANALYST2 PW_ADMIN1 PW_ADMIN2 PW_MLRO1 PW_AUDITOR1 PW_VALIDATOR1
ensure_keys keycloak-clients CLIENT_SPARK_HISTORY CLIENT_SVC_PIPELINE CLIENT_SVC_DETECT CLIENT_SVC_SCREEN CLIENT_SVC_CASE CLIENT_SVC_EVAL CLIENT_SVC_MLOPS CLIENT_SVC_METADATA CLIENT_SVC_HISTORY

# Login proxy of the Spark History Server: the key that signs its session cookie
ensure_keys oauth2-proxy-cookie spark-history

echo "secrets ready in namespace $NS: minio-root, minio-users, postgres-admin, postgres-users, keycloak-admin, keycloak-users, keycloak-clients, oauth2-proxy-cookie"
