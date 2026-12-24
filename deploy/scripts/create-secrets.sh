#!/usr/bin/env bash
# Creates the namespaces and every Secret the charts read, in the namespace of the pod that reads it (a pod can only use
# Secrets of its own namespace):
#   aml       MinIO (root login, one key per machine identity), the cookie key and the client secret of the Spark History login,
#             the database password, OAuth client and token-signing key of Unity Catalog
#   platform  PostgreSQL passwords, Keycloak admin, the passwords of the realm users, the secrets of the realm clients
#   argocd    the client secret that Argo CD uses to sign in through Keycloak
#   monitoring the admin login of Grafana, the password of the Postgres role `monitoring` (the role itself is made by create-monitoring-role.sh);
#             the Telegram token of Alertmanager is made by hand: docs/eng/13, step 5
# A client secret is made once, in `platform` (Keycloak imports it into the realm), and copied to the namespace of the application.
# Idempotent: an existing key is never rotated, only missing keys are added. Nothing is printed.
set -euo pipefail
AML="${AML_NS:-aml}"; PLATFORM="${PLATFORM_NS:-platform}"; ARGOCD="${ARGOCD_NS:-argocd}"; MONITORING="${MONITORING_NS:-monitoring}"

pw() { openssl rand -base64 48 | tr -dc 'A-Za-z0-9' | head -c 32; }

# ensure_keys <namespace> <secret> <key>...   create the Secret if it is missing, then add every missing key with a random value
ensure_keys() {
  local ns="$1" name="$2"; shift 2
  if ! kubectl -n "$ns" get secret "$name" >/dev/null 2>&1; then
    local args=() k
    for k in "$@"; do args+=(--from-literal="$k=$(pw)"); done
    kubectl -n "$ns" create secret generic "$name" "${args[@]}" >/dev/null
  else
    local k have
    for k in "$@"; do
      have="$(kubectl -n "$ns" get secret "$name" -o "jsonpath={.data['$k']}")"
      [ -n "$have" ] || kubectl -n "$ns" patch secret "$name" -p "{\"stringData\":{\"$k\":\"$(pw)\"}}" >/dev/null
    done
  fi
}

# ensure_fixed_user <namespace> <secret> <user>   a Secret with a fixed `username` and a random `password`
ensure_fixed_user() {
  kubectl -n "$1" get secret "$2" >/dev/null 2>&1 ||
    kubectl -n "$1" create secret generic "$2" --from-literal=username="$3" --from-literal=password="$(pw)" >/dev/null
}

# copy_key <src-ns> <src-secret> <src-key> <dst-ns> <dst-secret> <dst-key>   copy one value, creating the target Secret if needed
copy_key() {
  local val
  val="$(kubectl -n "$1" get secret "$2" -o "jsonpath={.data['$3']}")"
  [ -n "$val" ] || { echo "missing key $3 in secret $1/$2" >&2; exit 1; }
  kubectl -n "$4" get secret "$5" >/dev/null 2>&1 || kubectl -n "$4" create secret generic "$5" >/dev/null
  kubectl -n "$4" patch secret "$5" -p "{\"data\":{\"$6\":\"$val\"}}" >/dev/null
}

for ns in "$AML" "$PLATFORM" "$ARGOCD" "$MONITORING"; do kubectl get ns "$ns" >/dev/null 2>&1 || kubectl create ns "$ns"; done

# ---- monitoring: the admin login of Grafana (the keys are the names the chart reads). The Telegram token is NOT made here: it comes
# from BotFather and is created by hand (doc 13 step 5, Secret alertmanager-telegram with the keys bot_token and chat_id).
kubectl -n "$MONITORING" get secret grafana-admin >/dev/null 2>&1 ||
  kubectl -n "$MONITORING" create secret generic grafana-admin --from-literal=admin-user=admin --from-literal=admin-password="$(pw)" >/dev/null
# The login of the exporters of Postgres and of the pipeline (read-only role `monitoring`; deploy/scripts/create-monitoring-role.sh makes it from this Secret).
kubectl -n "$MONITORING" get secret postgres-monitoring >/dev/null 2>&1 ||
  kubectl -n "$MONITORING" create secret generic postgres-monitoring --from-literal=username=monitoring --from-literal=password="$(pw)" >/dev/null

# ---- aml: MinIO (doc 06 s2.2: one key per machine identity; the access key is the user name)
kubectl -n "$AML" get secret minio-root >/dev/null 2>&1 ||
  kubectl -n "$AML" create secret generic minio-root --from-literal=rootUser=minio-admin --from-literal=rootPassword="$(pw)" >/dev/null
ensure_keys "$AML" minio-users svc-pipeline svc-detect svc-screen svc-case svc-eval svc-mlops svc-metadata svc-history mlflow-server validator-app access-sync svc-uc svc-schema
ensure_keys "$AML" oauth2-proxy-cookie spark-history          # key that signs the session cookie of the Spark History login

# ---- platform: PostgreSQL (one password per database; the key is the database name)
ensure_keys "$PLATFORM" postgres-admin password
ensure_keys "$PLATFORM" postgres-users keycloak unitycatalog airflow aml_access

# ---- platform: Keycloak admin, then the values that fill the ${...} placeholders of the realm files
ensure_fixed_user "$PLATFORM" keycloak-admin admin
ensure_keys "$PLATFORM" keycloak-users \
  PW_INVESTIGATOR1 PW_INVESTIGATOR2 PW_ANALYST1 PW_ANALYST2 PW_ADMIN1 PW_ADMIN2 PW_MLRO1 PW_AUDITOR1 PW_VALIDATOR1 \
  PW_PLATFORMADMIN1 PW_PLATFORMVIEWER1
ensure_keys "$PLATFORM" keycloak-clients \
  CLIENT_SPARK_HISTORY CLIENT_SVC_PIPELINE CLIENT_SVC_DETECT CLIENT_SVC_SCREEN CLIENT_SVC_CASE CLIENT_SVC_EVAL CLIENT_SVC_MLOPS \
  CLIENT_SVC_METADATA CLIENT_SVC_HISTORY CLIENT_ARGOCD CLIENT_UNITY_CATALOG CLIENT_AIRFLOW CLIENT_SVC_SCHEMA CLIENT_AIRFLOW_DISK_GUARD

# ---- the applications that sign in through Keycloak get their client secret in their own namespace
copy_key "$PLATFORM" keycloak-clients CLIENT_SPARK_HISTORY "$AML" spark-history-oidc client-secret
copy_key "$PLATFORM" keycloak-clients CLIENT_ARGOCD "$ARGOCD" argocd-keycloak-oidc clientSecret
# ---- Unity Catalog (namespace aml): the password of its database (made above, in platform), the OAuth client, and the key that signs its tokens
copy_key "$PLATFORM" postgres-users unitycatalog "$AML" unity-catalog-db password
copy_key "$PLATFORM" keycloak-clients CLIENT_UNITY_CATALOG "$AML" unity-catalog-oauth clientSecret
kubectl -n "$AML" patch secret unity-catalog-oauth -p '{"stringData":{"clientId":"unity-catalog"}}' >/dev/null
# key that encrypts the storage credentials kept in the database of Unity Catalog; changing it makes them unreadable
kubectl -n "$AML" get secret unity-catalog-encryption-key >/dev/null 2>&1 ||
  openssl rand -base64 32 | tr -d '\n' | kubectl -n "$AML" create secret generic unity-catalog-encryption-key --from-file=encryptionKey=/dev/stdin >/dev/null
kubectl -n "$AML" get secret unity-catalog-jwt-key >/dev/null 2>&1 ||
  openssl genrsa 2048 2>/dev/null | kubectl -n "$AML" create secret generic unity-catalog-jwt-key --from-file=private_key.pem=/dev/stdin >/dev/null
# ---- Airflow (namespace aml): the address of its metadata database, its three keys and the secret of its Keycloak client
kubectl -n "$AML" get secret airflow-metadata >/dev/null 2>&1 || {
  db="$(kubectl -n "$PLATFORM" get secret postgres-users -o "jsonpath={.data['airflow']}" | base64 -d)"
  printf 'postgresql://airflow:%s@postgres.platform.svc.cluster.local:5432/airflow' "$db" |
    kubectl -n "$AML" create secret generic airflow-metadata --from-file=connection=/dev/stdin >/dev/null
}
kubectl -n "$AML" get secret airflow-fernet-key >/dev/null 2>&1 ||                # encrypts connections and variables in the database
  openssl rand -base64 32 | tr '+/' '-_' | tr -d '\n' | kubectl -n "$AML" create secret generic airflow-fernet-key --from-file=fernet-key=/dev/stdin >/dev/null
ensure_keys "$AML" airflow-api-secret-key api-secret-key
ensure_keys "$AML" airflow-jwt jwt-secret                                          # signs the tokens of the task pods
copy_key "$PLATFORM" keycloak-clients CLIENT_AIRFLOW "$AML" airflow-keycloak clientSecret
# the disk guard (deploy/k8s/monitoring/disk-guard.yaml) signs in as its own client; airflow-bootstrap.sh creates that client in Keycloak
copy_key "$PLATFORM" keycloak-clients CLIENT_AIRFLOW_DISK_GUARD "$MONITORING" airflow-disk-guard clientSecret
# ---- the Spark jobs that use Unity Catalog by name sign in as their identity: the client secret of each, one key per identity.
# The admission policy lets a pod read only the key of its own ServiceAccount.
for id in svc-pipeline svc-detect svc-screen svc-case svc-eval svc-mlops svc-schema; do
  copy_key "$PLATFORM" keycloak-clients "CLIENT_$(echo "$id" | tr 'a-z-' 'A-Z_')" "$AML" uc-clients "$id"
done
# ---- AML Access Console (namespace aml, doc 14): the password of its database aml_access (made above, in platform), the key that
# signs the bundles of OPA, its public half in a Secret of its own (the only one that OPA mounts), and the token that OPA sends
copy_key "$PLATFORM" postgres-users aml_access "$AML" access-console-db password
kubectl -n "$AML" get secret access-console-signing-key >/dev/null 2>&1 ||
  openssl genrsa 2048 2>/dev/null | kubectl -n "$AML" create secret generic access-console-signing-key --from-file=private_key.pem=/dev/stdin >/dev/null
kubectl -n "$AML" get secret opa-bundle-key >/dev/null 2>&1 ||
  kubectl -n "$AML" get secret access-console-signing-key -o 'jsonpath={.data.private_key\.pem}' | base64 -d | openssl rsa -pubout 2>/dev/null |
    kubectl -n "$AML" create secret generic opa-bundle-key --from-file=public_key.pem=/dev/stdin >/dev/null
ensure_keys "$AML" access-console-opa-token token
# Argo CD only reads a Secret that carries this label, when `oidc.config` refers to it as $argocd-keycloak-oidc:clientSecret
kubectl -n "$ARGOCD" label secret argocd-keycloak-oidc app.kubernetes.io/part-of=argocd --overwrite >/dev/null

echo "secrets ready: $AML (minio-root, minio-users, oauth2-proxy-cookie, spark-history-oidc, unity-catalog-*, access-console-*, opa-bundle-key), $PLATFORM (postgres-*, keycloak-*), $ARGOCD (argocd-keycloak-oidc), $MONITORING (grafana-admin, postgres-monitoring, airflow-disk-guard)"
