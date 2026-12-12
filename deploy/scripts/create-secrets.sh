#!/usr/bin/env bash
# Creates the namespace and the Secrets the chart reads (root login, one secret key per machine identity).
# Idempotent: existing secrets are never rotated, only missing keys are added. Nothing is printed.
set -euo pipefail
NS="${NS:-aml}"
USERS=(svc-pipeline svc-detect svc-screen svc-case svc-eval svc-mlops svc-metadata svc-history mlflow-server validator-app access-sync)

pw() { openssl rand -base64 48 | tr -dc 'A-Za-z0-9' | head -c 32; }

kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create ns "$NS"

if ! kubectl -n "$NS" get secret minio-root >/dev/null 2>&1; then
  kubectl -n "$NS" create secret generic minio-root \
    --from-literal=rootUser=minio-admin --from-literal=rootPassword="$(pw)"
fi

if ! kubectl -n "$NS" get secret minio-users >/dev/null 2>&1; then
  args=()
  for u in "${USERS[@]}"; do args+=(--from-literal="$u=$(pw)"); done
  kubectl -n "$NS" create secret generic minio-users "${args[@]}"
else
  for u in "${USERS[@]}"; do
    have="$(kubectl -n "$NS" get secret minio-users -o "jsonpath={.data['$u']}")"
    [ -n "$have" ] || kubectl -n "$NS" patch secret minio-users -p "{\"stringData\":{\"$u\":\"$(pw)\"}}" >/dev/null
  done
fi
echo "secrets ready in namespace $NS: minio-root, minio-users"
