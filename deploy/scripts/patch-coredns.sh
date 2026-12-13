#!/usr/bin/env bash
# Makes the public host names of the platform (*.aml.localhost, *.platform.localhost) resolve inside the cluster to Traefik.
#
# Why: upstream DNS answers 127.0.0.1 for every *.localhost, so inside a pod the name is the pod itself. A pod that must reach another
# application at its public address (the Unity Catalog server fetching the signing keys of Keycloak from the `iss` of a token; a Spark job
# asking Keycloak for a token) would fail. With this rule the same name works from the browser and from every pod, with the same TLS
# certificate (the pod must trust the local CA, deploy/scripts/create-tls.sh).
#
# Idempotent. Changes the ConfigMap coredns of kube-system (CoreDNS reloads it by itself, no restart). The previous Corefile is printed
# to ${COREDNS_BACKUP:-/dev/null}; to undo, remove the line that starts with `rewrite name regex` from the Corefile.
set -euo pipefail
TARGET="${TRAEFIK_SERVICE:-traefik.ingress.svc.cluster.local}"
# `answer auto` puts the asked name back in the answer. Do not use `answer name` with {1}/{2}: those groups must come from the answer's own
# pattern, CoreDNS rejects the whole Corefile, keeps the old one while it runs and then cannot START after the next reboot (no DNS at all).
RULE="    rewrite name regex (.*)\\.(aml|platform)\\.localhost ${TARGET} answer auto"
MARK='\.(aml|platform)\.localhost'

current="$(kubectl -n kube-system get configmap coredns -o jsonpath='{.data.Corefile}')"
printf '%s\n' "$current" > "${COREDNS_BACKUP:-/dev/null}"
if grep -qF "    ${RULE#    }" <<<"$current"; then
  echo "coredns: rule already present"
  exit 0
fi
# drop an earlier version of the rule, then add the current one right after the opening of the server block
updated="$(grep -vF "$MARK" <<<"$current" | RULE_LINE="$RULE" awk '{print} /^\.:53 \{/ {print ENVIRON["RULE_LINE"]}')"
# a Corefile that CoreDNS refuses only shows at its next start, so check that the running pods accept it before leaving
kubectl -n kube-system patch configmap coredns --type merge \
  -p "$(python3 -c 'import json,sys; print(json.dumps({"data": {"Corefile": sys.stdin.read()}}))' <<<"$updated")" >/dev/null
kubectl -n kube-system rollout restart deployment/coredns >/dev/null
if ! kubectl -n kube-system rollout status deployment/coredns --timeout=90s >/dev/null; then
  echo "coredns does not start with the new Corefile; restoring the previous one" >&2
  kubectl -n kube-system patch configmap coredns --type merge \
    -p "$(python3 -c 'import json,sys; print(json.dumps({"data": {"Corefile": sys.stdin.read()}}))' <<<"$current")" >/dev/null
  kubectl -n kube-system rollout restart deployment/coredns >/dev/null
  exit 1
fi
echo "coredns: rule set ($TARGET), CoreDNS restarted and ready"
