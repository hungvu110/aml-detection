#!/usr/bin/env bash
# Local CA plus a wildcard certificate for *.aml.localhost and *.platform.localhost (project hosts and shared platform hosts),
# stored as the TLS Secret `aml-local-tls` in every namespace that has an Ingress.
# Keys stay outside the repo (default ~/.config/aml/tls, mode 700). Idempotent: the CA is created once, the leaf
# certificate is re-issued only when missing or within 30 days of expiry. Nothing secret is printed.
set -euo pipefail
NAMESPACES="${NAMESPACES:-aml argocd platform monitoring}"   # namespaces whose Ingress use the wildcard certificate
DIR="${TLS_DIR:-$HOME/.config/aml/tls}"
DAYS_CA=3650
DAYS_LEAF=365
mkdir -p "$DIR"; chmod 700 "$DIR"; cd "$DIR"

if [ ! -f ca.key ] || [ ! -f ca.crt ]; then
  openssl ecparam -name prime256v1 -genkey -noout -out ca.key
  openssl req -x509 -new -key ca.key -sha256 -days "$DAYS_CA" -subj "/CN=AML local CA" \
    -addext "basicConstraints=critical,CA:TRUE,pathlen:0" -addext "keyUsage=critical,keyCertSign,cRLSign" -out ca.crt
  chmod 600 ca.key
  echo "created CA: $DIR/ca.crt"
fi

if [ ! -f tls.crt ] || ! openssl x509 -in tls.crt -noout -checkend $((30 * 86400)) >/dev/null 2>&1 \
   || ! openssl x509 -in tls.crt -noout -ext subjectAltName 2>/dev/null | grep -q 'platform.localhost'; then
  openssl ecparam -name prime256v1 -genkey -noout -out tls.key
  openssl req -new -key tls.key -subj "/CN=*.aml.localhost" -out tls.csr
  printf 'subjectAltName=DNS:*.aml.localhost,DNS:aml.localhost,DNS:*.platform.localhost,DNS:platform.localhost\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth\n' > leaf.ext
  openssl x509 -req -in tls.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days "$DAYS_LEAF" -sha256 -extfile leaf.ext -out tls.crt
  rm -f tls.csr leaf.ext; chmod 600 tls.key
  echo "issued certificate for *.aml.localhost and *.platform.localhost (valid $DAYS_LEAF days)"
fi

# An Ingress can only use a Secret of its own namespace, so the same certificate is applied to each of them.
for ns in $NAMESPACES; do
  kubectl get ns "$ns" >/dev/null 2>&1 || kubectl create ns "$ns"
  kubectl -n "$ns" create secret tls aml-local-tls --cert=tls.crt --key=tls.key --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  echo "secret aml-local-tls ready in namespace $ns"
done
echo "trust this CA in your browser and tools: $DIR/ca.crt"
