"""Fill the console's Secrets inside the cluster (doc 14 s12): the Argo CD hook Job of deploy/helm/access-console runs this.

The chart creates the Secrets empty; this fills the keys that are missing and never replaces one that exists, so a key
is made once, in the cluster, and never passes through Git or a laptop. Nothing is printed but the names of what changed.

  signing key   private_key.pem   RSA 2048, signs the bundles (only the console mounts it)
  public key    public_key.pem    derived from the private key, kept in step with it (the only key OPA mounts)
  OPA token     token             the bearer token OPA sends for the bundle
  database      password          the password of the role aml_access; the Postgres provisioner Job reads it
  Keycloak      client-secret     the secret of the client access-console; the Keycloak provisioner Job reads it
  session       session-key       signs the session cookie of the pages

The Job's ServiceAccount may only get and patch these Secrets (no create, no list).
"""

from __future__ import annotations

import json
import os
import secrets
import ssl
import string
import urllib.request
from base64 import b64decode
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Protocol

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

SA_DIR = Path("/var/run/secrets/kubernetes.io/serviceaccount")
_ALNUM = string.ascii_letters + string.digits


class SecretApi(Protocol):
    def get(self, namespace: str, name: str) -> dict[str, str]: ...

    def patch(self, namespace: str, name: str, values: dict[str, str]) -> None: ...


class InClusterApi:
    """The Kubernetes API from inside a pod: the ServiceAccount token and CA, the standard library only."""

    def __init__(self) -> None:
        host, port = os.environ["KUBERNETES_SERVICE_HOST"], os.environ["KUBERNETES_SERVICE_PORT"]
        self._base = f"https://{host}:{port}"
        self._token = (SA_DIR / "token").read_text().strip()
        self._tls = ssl.create_default_context(cafile=str(SA_DIR / "ca.crt"))

    def _call(self, method: str, path: str, body: dict | None = None) -> dict:
        request = urllib.request.Request(
            self._base + path, method=method, data=json.dumps(body).encode() if body is not None else None,
            headers={"Authorization": f"Bearer {self._token}", "Content-Type": "application/merge-patch+json"},
        )
        with urllib.request.urlopen(request, context=self._tls, timeout=10) as response:
            return json.loads(response.read())

    def get(self, namespace: str, name: str) -> dict[str, str]:
        data = self._call("GET", f"/api/v1/namespaces/{namespace}/secrets/{name}").get("data") or {}
        return {key: b64decode(value).decode() for key, value in data.items()}

    def patch(self, namespace: str, name: str, values: dict[str, str]) -> None:
        self._call("PATCH", f"/api/v1/namespaces/{namespace}/secrets/{name}", {"stringData": values})


def new_private_key() -> str:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                             serialization.NoEncryption()).decode()


def public_of(private_pem: str) -> str:
    key = serialization.load_pem_private_key(private_pem.encode(), password=None)
    return key.public_key().public_bytes(serialization.Encoding.PEM,
                                         serialization.PublicFormat.SubjectPublicKeyInfo).decode()


def new_password() -> str:
    """Letters and digits only: the provisioner passes it to SQL through a psql variable, and libpq needs no escaping."""
    return "".join(secrets.choice(_ALNUM) for _ in range(32))


def new_token() -> str:
    return secrets.token_hex(32)


@dataclass(frozen=True)
class Names:
    signing_key: str = "access-console-signing-key"
    public_key: str = "opa-bundle-key"
    opa_token: str = "access-console-opa-token"
    db_password: str = "access-console-db"
    keycloak_client: str = "access-console-keycloak"
    session_key: str = "access-console-session"


def ensure(api: SecretApi, namespace: str, names: Names = Names()) -> list[str]:
    """Fill what is missing; return what changed, as `secret/key` (never a value)."""
    changed: list[str] = []
    generated: list[tuple[str, str, Callable[[], str]]] = [
        (names.signing_key, "private_key.pem", new_private_key),
        (names.opa_token, "token", new_token),
        (names.db_password, "password", new_password),
        (names.keycloak_client, "client-secret", new_password),
        (names.session_key, "session-key", new_token),
    ]
    for secret, key, make in generated:
        if not api.get(namespace, secret).get(key):
            api.patch(namespace, secret, {key: make()})
            changed.append(f"{secret}/{key}")
    public = public_of(api.get(namespace, names.signing_key)["private_key.pem"])
    if api.get(namespace, names.public_key).get("public_key.pem") != public:
        api.patch(namespace, names.public_key, {"public_key.pem": public})
        changed.append(f"{names.public_key}/public_key.pem")
    return changed
