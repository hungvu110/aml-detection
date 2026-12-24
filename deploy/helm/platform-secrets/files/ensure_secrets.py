"""The Sync hook Job of deploy/helm/platform-secrets: fill the platform's Secrets inside the cluster, idempotently.

The chart makes every Secret empty (Argo CD owns the object, never its data); this adds each key that is missing and never
replaces one that exists, so a key is made once, in the cluster, and never passes through Git or a laptop. Then it copies the
client secrets from platform/keycloak-clients into the namespace of each application, as create-secrets.sh did (the source
wins: a copy that differs is set again). Nothing is printed but the names of what changed.

SPEC (JSON, from values):
  {"secrets": [{"namespace": "platform", "name": "postgres-users", "keys": {"airflow": "random", ...}}, ...],
   "copies":  [{"from": {"namespace", "secret", "key"}, "to": {"namespace", "secret", "key"}}, ...]}
A key's generator is one of
  random            32 letters and digits
  fixed:<value>     that value (a user name, a client id)
  base64-32         32 random bytes, base64 (the encryption key of Unity Catalog)
  fernet            32 random bytes, url-safe base64 (the Fernet key of Airflow)
  rsa-2048          an RSA private key, PKCS#8 PEM (the token key of Unity Catalog)
  {"template": "...{0}...", "refs": [{"namespace", "secret", "key"}]}   text built from keys made before (the Airflow URL)
The secrets are handled in their order, so a template comes after what it reads.

Last, a Secret once written with `kubectl apply` keeps all its values in the annotation kubectl.kubernetes.io/last-applied-configuration;
a later client-side apply of the chart's empty Secret would then delete every key (three-way merge). The annotation is removed
when it holds data or stringData (the values stay; the Application also syncs with server-side apply, which never reads it).

The Job's ServiceAccount may only get and patch the Secrets named in SPEC (Roles of templates/rbac.yaml): no create, no list.
"""

from __future__ import annotations

import base64
import json
import os
import secrets
import ssl
import string
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Protocol

SA_DIR = Path("/var/run/secrets/kubernetes.io/serviceaccount")
_ALNUM = string.ascii_letters + string.digits


class SpecError(Exception):
    """SPEC or the cluster is not as the chart expects; the message says what (never a value)."""


LAST_APPLIED = "kubectl.kubernetes.io/last-applied-configuration"


class SecretApi(Protocol):
    def get(self, namespace: str, name: str) -> dict[str, str]: ...

    def patch(self, namespace: str, name: str, values: dict[str, str]) -> None: ...

    def drop_last_applied_values(self, namespace: str, name: str) -> bool: ...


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
            headers={"Authorization": f"Bearer {self._token}", "Content-Type": "application/merge-patch+json"})
        try:
            with urllib.request.urlopen(request, context=self._tls, timeout=10) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as error:
            raise SpecError(f"{method} {path.split('/namespaces/')[-1]}: HTTP {error.code}") from error

    def get(self, namespace: str, name: str) -> dict[str, str]:
        data = self._call("GET", f"/api/v1/namespaces/{namespace}/secrets/{name}").get("data") or {}
        return {key: base64.b64decode(value).decode() for key, value in data.items()}

    def patch(self, namespace: str, name: str, values: dict[str, str]) -> None:
        encoded = {key: base64.b64encode(value.encode()).decode() for key, value in values.items()}
        self._call("PATCH", f"/api/v1/namespaces/{namespace}/secrets/{name}", {"data": encoded})

    def drop_last_applied_values(self, namespace: str, name: str) -> bool:
        path = f"/api/v1/namespaces/{namespace}/secrets/{name}"
        last = (self._call("GET", path)["metadata"].get("annotations") or {}).get(LAST_APPLIED)
        if not last or not holds_values(last):
            return False
        self._call("PATCH", path, {"metadata": {"annotations": {LAST_APPLIED: None}}})
        return True


def holds_values(last_applied: str) -> bool:
    try:
        config = json.loads(last_applied)
    except ValueError:
        return False
    return bool(config.get("data") or config.get("stringData"))


def _rsa_pem() -> str:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                             serialization.NoEncryption()).decode()


def generate(generator, read) -> str:
    """A new value for one key. `read(ref)` gives a key made before (for a template)."""
    if isinstance(generator, dict):
        if "template" not in generator:
            raise SpecError(f"unknown generator {sorted(generator)}")
        return generator["template"].format(*(read(ref) for ref in generator.get("refs", [])))
    if generator == "random":
        return "".join(secrets.choice(_ALNUM) for _ in range(32))
    if generator.startswith("fixed:"):
        return generator.removeprefix("fixed:")
    if generator == "base64-32":
        return base64.b64encode(secrets.token_bytes(32)).decode()
    if generator == "fernet":
        return base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
    if generator == "rsa-2048":
        return _rsa_pem()
    raise SpecError(f"unknown generator {generator!r}")


def ensure(api: SecretApi, spec: dict) -> list[str]:
    """Fill what is missing; returns what changed, as `namespace/secret: key` (no value)."""
    changed: list[str] = []
    cache: dict[tuple[str, str], dict[str, str]] = {}

    def current(namespace: str, name: str) -> dict[str, str]:
        if (namespace, name) not in cache:
            cache[(namespace, name)] = api.get(namespace, name)
        return cache[(namespace, name)]

    def read(ref: dict) -> str:
        value = current(ref["namespace"], ref["secret"]).get(ref["key"])
        if not value:
            raise SpecError(f"{ref['namespace']}/{ref['secret']} has no key {ref['key']}")
        return value

    for entry in spec.get("secrets", []):
        namespace, name = entry["namespace"], entry["name"]
        have = current(namespace, name)
        missing = {key: generate(generator, read) for key, generator in entry["keys"].items() if not have.get(key)}
        if missing:
            api.patch(namespace, name, missing)
            have.update(missing)
            changed += [f"{namespace}/{name}: {key} (made)" for key in missing]
    for copy in spec.get("copies", []):
        value, target = read(copy["from"]), copy["to"]
        if current(target["namespace"], target["secret"]).get(target["key"]) != value:
            api.patch(target["namespace"], target["secret"], {target["key"]: value})
            cache[(target["namespace"], target["secret"])][target["key"]] = value
            changed.append(f"{target['namespace']}/{target['secret']}: {target['key']} (copied from "
                           f"{copy['from']['namespace']}/{copy['from']['secret']})")
    for namespace, name in sorted(cache):
        if api.drop_last_applied_values(namespace, name):
            changed.append(f"{namespace}/{name}: removed the copy of its values kept in {LAST_APPLIED}")
    return changed


def main(api: SecretApi | None = None) -> int:
    spec = json.loads(os.environ["SPEC"])
    try:
        changed = ensure(api or InClusterApi(), spec)
    except SpecError as error:
        print(f"platform secrets: {error}", file=sys.stderr)
        return 1
    print("\n".join(changed) if changed else "platform secrets: every key is there, nothing changed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
