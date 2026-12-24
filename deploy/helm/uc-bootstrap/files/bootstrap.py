"""The PostSync Job of deploy/helm/uc-bootstrap: create what catalog.json lists in Unity Catalog (it replaces
deploy/scripts/uc-bootstrap.py): the MinIO storage credential, the external locations, the catalogs and their schemas.
Idempotent: what exists is left as it is; nothing is deleted or changed.

It signs in as the bootstrap admin of Unity Catalog with a token it signs itself, with the server's own key (the Secret
unity-catalog-jwt-key, mounted in the environment) and the claims of bin/uc-admin-token: sub admin, iss internal, type SERVICE.
The secret key of the MinIO user svc-uc comes from minio-users, the one key that the admission policy lets the ServiceAccount
svc-uc read. Neither is printed.

  UC_URL              http://unitycatalog-server.aml.svc.cluster.local:8080
  UC_SIGNING_KEY      the PEM private key (RS512)
  UC_STORAGE_SECRET   the secret key of the credential's MinIO user
  CATALOG             the path of catalog.json
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path


class UcError(Exception):
    """A call failed; the message says which object (never a key)."""


def admin_token(private_key_pem: str, now: float | None = None) -> str:
    import jwt  # the image aml-platform-tools (pyjwt, cryptography)

    claims = {"sub": "admin", "iss": "internal", "iat": int(now or time.time()), "jti": str(uuid.uuid4()), "type": "SERVICE"}
    return jwt.encode(claims, private_key_pem, algorithm="RS512", headers={"typ": "JWT"})


class Catalog:
    def __init__(self, base: str, token: str, call=None) -> None:
        self.base, self.token = base.rstrip("/") + "/api/2.1/unity-catalog", token
        self.call_raw = call or self._http

    def _http(self, method: str, url: str, body: dict | None) -> tuple[int, str]:
        request = urllib.request.Request(url, method=method, data=json.dumps(body).encode() if body else None,
                                         headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.status, response.read().decode()
        except urllib.error.HTTPError as error:
            return error.code, error.read().decode(errors="replace")

    def ensure(self, label: str, get_path: str, post_path: str, body: dict) -> str:
        status, text = self.call_raw("GET", self.base + get_path, None)
        if status == 200:
            return f"exists   {label}"
        if status != 404:
            raise UcError(f"cannot read {label}: {status} {text[:300]}")
        status, text = self.call_raw("POST", self.base + post_path, body)
        if status != 200:
            raise UcError(f"cannot create {label}: {status} {text[:300]}")
        return f"created  {label}"


def bootstrap(catalog: Catalog, spec: dict, storage_secret: str) -> list[str]:
    done = []
    storage = spec["storage"]
    credential = storage["credential"]
    done.append(catalog.ensure(f"credential {credential['name']}", f"/credentials/{credential['name']}", "/credentials", {
        "name": credential["name"], "purpose": "STORAGE", "comment": "MinIO, identity svc-uc (reads no object)",
        "s3_compatible_access_key": {"access_key_id": credential["access_key_id"], "secret_access_key": storage_secret}}))
    for location in storage["locations"]:
        done.append(catalog.ensure(f"location {location['name']}", f"/external-locations/{location['name']}",
                                   "/external-locations", {**location, "credential_name": credential["name"],
                                                           "endpoint": storage["endpoint"], "path_style_access": True}))
    for entry in spec["catalogs"]:
        name = entry["name"]
        done.append(catalog.ensure(f"catalog {name}", f"/catalogs/{name}", "/catalogs",
                                   {"name": name, "comment": entry["comment"]}))
        for schema in entry["schemas"]:
            done.append(catalog.ensure(f"schema {name}.{schema}", f"/schemas/{name}.{schema}", "/schemas",
                                       {"name": schema, "catalog_name": name}))
    return done


def main() -> int:
    spec = json.loads(Path(os.environ.get("CATALOG", "/bootstrap/catalog.json")).read_text())
    key, secret = os.environ.get("UC_SIGNING_KEY", ""), os.environ.get("UC_STORAGE_SECRET", "")
    if not key or not secret:
        print("uc bootstrap: the signing key or the storage secret is empty", file=sys.stderr)
        return 1
    try:
        print("\n".join(bootstrap(Catalog(os.environ["UC_URL"], admin_token(key)), spec, secret)))
    except UcError as error:
        print(f"uc bootstrap: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
