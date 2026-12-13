#!/usr/bin/env python3
"""Creates what deploy/values/unity-catalog/catalog.json lists in Unity Catalog: the MinIO storage credential, the external
locations, the catalogs and the schemas. Idempotent: what exists is left as it is, nothing is deleted or changed.

Run from a machine with kubectl access and the local CA: python3 deploy/scripts/uc-bootstrap.py
It signs in as the bootstrap admin of UC (token from the server pod) and reads the MinIO secret key from the cluster; neither is printed.
"""
import base64
import json
import os
import ssl
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPEC = ROOT / "deploy" / "values" / "unity-catalog" / "catalog.json"
BASE = os.environ.get("UC_URL", "https://unity-catalog.aml.localhost") + "/api/2.1/unity-catalog"
CA = os.environ.get("AML_CA", str(Path.home() / ".config" / "aml" / "tls" / "ca.crt"))


def kubectl(*args: str) -> str:
    return subprocess.run(["kubectl", *args], capture_output=True, text=True, check=True).stdout


class Catalog:
    def __init__(self, token: str) -> None:
        self.token = token
        self.context = ssl.create_default_context(cafile=CA)

    def call(self, method: str, path: str, body: dict | None = None) -> tuple[int, str]:
        request = urllib.request.Request(BASE + path, method=method, data=json.dumps(body).encode() if body else None,
                                         headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, context=self.context, timeout=60) as response:
                return response.status, response.read().decode()
        except urllib.error.HTTPError as error:
            return error.code, error.read().decode()

    def ensure(self, label: str, get_path: str, post_path: str, body: dict) -> None:
        status, text = self.call("GET", get_path)
        if status == 200:
            print(f"exists   {label}")
            return
        if status != 404:
            raise SystemExit(f"cannot read {label}: {status} {text[:300]}")
        status, text = self.call("POST", post_path, body)
        if status != 200:
            raise SystemExit(f"cannot create {label}: {status} {text[:300]}")
        print(f"created  {label}")


def main() -> int:
    spec = json.loads(SPEC.read_text())
    token = kubectl("-n", "aml", "exec", "deploy/unitycatalog-server", "--", "./bin/uc-admin-token").strip().splitlines()[-1]
    catalog = Catalog(token)

    storage = spec["storage"]
    credential = storage["credential"]
    source = credential["secret"]
    encoded = kubectl("-n", source["namespace"], "get", "secret", source["name"], "-o", f"jsonpath={{.data['{source['key']}']}}")
    catalog.ensure(f"credential {credential['name']}", f"/credentials/{credential['name']}", "/credentials", {
        "name": credential["name"], "purpose": "STORAGE", "comment": "MinIO, identity svc-uc (reads no object)",
        "s3_compatible_access_key": {"access_key_id": credential["access_key_id"],
                                     "secret_access_key": base64.b64decode(encoded).decode()},
    })
    for location in storage["locations"]:
        catalog.ensure(f"location {location['name']}", f"/external-locations/{location['name']}", "/external-locations", {
            **location, "credential_name": credential["name"], "endpoint": storage["endpoint"], "path_style_access": True,
        })
    for entry in spec["catalogs"]:
        name = entry["name"]
        catalog.ensure(f"catalog {name}", f"/catalogs/{name}", "/catalogs", {"name": name, "comment": entry["comment"]})
        for schema in entry["schemas"]:
            catalog.ensure(f"schema {name}.{schema}", f"/schemas/{name}.{schema}", "/schemas", {"name": schema, "catalog_name": name})
    return 0


if __name__ == "__main__":
    sys.exit(main())
