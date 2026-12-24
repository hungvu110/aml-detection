"""End-to-end check of phase 2a (doc 14 s7): the members of each role come from a real Keycloak.

  1. Keycloak (the image of the chart) imports deploy/helm/keycloak/files/aml-realm.json, placeholders filled at random
  2. the Keycloak chart's provisioner (files/provision_clients.py) makes the client access-console and its read-only roles
  3. the console starts with the seed and the sync: version 1, then version 2 (role sources), then the first snapshot
  4. the members in the bundle are exactly those of data.json; a real OPA answers the 34 golden questions
  5. a new user analyst3 put into grp_analyst gets SELECT on silver from OPA within 90 s, and loses it when taken out

Needs docker, the console installed and PG* of a throwaway database. Run from the repo root: python access-console/e2e/keycloak_e2e.py
"""

from __future__ import annotations

import gzip
import importlib.util
import io
import json
import os
import re
import secrets
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
from pathlib import Path

import opa_e2e as base  # same folder: keypair, start_opa, ask, http, wait

REPO = base.REPO
KEYCLOAK_IMAGE = "quay.io/keycloak/keycloak:26.8.2"
KEYCLOAK_PORT = 18480
KC = f"http://127.0.0.1:{KEYCLOAK_PORT}"
REALM_FILE = REPO / "deploy" / "helm" / "keycloak" / "files" / "aml-realm.json"
PROVISIONER = REPO / "deploy" / "helm" / "keycloak" / "files" / "provision_clients.py"
SILVER = {"principal": "analyst3@aml.local", "privilege": "SELECT", "catalog": "aml_ibm", "schema": "silver",
          "table": "transaction", "why": "analyst3 through grp_analyst"}


def load_provisioner():
    spec = importlib.util.spec_from_file_location("provision_clients", PROVISIONER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def start_keycloak(tmp: Path, admin_password: str) -> None:
    realm = REALM_FILE.read_text()
    env = []
    for name in sorted(set(re.findall(r"\$\{([A-Z0-9_]+)\}", realm))):
        env += ["-e", f"{name}={secrets.token_hex(12)}"]  # test values for the placeholders of the realm file
    (tmp / "import").mkdir()
    (tmp / "import" / "aml-realm.json").write_text(realm)
    subprocess.run(["docker", "rm", "-f", "kc-e2e"], capture_output=True)
    base.run("docker", "create", "--name", "kc-e2e", "-p", f"{KEYCLOAK_PORT}:8080",
             "-e", "KC_BOOTSTRAP_ADMIN_USERNAME=admin", "-e", f"KC_BOOTSTRAP_ADMIN_PASSWORD={admin_password}", *env,
             KEYCLOAK_IMAGE, "start-dev", "--import-realm")
    base.run("docker", "cp", f"{tmp / 'import'}/.", "kc-e2e:/opt/keycloak/data/import")
    base.run("docker", "start", "kc-e2e")
    base.wait("Keycloak to import the realm aml",
              lambda: base.http(f"{KC}/realms/aml/.well-known/openid-configuration")[0] == 200, seconds=240)


def bundle_roles(token: str) -> dict:
    request = urllib.request.Request(f"http://127.0.0.1:{base.CONSOLE_PORT}/bundles/aml-policy.tar.gz",
                                     headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(request, timeout=5) as response:
        with tarfile.open(fileobj=io.BytesIO(gzip.decompress(response.read()))) as tar:
            return json.loads(tar.extractfile("/data.json").read())["roles"]


def until(what: str, check, seconds: float) -> float:
    start = time.time()
    base.wait(what, check, seconds)
    return time.time() - start


def main() -> int:
    seed = json.loads((base.CHART / "files" / "data.json").read_text())
    golden = json.loads((base.CHART / "tests" / "golden.json").read_text())["golden_questions"]
    tmp = Path(tempfile.mkdtemp(prefix="kc-e2e-"))
    admin_password, client_secret, token = secrets.token_hex(12), secrets.token_hex(16), secrets.token_hex(16)
    private, public = base.keypair()
    for name, value in (("private_key.pem", private), ("token", token.encode()), ("client-secret", client_secret.encode())):
        (tmp / name).write_bytes(value)
    base.prepare(tmp, seed, public, token)
    failures: list[str] = []
    console = None
    try:
        start_keycloak(tmp, admin_password)
        prov = load_provisioner()
        kc = prov.Http(KC)
        prov.admin_login(kc, "admin", admin_password, 60)
        spec = {"realm": "aml", "clientId": "access-console", "redirectUris": ["https://access.aml.localhost/auth/callback"],
                "webOrigins": ["https://access.aml.localhost"], "defaultClientScopes": ["kc-admin-api"],
                "serviceAccountRoles": {"realm-management": ["view-users", "query-groups", "view-clients"]}}
        uuid = prov.ensure_client(kc, spec, client_secret)
        prov.ensure_default_scopes(kc, "aml", uuid, spec["defaultClientScopes"])
        prov.ensure_service_account_roles(kc, "aml", uuid, spec["serviceAccountRoles"])

        env = {**os.environ, "ACCESS_CONSOLE_SIGNING_KEY_FILE": str(tmp / "private_key.pem"),
               "ACCESS_CONSOLE_OPA_TOKEN_FILE": str(tmp / "token"), "ACCESS_CONSOLE_PORT": str(base.CONSOLE_PORT),
               "ACCESS_CONSOLE_SEED_FILE": str(base.CHART / "files" / "data.json"),
               "ACCESS_CONSOLE_KEYCLOAK_URL": KC, "ACCESS_CONSOLE_KEYCLOAK_SECRET_FILE": str(tmp / "client-secret"),
               "ACCESS_CONSOLE_SYNC_SECONDS": "5"}
        console = subprocess.Popen(["aml-access-console", "serve"], env=env)
        base.wait("the first snapshot", lambda: ".m" in base.http(f"http://127.0.0.1:{base.CONSOLE_PORT}/readyz")[1]
                  .get("revision", ""), seconds=90)
        live = json.loads(base.run("aml-access-console", "live", env=env).stdout)
        print(json.dumps(live))
        if live["version"] != 2 or not live["role_sources"] or live["identity_snapshot"]["flags"]:
            failures.append(f"after the bootstrap: {live}")
        roles = bundle_roles(token)
        if roles != {r: sorted(m) for r, m in seed["roles"].items()}:
            failures.append(f"the members read from Keycloak differ from data.json: {roles}")

        base.start_opa("after", tmp / "after", ["uc.rego", "authz.rego", "boot.json"], [
            "--config-file=/w/bundle.yaml", "--set-file=keys.console.key=/w/public_key.pem",
            f"--set=services.console.url=http://host.docker.internal:{base.CONSOLE_PORT}",
            "--set=services.console.credentials.bearer.token_path=/w/token", "--set=persistence_directory=/tmp/opa"])
        base.wait("OPA to activate the bundle",
                  lambda: base.http(f"http://127.0.0.1:{base.OPA_PORTS['after']}/health?bundles=true")[0] == 200)
        failures += [f"golden: {q['why']}" for q in golden if base.ask(base.OPA_PORTS["after"], q) != q["allow"]]
        if base.ask(base.OPA_PORTS["after"], SILVER) is not False:
            failures.append("analyst3 has a right before it exists")

        # A new user in Keycloak, then into grp_analyst: OPA must grant within 90 s, and take it back when removed.
        kc.call("POST", "/admin/realms/aml/users", {"username": "analyst3", "email": "analyst3@aml.local",
                                                     "enabled": True, "emailVerified": True})
        user = kc.call("GET", "/admin/realms/aml/users?username=analyst3&exact=true")[0]
        group = [g for g in kc.call("GET", "/admin/realms/aml/groups?search=grp_analyst&exact=true") if g["name"] == "grp_analyst"][0]
        kc.call("PUT", f"/admin/realms/aml/users/{user['id']}/groups/{group['id']}")
        granted = until("OPA to grant analyst3", lambda: base.ask(base.OPA_PORTS["after"], SILVER) is True, 90)
        kc.call("DELETE", f"/admin/realms/aml/users/{user['id']}/groups/{group['id']}")
        revoked = until("OPA to take it back", lambda: base.ask(base.OPA_PORTS["after"], SILVER) is False, 90)
        print(f"analyst3: granted {granted:.0f} s after joining grp_analyst, refused {revoked:.0f} s after leaving it")
    finally:
        if console is not None:
            console.terminate()
        for name in ("kc-e2e", "opa-e2e-after"):
            subprocess.run(["docker", "rm", "-f", name], capture_output=True)

    if failures:
        print("FAILED:\n  " + "\n  ".join(failures))
        return 1
    print(f"OK: Keycloak members = data.json, {len(golden)} golden questions right, a group change reaches OPA and is undone")
    return 0


if __name__ == "__main__":
    sys.exit(main())
