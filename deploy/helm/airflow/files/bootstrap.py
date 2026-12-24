"""The PostSync Job of the Airflow wrapper chart: what Airflow needs once and cannot declare itself (it replaces
deploy/scripts/airflow-bootstrap.sh). Idempotent; runs after every sync of the Application, once the migration is done.

  1. Keycloak, as the provider's own command: the scopes, resources and permissions of the auth manager (create-all).
  2. Keycloak: the client airflow decides AFFIRMATIVE (one permission saying yes is enough; a user with no Airflow role matches
     none and stays refused), and the groups of the realm aml get the client roles of airflow: grp_admin -> Admin,
     grp_analyst and grp_auditor -> Viewer; the other groups get nothing.
  3. Keycloak: the client airflow-disk-guard of the disk guard (deploy/k8s/monitoring/disk-guard.yaml), with its secret and the
     audience airflow; its service account gets one Airflow role, DiskGuard, whose only permission is Pool with the scopes GET,
     LIST and PUT: it reads the pools and sets their slots, nothing else.
  4. Airflow: the pool `spark` with one slot (doc 08 s3.2), made only when it is missing: the disk guard may have set it to 0,
     and a sync must not undo that.
  5. Postgres: the read-only role `monitoring` (made by the Postgres chart's provisioner) may SELECT the tables dag and dag_run of
     the database airflow, granted here by their owner, the role airflow, once the migration made them.

The Keycloak admin login and the secret of the disk guard are read from their Secrets in platform and monitoring through the
API (deploy/helm/platform-secrets lets this Job's ServiceAccount get exactly those two); no value is printed.
"""

from __future__ import annotations

import json
import os
import ssl
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from base64 import b64decode
from pathlib import Path

SA_DIR = Path("/var/run/secrets/kubernetes.io/serviceaccount")
REALM = os.environ.get("KEYCLOAK_REALM", "aml")
GROUP_ROLES = json.loads(os.environ.get("GROUP_ROLES", '{"grp_admin": "Admin", "grp_analyst": "Viewer", "grp_auditor": "Viewer"}'))
DISK_GUARD = "airflow-disk-guard"
POOL, POOL_SLOTS, POOL_TEXT = "spark", "1", "One Spark job at a time (doc 08 s3.2)"


class BootstrapError(Exception):
    """A step failed; the message says which (never a value)."""


def kube_secret(namespace: str, name: str) -> dict[str, str]:
    base = f"https://{os.environ['KUBERNETES_SERVICE_HOST']}:{os.environ['KUBERNETES_SERVICE_PORT']}"
    request = urllib.request.Request(f"{base}/api/v1/namespaces/{namespace}/secrets/{name}",
                                     headers={"Authorization": f"Bearer {(SA_DIR / 'token').read_text().strip()}"})
    try:
        with urllib.request.urlopen(request, context=ssl.create_default_context(cafile=str(SA_DIR / "ca.crt")),
                                    timeout=10) as response:
            data = json.loads(response.read()).get("data") or {}
    except urllib.error.HTTPError as error:
        raise BootstrapError(f"cannot read the Secret {namespace}/{name}: HTTP {error.code}") from error
    return {key: b64decode(value).decode() for key, value in data.items()}


class Keycloak:
    """The admin REST API of Keycloak, as the bootstrap admin of the realm master."""

    def __init__(self, base: str, user: str, password: str, call=None) -> None:
        self.base, self.call_raw = base.rstrip("/"), call or self._http
        token = self.call_raw("POST", f"{self.base}/realms/master/protocol/openid-connect/token", None, {
            "grant_type": "password", "client_id": "admin-cli", "username": user, "password": password})
        self.token = token["access_token"]

    @staticmethod
    def _http(method: str, url: str, token: str | None, form: dict | None = None, body=None):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        data = None
        if form is not None:
            data, headers["Content-Type"] = urllib.parse.urlencode(form).encode(), "application/x-www-form-urlencoded"
        elif body is not None:
            data, headers["Content-Type"] = json.dumps(body).encode(), "application/json"
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                text = response.read()
                return json.loads(text) if text else None
        except urllib.error.HTTPError as error:
            if error.code == 404 and method == "GET":
                return None
            raise BootstrapError(f"Keycloak {method} {urllib.parse.urlsplit(url).path}: HTTP {error.code}") from error

    def __call__(self, method: str, path: str, body=None):
        return self.call_raw(method, f"{self.base}/admin/realms/{REALM}{path}", self.token, None, body)


def one(items, name: str, field: str = "name"):
    """The item whose `field` is exactly `name` (Keycloak's search matches parts of names)."""
    return next((item for item in items or [] if item.get(field) == name), None)


def client_uuid(kc: Keycloak, client_id: str) -> str | None:
    found = one(kc("GET", "/clients?" + urllib.parse.urlencode({"clientId": client_id})), client_id, "clientId")
    return found["id"] if found else None


def ensure_affirmative(kc: Keycloak, airflow: str) -> str:
    server = kc("GET", f"/clients/{airflow}/authz/resource-server")
    if server is None:
        raise BootstrapError("the client airflow has no authorization services (create-all did not run)")
    if server.get("decisionStrategy") == "AFFIRMATIVE":
        return "decision strategy AFFIRMATIVE (kept)"
    kc("PUT", f"/clients/{airflow}/authz/resource-server", {**server, "decisionStrategy": "AFFIRMATIVE"})
    return "decision strategy set to AFFIRMATIVE"


def ensure_group_roles(kc: Keycloak, airflow: str) -> list[str]:
    done = []
    for group, role in GROUP_ROLES.items():
        found = one(kc("GET", "/groups?" + urllib.parse.urlencode({"search": group, "exact": "true"})), group)
        if found is None:
            raise BootstrapError(f"the group {group} does not exist in the realm {REALM}")
        path = f"/groups/{found['id']}/role-mappings/clients/{airflow}"
        if role in {r["name"] for r in kc("GET", path) or []}:
            done.append(f"{group} -> {role} (kept)")
            continue
        representation = kc("GET", f"/clients/{airflow}/roles/{urllib.parse.quote(role)}")
        if representation is None:
            raise BootstrapError(f"the client role {role} of airflow does not exist (create-all did not run)")
        kc("POST", path, [representation])
        done.append(f"{group} -> {role} (added)")
    return done


def ensure_disk_guard(kc: Keycloak, airflow: str, secret: str) -> list[str]:
    done = []
    guard = client_uuid(kc, DISK_GUARD)
    if guard is None:
        kc("POST", "/clients", {"clientId": DISK_GUARD, "secret": secret, "publicClient": False,
                                "serviceAccountsEnabled": True, "standardFlowEnabled": False,
                                "directAccessGrantsEnabled": False, "implicitFlowEnabled": False,
                                "description": "Disk guard: sets the Airflow pool spark to 0 when a disk is nearly full"})
        guard = client_uuid(kc, DISK_GUARD)
        done.append(f"client {DISK_GUARD} created")
    if (kc("GET", f"/clients/{guard}/client-secret") or {}).get("value") != secret:
        kc("PUT", f"/clients/{guard}", {**kc("GET", f"/clients/{guard}"), "secret": secret})
        done.append(f"client {DISK_GUARD}: secret set from monitoring/{DISK_GUARD}")
    if one(kc("GET", f"/clients/{guard}/protocol-mappers/models"), "audience airflow") is None:
        kc("POST", f"/clients/{guard}/protocol-mappers/models", {
            "name": "audience airflow", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper",
            "config": {"included.client.audience": "airflow", "access.token.claim": "true", "id.token.claim": "false"}})
        done.append("audience airflow added")
    role = kc("GET", f"/clients/{airflow}/roles/DiskGuard")
    if role is None:
        kc("POST", f"/clients/{airflow}/roles", {"name": "DiskGuard",
                                                 "description": "Read the pools and set their slots (the disk guard)"})
        role = kc("GET", f"/clients/{airflow}/roles/DiskGuard")
        done.append("client role DiskGuard created")
    server = f"/clients/{airflow}/authz/resource-server"
    policy = one(kc("GET", f"{server}/policy?" + urllib.parse.urlencode({"name": "DiskGuard"})), "DiskGuard")
    if policy is None:
        kc("POST", f"{server}/policy/role", {"name": "DiskGuard", "logic": "POSITIVE",
                                             "roles": [{"id": role["id"], "required": True}]})
        policy = one(kc("GET", f"{server}/policy?" + urllib.parse.urlencode({"name": "DiskGuard"})), "DiskGuard")
        done.append("policy DiskGuard created")
    # Keycloak keeps policies and permissions in one name space: the permission has its own name.
    permission = "Pool for DiskGuard"
    if one(kc("GET", f"{server}/permission?" + urllib.parse.urlencode({"name": permission})), permission) is None:
        pool = one(kc("GET", f"{server}/resource?" + urllib.parse.urlencode({"name": "Pool"})), "Pool")
        scopes = [one(kc("GET", f"{server}/scope?" + urllib.parse.urlencode({"name": n})), n) for n in ("GET", "LIST", "PUT")]
        if pool is None or None in scopes:
            raise BootstrapError("the resource Pool or its scopes GET, LIST, PUT are missing (create-all did not run)")
        kc("POST", f"{server}/permission/scope", {"name": permission, "type": "scope", "resources": [pool["_id"]],
                                                  "scopes": [s["id"] for s in scopes], "policies": [policy["id"]],
                                                  "decisionStrategy": "AFFIRMATIVE"})
        done.append(f"permission {permission} created (Pool: GET, LIST, PUT)")
    account = kc("GET", f"/clients/{guard}/service-account-user")
    path = f"/users/{account['id']}/role-mappings/clients/{airflow}"
    if "DiskGuard" not in {r["name"] for r in kc("GET", path) or []}:
        kc("POST", path, [role])
        done.append(f"service account of {DISK_GUARD} -> DiskGuard")
    return done or [f"disk guard: client {DISK_GUARD}, role DiskGuard (Pool: GET, LIST, PUT) already in place"]


def run(args: list[str], what: str, secret_args: int = 0) -> subprocess.CompletedProcess:
    """An airflow command; `secret_args` trailing arguments are never shown in a message."""
    done = subprocess.run(args, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        shown = " ".join(args[:len(args) - secret_args] + ["***"] * secret_args)
        raise BootstrapError(f"{what} failed ({shown}): {done.stderr.strip()[-400:]}")
    return done


def ensure_pool(runner=run) -> str:
    existing = subprocess.run(["airflow", "pools", "get", POOL], capture_output=True, text=True, check=False)
    if existing.returncode == 0:
        return f"pool {POOL} exists (kept as it is: the disk guard may have set it to 0)"
    runner(["airflow", "pools", "set", POOL, POOL_SLOTS, POOL_TEXT], f"creating the pool {POOL}")
    return f"pool {POOL} created with {POOL_SLOTS} slot"


def grant_monitoring(connect) -> str:
    with connect() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT 1 FROM pg_roles WHERE rolname = 'monitoring'")
        if cursor.fetchone() is None:
            return "role monitoring does not exist yet (the Postgres provisioner makes it): skipped"
        cursor.execute("GRANT USAGE ON SCHEMA public TO monitoring")
        cursor.execute("GRANT SELECT ON dag, dag_run TO monitoring")
    return "monitoring may SELECT dag and dag_run"


def main() -> int:
    try:
        admin = kube_secret(os.environ["KEYCLOAK_ADMIN_NAMESPACE"], os.environ["KEYCLOAK_ADMIN_SECRET"])
        guard_secret = kube_secret(os.environ["DISK_GUARD_NAMESPACE"], DISK_GUARD).get("clientSecret")
        if not admin.get("username") or not admin.get("password") or not guard_secret:
            raise BootstrapError("the Keycloak admin login or the secret of the disk guard is empty")
        # The password is the last argument (create-all takes it there or asks a terminal): never shown in a message.
        out = run(["airflow", "keycloak-auth-manager", "create-all", "--user-realm", "master",
                   "--username", admin["username"], "--password", admin["password"]], "create-all", secret_args=1)
        print("create-all:", " ".join(line for line in out.stdout.splitlines()
                                      if any(w in line.lower() for w in ("success", "already", "created"))) or "done")
        kc = Keycloak(os.environ["KEYCLOAK_ADMIN_URL"], admin["username"], admin["password"])
        airflow = client_uuid(kc, "airflow")
        if airflow is None:
            raise BootstrapError(f"the client airflow does not exist in the realm {REALM}")
        print(ensure_affirmative(kc, airflow))
        print("\n".join(ensure_group_roles(kc, airflow)))
        print("\n".join(ensure_disk_guard(kc, airflow, guard_secret)))
        print(ensure_pool())

        import psycopg2  # in the image of Airflow, whose database is Postgres

        print(grant_monitoring(lambda: psycopg2.connect(os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"])))
    except BootstrapError as error:
        print(f"airflow bootstrap: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
