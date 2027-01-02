"""The provisioner Job of the Keycloak chart: make the clients listed in values `provisionClients`, idempotently.

The realm file is imported only at the first start (deploy/values/keycloak/README.md), so a client added later is made here,
after every sync, instead of by hand. For each entry: read the client secret from the Secret of the owning application (its
chart made it, and grants this ServiceAccount `get` on that one Secret), then create or update that one client, and give its
service account exactly the listed client roles (missing ones are added, others removed). No other client is touched.

PROVISION (JSON, from values): [{"realm": "aml", "clientId": "access-console",
  "secret": {"namespace": "aml", "secret": "access-console-keycloak", "key": "client-secret"},
  "redirectUris": ["https://access.aml.localhost/auth/callback"], "webOrigins": ["https://access.aml.localhost"],
  "defaultClientScopes": ["kc-admin-api"],
  "serviceAccountRoles": {"realm-management": ["view-users", "query-groups", "view-clients"]}}]
`protocolMappers` are created or updated by name (never removed), e.g. the groups claim that the sign-in of the console reads.
`defaultClientScopes` are added to the client (never removed): Keycloak 26.8 accepts a token on its admin API only when it
carries the audience of the scope kc-admin-api, which admin-cli has and a client made through the API does not.
`postLogoutRedirectUris` are the pages Keycloak may send a user back to after the logout (default: the redirect URIs).
`serviceAccountEmail` is set (verified) on the client's service account: Unity Catalog maps a token to its registered user by
the e-mail claim, as for the svc-* clients of the realm file (the console's lookup identity, doc 14 s9).
`mappersOnly`: true is for a client that the realm file made: only its `protocolMappers` are added or updated. Its secret, its
flows and its roles are not read and not changed, and the job fails when it is not there.
KEYCLOAK_URL, KEYCLOAK_ADMIN_USER, KEYCLOAK_ADMIN_PASSWORD: the bootstrap admin of the realm master.
Never prints a secret. Standard library only (python:3.12-alpine).
"""

from __future__ import annotations

import base64
import json
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

SA = Path("/var/run/secrets/kubernetes.io/serviceaccount")
SECRET = re.compile(r"^[A-Za-z0-9]{16,}$")


class Http:
    def __init__(self, base: str) -> None:
        self.base, self.token = base.rstrip("/"), ""

    def call(self, method: str, path: str, body=None, form: dict | None = None):
        headers = {"Authorization": f"Bearer {self.token}"} if self.token else {}
        data = None
        if form is not None:
            data = urllib.parse.urlencode(form).encode()
        elif body is not None:
            data, headers["Content-Type"] = json.dumps(body).encode(), "application/json"
        request = urllib.request.Request(self.base + path, data=data, method=method, headers=headers)
        with urllib.request.urlopen(request, timeout=15) as response:
            raw = response.read()
            return json.loads(raw) if raw else None


def kube_secret(ref: dict) -> str | None:
    """The key of a Secret of another namespace, or None while it is not there (403 before the RoleBinding exists)."""
    base = f"https://{os.environ['KUBERNETES_SERVICE_HOST']}:{os.environ['KUBERNETES_SERVICE_PORT']}"
    request = urllib.request.Request(f"{base}/api/v1/namespaces/{ref['namespace']}/secrets/{ref['secret']}",
                                     headers={"Authorization": f"Bearer {(SA / 'token').read_text().strip()}"})
    try:
        with urllib.request.urlopen(request, context=ssl.create_default_context(cafile=str(SA / "ca.crt")),
                                    timeout=10) as response:
            value = (json.loads(response.read()).get("data") or {}).get(ref["key"])
    except urllib.error.HTTPError as error:
        if error.code in (403, 404):
            return None
        raise
    return base64.b64decode(value).decode() if value else None


def wait_for(what: str, read, seconds: int):
    deadline = time.time() + seconds
    while True:
        value = read()
        if value is not None:
            return value
        if time.time() > deadline:
            raise SystemExit(f"timed out waiting for {what}")
        print(f"waiting for {what}", flush=True)
        time.sleep(10)


def admin_login(kc: Http, user: str, password: str, seconds: int) -> None:
    def token():
        try:
            answer = kc.call("POST", "/realms/master/protocol/openid-connect/token",
                             form={"grant_type": "password", "client_id": "admin-cli", "username": user, "password": password})
            return answer["access_token"]
        except (urllib.error.URLError, OSError):
            return None
    kc.token = wait_for("Keycloak", token, seconds)


def client_representation(spec: dict, secret: str, existing: dict | None) -> dict:
    rep = dict(existing or {})
    rep.update({
        "clientId": spec["clientId"], "enabled": True, "protocol": "openid-connect", "publicClient": False,
        "clientAuthenticatorType": "client-secret", "secret": secret,
        "standardFlowEnabled": bool(spec.get("redirectUris")), "implicitFlowEnabled": False,
        "directAccessGrantsEnabled": bool(spec.get("passwordSignIn")), "serviceAccountsEnabled": bool(spec.get("serviceAccountRoles")),
        "redirectUris": spec.get("redirectUris", []), "webOrigins": spec.get("webOrigins", []),
    })
    # Keycloak refuses a logout whose post_logout_redirect_uri is not listed here ("Invalid redirect uri"); "+" means the
    # redirect URIs, which hold only the callback, so a client that sends its users elsewhere lists those pages.
    after_logout = "##".join(spec.get("postLogoutRedirectUris", [])) or "+"
    rep["attributes"] = {**(rep.get("attributes") or {}), "pkce.code.challenge.method": "S256",
                         "post.logout.redirect.uris": after_logout}
    return rep


def ensure_client(kc: Http, spec: dict, secret: str) -> str:
    realm, client_id = spec["realm"], spec["clientId"]
    found = kc.call("GET", f"/admin/realms/{realm}/clients?" + urllib.parse.urlencode({"clientId": client_id})) or []
    if found:
        kc.call("PUT", f"/admin/realms/{realm}/clients/{found[0]['id']}", client_representation(spec, secret, found[0]))
        print(f"client {client_id} updated in realm {realm}")
        return found[0]["id"]
    kc.call("POST", f"/admin/realms/{realm}/clients", client_representation(spec, secret, None))
    print(f"client {client_id} created in realm {realm}")
    return kc.call("GET", f"/admin/realms/{realm}/clients?" + urllib.parse.urlencode({"clientId": client_id}))[0]["id"]


def existing_client(kc: Http, realm: str, client_id: str) -> str:
    found = kc.call("GET", f"/admin/realms/{realm}/clients?" + urllib.parse.urlencode({"clientId": client_id})) or []
    if not found:
        raise SystemExit(f"client {client_id} does not exist in realm {realm}: mappersOnly does not make it")
    return found[0]["id"]


def ensure_mappers(kc: Http, realm: str, client_uuid: str, mappers: list[dict]) -> None:
    path = f"/admin/realms/{realm}/clients/{client_uuid}/protocol-mappers/models"
    have = {m["name"]: m for m in kc.call("GET", path) or []}
    for mapper in mappers:
        wanted = {"name": mapper["name"], "protocol": "openid-connect", "protocolMapper": mapper["protocolMapper"],
                  "config": {k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in mapper["config"].items()}}
        if mapper["name"] not in have:
            kc.call("POST", path, wanted)
            print(f"protocol mapper {mapper['name']} added")
        elif have[mapper["name"]].get("config") != wanted["config"]:
            kc.call("PUT", f"{path}/{have[mapper['name']]['id']}", {**wanted, "id": have[mapper["name"]]["id"]})
            print(f"protocol mapper {mapper['name']} updated")


def ensure_default_scopes(kc: Http, realm: str, client_uuid: str, names: list[str]) -> None:
    scopes = {s["name"]: s["id"] for s in kc.call("GET", f"/admin/realms/{realm}/client-scopes") or []}
    have = {s["name"] for s in kc.call("GET", f"/admin/realms/{realm}/clients/{client_uuid}/default-client-scopes") or []}
    for name in names:
        if name not in scopes:
            raise SystemExit(f"client scope {name} does not exist in realm {realm}")
        if name not in have:
            kc.call("PUT", f"/admin/realms/{realm}/clients/{client_uuid}/default-client-scopes/{scopes[name]}")
            print(f"client scope {name} added")


def ensure_service_account_email(kc: Http, realm: str, client_uuid: str, email: str) -> None:
    user = kc.call("GET", f"/admin/realms/{realm}/clients/{client_uuid}/service-account-user")
    if user.get("email") == email and user.get("emailVerified"):
        return
    kc.call("PUT", f"/admin/realms/{realm}/users/{user['id']}", {**user, "email": email, "emailVerified": True})
    print(f"service account of {user.get('username')}: e-mail {email}")


def ensure_service_account_roles(kc: Http, realm: str, client_uuid: str, wanted: dict[str, list[str]]) -> None:
    user = kc.call("GET", f"/admin/realms/{realm}/clients/{client_uuid}/service-account-user")
    for owner, names in wanted.items():
        owner_uuid = kc.call("GET", f"/admin/realms/{realm}/clients?" + urllib.parse.urlencode({"clientId": owner}))[0]["id"]
        path = f"/admin/realms/{realm}/users/{user['id']}/role-mappings/clients/{owner_uuid}"
        have = {r["name"]: r for r in kc.call("GET", path) or []}
        add = [kc.call("GET", f"/admin/realms/{realm}/clients/{owner_uuid}/roles/{n}") for n in names if n not in have]
        extra = [r for n, r in have.items() if n not in names]
        if add:
            kc.call("POST", path, add)
        if extra:
            kc.call("DELETE", path, extra)
        print(f"service account of {user.get('username')}: {owner} roles {sorted(names)}"
              f" (+{len(add)}, -{len(extra)})")


def main() -> int:
    specs = json.loads(os.environ["PROVISION"])
    wait = int(os.environ.get("WAIT_SECONDS", "1200"))
    secrets = {}
    for spec in specs:
        if spec.get("mappersOnly"):
            continue
        secret = wait_for(f"the secret of {spec['clientId']}", lambda s=spec: kube_secret(s["secret"]), wait)
        if not SECRET.match(secret):
            print(f"the secret of {spec['clientId']} must be at least 16 letters and digits", file=sys.stderr)
            return 1
        secrets[spec["clientId"]] = secret
    kc = Http(os.environ["KEYCLOAK_URL"])
    admin_login(kc, os.environ["KEYCLOAK_ADMIN_USER"], os.environ["KEYCLOAK_ADMIN_PASSWORD"], wait)
    for spec in specs:
        if spec.get("mappersOnly"):
            ensure_mappers(kc, spec["realm"], existing_client(kc, spec["realm"], spec["clientId"]), spec["protocolMappers"])
            continue
        client_uuid = ensure_client(kc, spec, secrets[spec["clientId"]])
        if spec.get("defaultClientScopes"):
            ensure_default_scopes(kc, spec["realm"], client_uuid, spec["defaultClientScopes"])
        if spec.get("protocolMappers"):
            ensure_mappers(kc, spec["realm"], client_uuid, spec["protocolMappers"])
        if spec.get("serviceAccountRoles"):
            ensure_service_account_roles(kc, spec["realm"], client_uuid, spec["serviceAccountRoles"])
        if spec.get("serviceAccountEmail"):
            ensure_service_account_email(kc, spec["realm"], client_uuid, spec["serviceAccountEmail"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
