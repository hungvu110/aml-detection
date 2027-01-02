"""files/provision_clients.py against a Keycloak admin API kept in memory."""

import importlib.util
import json
import urllib.parse
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "files" / "provision_clients.py"
SPEC = {"realm": "aml", "clientId": "access-console",
        "secret": {"namespace": "aml", "secret": "access-console-keycloak", "key": "client-secret"},
        "redirectUris": ["https://access.aml.localhost/auth/callback"], "webOrigins": ["https://access.aml.localhost"],
        "serviceAccountRoles": {"realm-management": ["view-users", "query-groups", "view-clients"]}}


@pytest.fixture
def module():
    spec = importlib.util.spec_from_file_location("provision_clients", SCRIPT)
    loaded = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


class FakeKeycloak:
    """Just enough of /admin/realms/aml: clients, their service accounts and the client roles of realm-management."""

    def __init__(self):
        self.clients = {"rm": {"id": "rm", "clientId": "realm-management"},
                        "other": {"id": "other", "clientId": "airflow", "secret": "untouched"}}
        self.roles = {n: {"id": f"r-{n}", "name": n} for n in
                      ["view-users", "query-groups", "view-clients", "manage-users", "realm-admin"]}
        self.mappings: dict[str, list[dict]] = {}
        self.scopes = [{"id": "s-basic", "name": "basic"}, {"id": "s-admin", "name": "kc-admin-api"}]
        self.client_scopes: dict[str, list[str]] = {}
        self.mappers: dict[str, list[dict]] = {}
        self.users: dict[str, dict] = {}
        self.calls = []

    def call(self, method, path, body=None, form=None):
        self.calls.append((method, path))
        base, _, query = path.partition("?")
        parts = base.split("/")[4:]  # after /admin/realms/aml
        if parts[0] == "clients" and parts[2:4] == ["protocol-mappers", "models"]:
            have = self.mappers.setdefault(parts[1], [])
            if method == "GET":
                return [dict(m) for m in have]
            if method == "POST":
                have.append({**body, "id": f"m{len(have)}"})
            if method == "PUT":
                self.mappers[parts[1]] = [body if m["id"] == parts[4] else m for m in have]
            return None
        if parts == ["client-scopes"]:
            return list(self.scopes)
        if parts[0] == "clients" and parts[2:3] == ["default-client-scopes"]:
            have = self.client_scopes.setdefault(parts[1], ["s-basic"])
            if method == "GET":
                return [s for s in self.scopes if s["id"] in have]
            have.append(parts[3])
            return None
        if parts == ["clients"] and method == "GET":
            wanted = urllib.parse.parse_qs(query).get("clientId", [None])[0]
            return [dict(c) for c in self.clients.values() if c["clientId"] == wanted]
        if parts == ["clients"] and method == "POST":
            self.clients["new"] = {**body, "id": "new"}
            return None
        if parts[0] == "clients" and len(parts) == 2 and method == "PUT":
            self.clients[parts[1]] = {**body, "id": parts[1]}
            return None
        if parts[0] == "clients" and parts[2:] == ["service-account-user"]:
            user = self.users.setdefault(f"sa-{parts[1]}", {
                "id": f"sa-{parts[1]}", "username": f"service-account-{self.clients[parts[1]]['clientId']}", "enabled": True})
            return dict(user)
        if parts[0] == "users" and len(parts) == 2 and method == "PUT":
            self.users[parts[1]] = dict(body)
            return None
        if parts[0] == "clients" and parts[2] == "roles":
            return self.roles[parts[3]]
        if parts[0] == "users" and parts[2:4] == ["role-mappings", "clients"]:
            have = self.mappings.setdefault(parts[1], [])
            if method == "GET":
                return list(have)
            if method == "POST":
                have.extend(body)
            if method == "DELETE":
                self.mappings[parts[1]] = [r for r in have if r["name"] not in {b["name"] for b in body}]
            return None
        raise AssertionError(f"unexpected call {method} {path}")


def _run(module, kc):
    uuid = module.ensure_client(kc, SPEC, "S" * 32)
    module.ensure_service_account_roles(kc, "aml", uuid, SPEC["serviceAccountRoles"])
    return uuid


def test_a_new_client_is_created_confidential_with_pkce_and_a_service_account(module):
    kc = FakeKeycloak()
    _run(module, kc)
    client = kc.clients["new"]
    assert client["clientId"] == "access-console" and client["publicClient"] is False and client["secret"] == "S" * 32
    assert client["serviceAccountsEnabled"] and client["standardFlowEnabled"] and not client["directAccessGrantsEnabled"]
    assert client["attributes"]["pkce.code.challenge.method"] == "S256"
    assert sorted(r["name"] for r in kc.mappings["sa-new"]) == ["query-groups", "view-clients", "view-users"]


def test_a_second_run_updates_the_same_client_and_adds_no_role(module):
    kc = FakeKeycloak()
    _run(module, kc)
    kc.calls.clear()
    _run(module, kc)
    assert ("POST", "/admin/realms/aml/clients") not in kc.calls
    assert len(kc.mappings["sa-new"]) == 3


def test_extra_roles_of_the_service_account_are_removed(module):
    kc = FakeKeycloak()
    _run(module, kc)
    kc.mappings["sa-new"].append(kc.roles["realm-admin"])
    _run(module, kc)
    assert "realm-admin" not in [r["name"] for r in kc.mappings["sa-new"]]


def test_no_other_client_is_touched(module):
    kc = FakeKeycloak()
    _run(module, kc)
    _run(module, kc)
    assert kc.clients["other"] == {"id": "other", "clientId": "airflow", "secret": "untouched"}
    assert not [c for c in kc.calls if c[0] in ("PUT", "POST", "DELETE") and "/clients/other" in c[1]]


def test_a_weak_secret_is_refused(module, monkeypatch):
    monkeypatch.setenv("PROVISION", json.dumps([SPEC]))
    monkeypatch.setattr(module, "kube_secret", lambda ref: "short")
    assert module.main() == 1


def test_the_admin_api_scope_is_added_once_and_other_scopes_stay(module):
    kc = FakeKeycloak()
    uuid = _run(module, kc)
    module.ensure_default_scopes(kc, "aml", uuid, ["kc-admin-api"])
    module.ensure_default_scopes(kc, "aml", uuid, ["kc-admin-api"])
    assert kc.client_scopes[uuid] == ["s-basic", "s-admin"]


def test_an_unknown_scope_stops_the_job(module):
    kc = FakeKeycloak()
    uuid = _run(module, kc)
    with pytest.raises(SystemExit, match="does not exist"):
        module.ensure_default_scopes(kc, "aml", uuid, ["no-such-scope"])


GROUPS = {"name": "groups", "protocolMapper": "oidc-group-membership-mapper",
          "config": {"claim.name": "groups", "full.path": False, "id.token.claim": True}}


def test_a_mapper_is_added_once_then_updated_when_its_config_changes(module):
    kc = FakeKeycloak()
    uuid = _run(module, kc)
    module.ensure_mappers(kc, "aml", uuid, [GROUPS])
    module.ensure_mappers(kc, "aml", uuid, [GROUPS])
    assert len(kc.mappers[uuid]) == 1 and kc.mappers[uuid][0]["config"]["full.path"] == "false"
    changed = {**GROUPS, "config": {**GROUPS["config"], "full.path": True}}
    module.ensure_mappers(kc, "aml", uuid, [changed])
    assert len(kc.mappers[uuid]) == 1 and kc.mappers[uuid][0]["config"]["full.path"] == "true"


def test_the_service_account_gets_its_email_once_and_keeps_its_other_fields(module):
    kc = FakeKeycloak()
    uuid = _run(module, kc)
    module.ensure_service_account_email(kc, "aml", uuid, "access-console@aml.local")
    user = kc.users[f"sa-{uuid}"]
    assert user["email"] == "access-console@aml.local" and user["emailVerified"] is True
    assert user["username"] == "service-account-access-console" and user["enabled"] is True
    puts = len([c for c in kc.calls if c[0] == "PUT" and "/users/" in c[1]])
    module.ensure_service_account_email(kc, "aml", uuid, "access-console@aml.local")
    assert len([c for c in kc.calls if c[0] == "PUT" and "/users/" in c[1]]) == puts == 1


def test_the_post_logout_redirects_are_the_listed_ones_or_the_redirect_uris(module):
    """Keycloak refuses a logout whose post_logout_redirect_uri is not listed: the console sends its users back to /ui."""
    kc = FakeKeycloak()
    module.ensure_client(kc, {**SPEC, "postLogoutRedirectUris": ["https://access.aml.localhost/ui",
                                                                 "https://access.aml.localhost/"]}, "S" * 32)
    assert kc.clients["new"]["attributes"]["post.logout.redirect.uris"] == \
        "https://access.aml.localhost/ui##https://access.aml.localhost/"
    module.ensure_client(kc, SPEC, "S" * 32)
    assert kc.clients["new"]["attributes"]["post.logout.redirect.uris"] == "+"  # "+": the same as the redirect URIs


def test_only_a_client_that_says_so_may_ask_with_a_password(module):
    """The SQL engine (doc 15) gets a user name and a password from a JDBC client; nobody else may send Keycloak a password."""
    engine = module.client_representation({"realm": "aml", "clientId": "kyuubi", "passwordSignIn": True}, "s" * 16, None)
    assert (engine["directAccessGrantsEnabled"], engine["standardFlowEnabled"], engine["serviceAccountsEnabled"]) == (True, False, False)
    assert module.client_representation(SPEC, "s" * 16, None)["directAccessGrantsEnabled"] is False


def test_a_client_of_the_realm_file_gets_its_mapper_and_nothing_else(module, monkeypatch):
    """svc-mlops: a second audience in its token. Its secret is in use by Unity Catalog, so it must stay what it is."""
    kc = FakeKeycloak()
    audience = {"name": "audience-mlflow", "protocolMapper": "oidc-audience-mapper", "config": {"included.client.audience": "mlflow", "access.token.claim": True}}
    spec = {"realm": "aml", "clientId": "airflow", "mappersOnly": True, "protocolMappers": [audience]}
    before = dict(kc.clients["other"])
    monkeypatch.setattr(module, "Http", lambda base: kc)
    monkeypatch.setattr(module, "admin_login", lambda *a: None)
    monkeypatch.setattr(module, "kube_secret", lambda ref: pytest.fail("its secret was read"))
    for name, value in {"PROVISION": json.dumps([spec]), "KEYCLOAK_URL": "http://kc", "KEYCLOAK_ADMIN_USER": "a", "KEYCLOAK_ADMIN_PASSWORD": "b"}.items():
        monkeypatch.setenv(name, value)
    assert module.main() == 0 and module.main() == 0
    assert kc.clients["other"] == before and [m["config"] for m in kc.mappers["other"]] == [{"included.client.audience": "mlflow", "access.token.claim": "true"}]
    monkeypatch.setenv("PROVISION", json.dumps([{**spec, "clientId": "not-there"}]))
    with pytest.raises(SystemExit, match="does not exist"):
        module.main()
