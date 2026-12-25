"""The pages and their sign-in, against a fake Keycloak that signs ID tokens with a test key."""

import time
import urllib.parse

import jwt
import pytest
from fastapi.testclient import TestClient

from aml_access_console import policy
from aml_access_console.app import create_app
from aml_access_console.sync import SyncStatus
from aml_access_console.web.oidc import Oidc, OidcConfig
from aml_access_console.web.ui import UiSettings

ISSUER = "https://keycloak.example/realms/aml"
CONFIG = OidcConfig(issuer=ISSUER, internal_url="http://keycloak.internal:8080", realm="aml", client_id="access-console",
                    client_secret="s" * 32, redirect_uri="https://access.example/auth/callback",
                    after_logout="https://access.example/ui")


class FakeKeycloak:
    def __init__(self, private_key):
        self.key, self.groups, self.claims = private_key, ["grp_admin"], {}
        self.posted = []

    def post_form(self, url, form):
        self.posted.append((url, form))
        now = int(time.time())
        claims = {"iss": ISSUER, "aud": "access-console", "sub": "u1", "iat": now, "exp": now + 300,
                  "email": "admin1@aml.local", "preferred_username": "admin1", "groups": self.groups,
                  "nonce": self.nonce, **self.claims}
        return {"id_token": jwt.encode(claims, self.key, algorithm="RS256")}


@pytest.fixture
def setup(store, seed, keypair):
    content = policy.from_seed(seed)
    store.add_version(content, "seed", "version 1", None)
    store.add_version(content.with_role_sources(policy.default_role_sources(content.roles)), "seed", "sources", 1)
    store.add_snapshot({**content.roles, "analyst": ["analyst1@aml.local", "analyst3@aml.local"]}, [],
                       {"analyst": {"added": ["analyst3@aml.local"], "removed": []}})
    from cryptography.hazmat.primitives import serialization
    public = serialization.load_pem_public_key(keypair[1])
    kc = FakeKeycloak(keypair[0])
    asked = []

    def ask(principal, privilege, resource):
        asked.append((principal, privilege, resource))
        return principal == "analyst1@aml.local"

    status = SyncStatus()
    settings = UiSettings(oidc=Oidc(CONFIG, post_form=kc.post_form, signing_key=lambda token: public),
                          session_key="k" * 32, cookie_secure=False, ask_opa=ask)
    client = TestClient(create_app(store, keypair[0], "tok", sync_status=status, ui=settings), base_url="https://testserver")
    return client, kc, status, asked


def sign_in(client, kc, next_path="/ui"):
    to_keycloak = client.get(f"/auth/login?next={next_path}", follow_redirects=False)
    query = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(to_keycloak.headers["location"]).query))
    kc.nonce = query["nonce"]
    return client.get(f"/auth/callback?code=c0de&state={query['state']}", follow_redirects=False), query


def test_a_page_without_a_session_sends_to_the_sign_in(setup):
    client, *_ = setup
    response = client.get("/ui/policies", follow_redirects=False)
    assert response.status_code == 303 and response.headers["location"] == "/auth/login?next=/ui/policies"


def test_the_sign_in_uses_pkce_and_the_code_is_exchanged_inside_the_cluster(setup):
    client, kc, *_ = setup
    back, query = sign_in(client, kc)
    assert query["code_challenge_method"] == "S256" and query["client_id"] == "access-console"
    assert query["redirect_uri"] == "https://access.example/auth/callback"
    url, form = kc.posted[0]
    assert url == "http://keycloak.internal:8080/realms/aml/protocol/openid-connect/token"
    assert form["grant_type"] == "authorization_code" and form["code_verifier"] and form["code"] == "c0de"
    assert back.status_code == 303 and back.headers["location"] == "/ui"


def test_an_admin_sees_every_page(setup):
    client, kc, *_ = setup
    sign_in(client, kc)
    overview = client.get("/ui")
    assert overview.status_code == 200 and "v2.m1" in overview.text and "admin1 (admin)" in overview.text
    users = client.get("/ui/users").text
    assert "grp_analyst" in users and "analyst3@aml.local" in users and "Sync now" in users
    policies = client.get("/ui/policies?q=svc-detect").text
    assert "<b>svc-detect</b>" in policies and "of " in policies and "<b>investigator</b>" not in policies
    history = client.get("/ui/history?a=1&b=2").text
    assert "v1 → v2" in history and "source of <b>analyst</b>" in history and "snapshot 1" in history


def test_the_access_check_asks_opa_the_question_of_unity_catalog(setup):
    client, kc, _, asked = setup
    sign_in(client, kc)
    page = client.get("/ui/check?principal=analyst1@aml.local&privilege=SELECT&catalog=aml_ibm&schema=silver&table=t").text
    assert "ALLOWED" in page
    assert asked[-1] == ("analyst1@aml.local", "SELECT", {"id": "t", "type": "TABLE", "name": "t", "parents": [
        {"id": "s", "type": "SCHEMA", "name": "silver"}, {"id": "c", "type": "CATALOG", "name": "aml_ibm"}]})
    assert "DENIED" in client.get("/ui/check?principal=x@aml.local&catalog=aml_ibm").text


def test_someone_outside_grp_admin_and_grp_auditor_gets_403(setup):
    client, kc, *_ = setup
    kc.groups = ["grp_analyst"]
    sign_in(client, kc)
    response = client.get("/ui")
    assert response.status_code == 403 and "grp_admin" in response.text


def test_an_auditor_reads_but_cannot_press_sync_now(setup):
    client, kc, status, _ = setup
    kc.groups = ["grp_auditor"]
    sign_in(client, kc)
    assert "Sync now" not in client.get("/ui/users").text
    assert client.post("/ui/sync", data={"csrf": "anything"}).status_code == 403
    assert not status.wake.is_set()


def test_sync_now_needs_the_csrf_token_of_the_session(setup):
    client, kc, status, _ = setup
    sign_in(client, kc)
    assert client.post("/ui/sync", data={"csrf": "wrong"}).status_code == 403 and not status.wake.is_set()
    page = client.get("/ui/users").text
    token = page.split('name="csrf" value="')[1].split('"')[0]
    response = client.post("/ui/sync", data={"csrf": token}, follow_redirects=False)
    assert response.status_code == 303 and status.wake.is_set()


@pytest.mark.parametrize("bad", [{"nonce": "other"}, {"iss": "https://evil/realms/aml"}, {"aud": "another-client"},
                                 {"exp": int(time.time()) - 60}])
def test_an_id_token_that_does_not_fit_is_refused(setup, bad):
    client, kc, *_ = setup
    kc.claims = bad
    back, _ = sign_in(client, kc)
    assert back.status_code == 400
    assert client.get("/ui", follow_redirects=False).status_code == 303


def test_a_callback_with_another_state_is_refused(setup):
    client, kc, *_ = setup
    client.get("/auth/login", follow_redirects=False)
    assert client.get("/auth/callback?code=c&state=forged", follow_redirects=False).status_code == 400


def test_next_never_leaves_the_console(setup):
    client, kc, *_ = setup
    back, _ = sign_in(client, kc, next_path="https://evil.example/ui")
    assert back.headers["location"] == "/ui"
    back, _ = sign_in(client, kc, next_path="//evil.example/ui")
    assert back.headers["location"] == "/ui"


def test_sign_out_clears_the_session_and_ends_the_keycloak_session(setup):
    client, kc, *_ = setup
    sign_in(client, kc)
    response = client.get("/auth/logout", follow_redirects=False)
    assert response.headers["location"].startswith(f"{ISSUER}/protocol/openid-connect/logout?")
    assert "id_token_hint=" in response.headers["location"]
    assert client.get("/ui", follow_redirects=False).status_code == 303


def test_the_session_cookie_is_http_only_lax_and_secure(store, seed, keypair):
    store.add_version(policy.from_seed(seed), "seed", "v1", None)
    settings = UiSettings(oidc=Oidc(CONFIG, post_form=lambda u, f: {}, signing_key=lambda t: None), session_key="k" * 32,
                          cookie_secure=True, ask_opa=lambda *a: None)
    client = TestClient(create_app(store, keypair[0], "tok", ui=settings), base_url="https://testserver")
    cookie = client.get("/auth/login", follow_redirects=False).headers["set-cookie"].lower()
    assert "httponly" in cookie and "samesite=lax" in cookie and "secure" in cookie


def test_the_bundle_still_needs_only_the_token_of_opa(setup):
    client, *_ = setup
    assert client.get("/bundles/aml-policy.tar.gz", headers={"Authorization": "Bearer tok"}).status_code == 200
    assert client.get("/bundles/aml-policy.tar.gz").status_code == 401


def test_an_auditor_finds_a_refused_query_with_user_privilege_resource_and_revision(setup, store, opa_log):
    client, kc, *_ = setup
    store.add_decisions(opa_log.parsed(opa_log.event(1), opa_log.event(2, principal="svc-detect@aml.local", allow=True)))
    kc.groups = ["grp_auditor"]
    sign_in(client, kc)
    page = client.get("/ui/audit?result=deny&principal=analyst1").text
    assert "analyst1@aml.local" in page and "aml_ibm.silver.transaction" in page and "v3.m1" in page
    assert "denied" in page and "svc-detect@aml.local" not in page
    assert ("/ui/check?principal=analyst1%40aml.local&amp;privilege=SELECT&amp;catalog=aml_ibm&amp;schema=silver"
            "&amp;table=transaction") in page
    assert "svc-detect@aml.local" in client.get("/ui/audit?result=allow").text


def test_the_decision_audit_is_closed_to_others(setup):
    client, kc, *_ = setup
    kc.groups = ["grp_analyst"]
    sign_in(client, kc)
    assert client.get("/ui/audit").status_code == 403
