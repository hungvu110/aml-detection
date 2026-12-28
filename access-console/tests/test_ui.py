"""The pages and their sign-in, against a fake Keycloak that signs ID tokens with a test key."""

import re
import time
import urllib.parse

import jwt
import pytest
from fastapi.testclient import TestClient

from aml_access_console import policy
from aml_access_console.app import create_app
from aml_access_console.sync import SyncStatus
from aml_access_console.web.opa_run import OpaUnavailable
from aml_access_console.web.oidc import Oidc, OidcConfig
from aml_access_console.web.resources import CatalogUnavailable, Tree, TreeCache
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
def setup(store, seed, keypair, identities):
    content = policy.from_seed(seed)
    store.add_version(content, "seed", "version 1", None)
    store.add_version(content.with_role_sources(policy.default_role_sources(content.roles)), "seed", "sources", 1)
    store.add_snapshot({**content.roles, "analyst": ["analyst1@aml.local", "analyst3@aml.local"]}, [],
                       {"analyst": {"added": ["analyst3@aml.local"], "removed": []}}, identities)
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
    assert "grp_analyst" in users and "analyst1@aml.local" in users and "Sync now" in users   # the Keycloak maps
    policies = client.get("/ui/policies?q=svc-detect").text
    assert "<b>svc-detect</b>" in policies and "of " in policies and "<b>investigator</b>" not in policies
    history = client.get("/ui/history?a=1&b=2").text
    assert "v1 → v2" in history and "source of <b>analyst</b>" in history and "snapshot 1" in history


def test_an_old_failed_read_of_keycloak_is_not_shown_as_a_current_failure(setup):
    """After a restart the first read can fail while Keycloak starts: once a read works again the error is history."""
    import time

    client, kc, status, _ = setup
    sign_in(client, kc)
    status.errors_total, status.last_error = 1, "POST http://keycloak/token: connection refused"
    status.last_failure, status.last_success = time.time() - 120, time.time() - 5
    page = client.get("/ui").text
    assert "read fine since" in page and '<p class="no">1 failed read' not in page
    assert "entries still name a role" in page        # this setup serves a role-era version: step C flags it in red
    status.last_failure = time.time()            # failing now: the error is shown as such
    page = client.get("/ui").text
    assert '<p class="no">1 failed read(s). Last: POST http://keycloak/token: connection refused</p>' in page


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


@pytest.fixture
def reviewing(store, repo_seed, keypair, identities):
    """The pages with an access review whose readers come from a fake (the real Rego is tested in test_review.py)."""
    content = policy.from_seed(repo_seed)
    store.add_version(content, "seed", "version 1", None)
    store.add_snapshot({}, [], {}, identities)
    from cryptography.hazmat.primitives import serialization
    public = serialization.load_pem_public_key(keypair[1])
    kc = FakeKeycloak(keypair[0])
    readers = {"aml_ibm.silver.account_ext": {"analyst1@aml.local"}}   # table -> the e-mails OPA lets read it

    def review(data, items, asked):
        if readers.get("opa down"):
            raise OpaUnavailable("opa did not answer")
        return [set(readers.get(i.name, set())) for i in items]

    class Labels:  # Unity Catalog's tree as the lookup identity reads it: the review is complete
        down = False

        def tree(self):
            if self.down:
                raise CatalogUnavailable("unity catalog did not answer")
            return Tree([{"name": "aml_labels", "comment": "", "schemas": [
                {"name": "ibm", "comment": "", "tables": [{"name": "txn_label", "type": "", "format": ""}]}]}], 0.0)

    settings = UiSettings(oidc=Oidc(CONFIG, post_form=kc.post_form, signing_key=lambda token: public),
                          session_key="k" * 32, cookie_secure=False, ask_opa=lambda *a: True, review=review,
                          tree=TreeCache(Labels(), seconds=0))
    client = TestClient(create_app(store, keypair[0], "tok", ui=settings), base_url="https://testserver")
    return client, kc, readers, settings.tree.reader


def as_mlro(client, kc):
    kc.groups = ["grp_mlro"]
    kc.claims = {"email": "mlro1@aml.local", "preferred_username": "mlro1"}
    return sign_in(client, kc)[0]


def test_the_mlro_lands_on_the_access_review_and_sees_no_other_page(reviewing):
    client, kc, *_ = reviewing
    landed = as_mlro(client, kc)
    assert landed.headers["location"] == "/ui/review"
    page = client.get("/ui/review").text
    assert "aml_ibm.silver.account_ext" in page and "groups grp_analyst" in page and "sign" in page
    for other in ("/ui", "/ui/policies", "/ui/audit", "/ui/history", "/ui/draft", "/ui/check"):
        assert client.get(other).status_code == 403, other


def test_the_mlro_signs_what_was_shown_and_it_is_kept_as_a_review_event(reviewing, store):
    client, kc, readers, _ = reviewing
    as_mlro(client, kc)
    page = client.get("/ui/review").text
    csrf = re.search(r'name="csrf" value="([^"]+)"', page).group(1)
    sha = re.search(r'name="report_sha" value="([0-9a-f]{64})"', page).group(1)
    readers["aml_ibm.gold.alert_raw"] = {"svc-case@aml.local"}           # the rights change before the MLRO presses sign
    stale = client.post("/ui/review/sign", data={"csrf": csrf, "report_sha": sha, "note": "Q4"}, follow_redirects=False)
    assert stale.status_code == 409 and store.list_reviews() == []
    sha = re.search(r'name="report_sha" value="([0-9a-f]{64})"', client.get("/ui/review").text).group(1)
    signed = client.post("/ui/review/sign", data={"csrf": csrf, "report_sha": sha, "note": "checked with the owner"},
                         follow_redirects=False)
    assert signed.status_code == 303
    [event] = store.list_reviews()
    assert (event.actor, event.kind, event.version) == ("mlro1@aml.local", "review", 1)
    assert event.detail["report_sha256"] == sha and event.detail["summary"]["C3"]["via"] == ["group grp_analyst"]
    assert any(row[1] == "aml_ibm.silver.account_ext" for row in event.detail["rows"])   # what was certified
    page = client.get(signed.headers["location"]).text
    assert "up to date" in page and "Signed: report" in page
    assert "Signed: report" not in client.get("/ui/review?signed=deadbeef").text


def test_an_incomplete_review_cannot_be_signed(reviewing, store):
    client, kc, _, uc = reviewing
    uc.down = True     # Unity Catalog has never been read: the tables of aml_labels are a probe
    as_mlro(client, kc)
    page = client.get("/ui/review").text
    csrf = re.search(r'name="csrf" value="([^"]+)"', page).group(1)
    assert "Incomplete" in page
    sha = re.search(r'name="report_sha" value="([0-9a-f]{64})"', page).group(1)
    refused = client.post("/ui/review/sign", data={"csrf": csrf, "report_sha": sha}, follow_redirects=False)
    assert refused.status_code == 409 and store.list_reviews() == []


def test_an_admin_or_an_auditor_reads_the_review_but_cannot_sign(reviewing, store):
    client, kc, *_ = reviewing
    kc.groups = ["grp_admin", "grp_mlro"]
    sign_in(client, kc)
    page = client.get("/ui/review").text
    assert "Access review" in page and 'action="/ui/review/sign"' not in page
    csrf = re.search(r'name="csrf" value="([^"]+)"', client.get("/ui/draft").text)
    sha = "0" * 64
    assert client.post("/ui/review/sign", data={"csrf": csrf.group(1) if csrf else "", "report_sha": sha}).status_code == 403
    assert store.list_reviews() == []


def test_the_sign_off_is_above_the_tables_and_others_are_told_who_signs(reviewing):
    client, kc, *_ = reviewing
    as_mlro(client, kc)
    page = client.get("/ui/review").text
    assert page.index('action="/ui/review/sign"') < page.index("<table")
    kc.groups, kc.claims = ["grp_admin"], {"email": "admin1@aml.local", "preferred_username": "admin1"}
    sign_in(client, kc)
    page = client.get("/ui/review").text
    assert 'action="/ui/review/sign"' not in page and "sign in with an account of grp_mlro" in page


def test_the_review_downloads_as_csv(reviewing):
    client, kc, *_ = reviewing
    kc.groups = ["grp_auditor"]
    sign_in(client, kc)
    response = client.get("/ui/review.csv")
    assert response.status_code == 200 and response.headers["content-type"].startswith("text/csv")
    assert response.headers["content-disposition"].startswith('attachment; filename="access-review-v1-')
    assert response.text.splitlines()[0].startswith("level,table,columns,who,groups_and_roles,email")


def test_a_review_that_could_not_be_made_is_not_downloaded_as_a_csv(reviewing):
    client, kc, readers, _ = reviewing
    readers["opa down"] = True
    kc.groups = ["grp_auditor"]
    sign_in(client, kc)
    response = client.get("/ui/review.csv")
    assert response.status_code == 409 and "OPA could not be asked" in response.text


def test_the_policies_page_writes_the_users_and_groups_of_an_entry(setup, store):
    client, kc, *_ = setup
    data = store.live().content.to_data()
    data["grants"].append({"groups": ["grp_reporting"], "users": ["carol"], "catalogs": ["aml_ibm"], "schema": "gold",
                           "privileges": ["SELECT"]})
    data["denies"] = [{"name": "g", "users": ["*"], "except_groups": ["grp_reporting"], "catalogs": ["aml_ibm"],
                       "schema": "gold", "privileges": ["MODIFY"]}]
    store.add_version(policy.parse(data), "admin1@aml.local", "by group", store.live().version)
    sign_in(client, kc)
    page = client.get("/ui/policies?q=grp_reporting").text
    assert "user carol · group grp_reporting" in page and "except group grp_reporting" in page


FORMS = [("/ui/draft/open", "/ui/draft"), ("/ui/draft/restore", "/ui/draft"), ("/ui/draft/discard", "/ui/draft"),
         ("/ui/draft/apply", "/ui/draft"), ("/ui/draft/grants", "/ui/draft"), ("/ui/policies/save", "/ui/policies"),
         ("/ui/policies/convert", "/ui/policies"), ("/ui/sync", "/ui/users"), ("/ui/review/sign", "/ui/review")]
NOT_SENT = "was <b>not</b> carried out"


def end_session(monkeypatch, seconds=3600):
    """The clock of the pages moves on: the session of 15 minutes is over, its cookie is still in the browser."""
    import time
    from types import SimpleNamespace

    from aml_access_console.web import ui
    monkeypatch.setattr(ui, "time", SimpleNamespace(time=lambda: time.time() + seconds))


@pytest.mark.parametrize(("path", "page"), FORMS)
def test_a_form_sent_after_the_session_ended_comes_back_to_its_page(setup, monkeypatch, path, page):
    """The sign-in returns with a GET: sent back to a form's own address it would answer 405 Method Not Allowed."""
    client, kc, *_ = setup
    sign_in(client, kc)
    with monkeypatch.context() as later:
        end_session(later)
        refused = client.post(path, data={"csrf": "x"}, follow_redirects=False)
    assert refused.status_code == 303 and refused.headers["location"] == f"/auth/login?next={page}"
    sign_in(client, kc, page)
    shown = client.get(page)
    assert shown.status_code == 200 and NOT_SENT in shown.text
    assert NOT_SENT not in client.get(page).text   # said once


def test_a_form_sent_without_a_session_leaves_no_cookie(setup):
    """Such as a POST from another site (SameSite=Lax holds the cookie back): a new cookie would replace the live session."""
    client, *_ = setup
    refused = client.post("/ui/draft/apply", data={"csrf": "x"}, follow_redirects=False)
    assert refused.status_code == 303 and "set-cookie" not in refused.headers


def test_the_notice_is_not_shown_long_after(setup, monkeypatch):
    client, kc, *_ = setup
    sign_in(client, kc)
    with monkeypatch.context() as earlier:
        end_session(earlier, 3600)
        client.post("/ui/draft/apply", data={"csrf": "x"}, follow_redirects=False)
    with monkeypatch.context() as much_later:     # the sign-in was left aside, and done an hour after
        end_session(much_later, 7200)
        kc.claims = {**(getattr(kc, "claims", None) or {}), "exp": 9999999999}
        sign_in(client, kc)
        page = client.get("/ui", follow_redirects=False)
        assert page.status_code == 200 and "<h1>Overview</h1>" in page.text and NOT_SENT not in page.text


def test_the_address_of_the_apply_form_opened_as_a_page_shows_the_draft(setup):
    client, kc, *_ = setup
    sign_in(client, kc)
    opened = client.get("/ui/draft/apply", follow_redirects=False)
    assert opened.status_code == 303 and opened.headers["location"] == "/ui/draft"
