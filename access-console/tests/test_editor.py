"""The editor (web/editor.py) through its pages: draft, add/edit/remove, checks, Apply, Conflict, Restore, metrics."""

import importlib.util
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from aml_access_console import bundle, policy
from aml_access_console.app import create_app
from aml_access_console.sync import SyncStatus
from aml_access_console.web.oidc import Oidc
from aml_access_console.web.ui import UiSettings

# The fake Keycloak and the sign-in of test_ui.py (pytest runs with --import-mode=importlib: a test module is not importable).
_spec = importlib.util.spec_from_file_location("access_console_test_ui", Path(__file__).with_name("test_ui.py"))
_test_ui = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_test_ui)
CONFIG, FakeKeycloak, sign_in = _test_ui.CONFIG, _test_ui.FakeKeycloak, _test_ui.sign_in

ADMIN = "admin1@aml.local"
LABELS_GRANT = {"users": "service-account-svc-eval", "catalogs": "aml_labels", "schema": "*", "privileges": "SELECT"}


@pytest.fixture
def golden():
    answers = {"wrong": []}

    def run(_data):
        return 38, list(answers["wrong"])
    run.answers = answers
    return run


@pytest.fixture
def app(store, seed, keypair, golden, identities):
    content = policy.from_seed(seed)
    store.add_version(content, "seed", "version 1", None)
    store.add_version(content.with_role_sources(policy.default_role_sources(content.roles)), "seed", "sources", 1)
    store.add_snapshot(content.roles, [], {}, identities)
    from cryptography.hazmat.primitives import serialization
    public = serialization.load_pem_public_key(keypair[1])
    kc = FakeKeycloak(keypair[0])
    settings = UiSettings(oidc=Oidc(CONFIG, post_form=kc.post_form, signing_key=lambda token: public),
                          session_key="k" * 32, cookie_secure=False, ask_opa=lambda *a: True, golden=golden)
    client = TestClient(create_app(store, keypair[0], "tok", sync_status=SyncStatus(), ui=settings),
                        base_url="https://testserver")
    return client, kc


def admin(app):
    client, kc = app
    sign_in(client, kc)
    page = client.get("/ui/draft").text  # the form "Start a draft" carries the CSRF token
    return client, re.search(r'name="csrf" value="([^"]+)"', page).group(1)


def post(client, path, csrf, **fields):
    if path == "/ui/draft/apply" and "draft_sha" not in fields:  # as the browser sends it: the draft that the page showed
        shown = re.search(r'name="draft_sha" value="([0-9a-f]+)"', client.get("/ui/draft").text)
        fields["draft_sha"] = shown.group(1) if shown else ""
    return client.post(path, data={"csrf": csrf, **fields}, follow_redirects=False)


def test_an_auditor_cannot_open_the_editor(app):
    client, kc = app
    kc.groups = ["grp_auditor"]
    sign_in(client, kc)
    assert client.get("/ui/draft").status_code == 403
    assert "Start a draft" not in client.get("/ui/policies").text
    assert client.post("/ui/draft/open", data={"csrf": "x"}, follow_redirects=False).status_code == 403


def test_every_post_of_the_editor_needs_the_csrf_token(app, store):
    client, csrf = admin(app)
    assert post(client, "/ui/draft/open", "wrong").status_code == 403
    assert store.get_draft(ADMIN) is None
    assert post(client, "/ui/draft/open", csrf).status_code == 303
    for path in ("/ui/draft/grants", "/ui/draft/apply", "/ui/draft/discard", "/ui/draft/restore"):
        assert post(client, path, "wrong", **LABELS_GRANT).status_code == 403, path
    assert store.get_draft(ADMIN) is not None


def test_the_first_real_change_goes_from_draft_to_a_version_that_opa_gets(app, store, keypair):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    assert post(client, "/ui/draft/grants", csrf, **LABELS_GRANT).status_code == 303
    page = client.get("/ui/draft").text
    assert "user service-account-svc-eval (1 account(s)) gain SELECT on aml_labels" in page and "G5" in page and "38/38 keep their answer" in page
    assert store.live().version == 2  # nothing applied yet: OPA still has v2

    refused = post(client, "/ui/draft/apply", csrf, reason="short")
    assert refused.status_code == 409 and "at least 10 characters" in refused.text
    refused = post(client, "/ui/draft/apply", csrf, reason="doc 06 P4: svc-eval reads the labels")
    assert refused.status_code == 409 and "G5" in refused.text

    applied = post(client, "/ui/draft/apply", csrf, reason="doc 06 P4: svc-eval reads the labels", confirm_labels="true")
    assert applied.status_code == 303 and applied.headers["location"] == "/ui/history?applied=3"
    live = store.live()
    assert live.version == 3 and live.created_by == ADMIN and live.based_on == 2
    assert {"users": ["service-account-svc-eval"], "catalogs": ["aml_labels"], "schema": "*", "privileges": ["SELECT"]} in \
        live.content.to_data()["grants"]
    assert store.get_draft(ADMIN) is None
    event = store.events[-1]
    assert event["kind"] == "apply" and event["sensitive"] and event["golden"] == "38/38"

    served = client.get("/bundles/aml-policy.tar.gz", headers={"Authorization": "Bearer tok"})
    assert served.headers["ETag"].startswith('"v3.m1-')
    metrics = client.get("/metrics").text
    assert "access_console_applies_total 1" in metrics and "access_console_sensitive_changes_total 1" in metrics
    assert "access_console_apply_refused_total 2" in metrics
    assert "v3" in client.get("/ui/history?applied=3").text


def test_apply_takes_only_the_draft_that_was_reviewed(app, store):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    post(client, "/ui/draft/grants", csrf, **LABELS_GRANT)
    reviewed = re.search(r'name="draft_sha" value="([0-9a-f]+)"', client.get("/ui/draft").text).group(1)
    post(client, "/ui/draft/grants", csrf, role="mlro", catalogs="aml_ibm", schema="gold", privileges="MODIFY")  # tab B
    refused = post(client, "/ui/draft/apply", csrf, reason="doc 06 P4: svc-eval reads the labels", confirm_labels="true",
                   draft_sha=reviewed)
    assert refused.status_code == 409 and "changed after this page was shown" in refused.text and store.live().version == 2


def test_an_admin_without_an_email_cannot_edit(app):
    client, kc = app
    kc.claims = {"email": ""}
    sign_in(client, kc)
    assert client.get("/ui/draft").status_code == 403


def test_an_admin_cannot_grant_their_own_role(app, store):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    post(client, "/ui/draft/grants", csrf, role="admin", catalogs="aml_ibm", schema="gold", privileges="SELECT")
    page = client.get("/ui/draft").text
    assert "G3 self-grant" in page and re.search(r"<button disabled>Apply", page)
    refused = post(client, "/ui/draft/apply", csrf, reason="I want to read gold myself")
    assert refused.status_code == 409 and store.live().version == 2


def test_a_golden_question_that_changes_blocks_apply(app, store, golden):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    post(client, "/ui/draft/grants", csrf, role="auditor", catalogs="aml_ibm", schema="gold", privileges="SELECT")
    golden.answers["wrong"] = ["auditor reads no gold"]
    refused = post(client, "/ui/draft/apply", csrf, reason="the auditor reads gold now")
    assert refused.status_code == 409 and "auditor reads no gold" in refused.text and store.live().version == 2


def test_removing_a_grant_of_a_machine_identity_needs_a_confirmation(app, store):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    draft = client.get("/ui/draft").text
    row = next(r for r in draft.split("<tr>") if "svc-eval" in r and "aml_shared" in r)
    target = re.search(r'name="replace" value="([0-9a-f]{12})"', row).group(1)
    assert post(client, "/ui/draft/grants", csrf, action="remove", replace=target).status_code == 303
    refused = post(client, "/ui/draft/apply", csrf, reason="svc-eval no longer reads aml_shared")
    assert refused.status_code == 409 and "G2" in refused.text
    done = post(client, "/ui/draft/apply", csrf, reason="svc-eval no longer reads aml_shared", confirm="true")
    assert done.status_code == 303 and store.live().version == 3


def test_an_entry_is_edited_in_place_and_a_stale_page_changes_nothing(app, store):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    before = store.get_draft(ADMIN).content.to_data()["grants"]
    from aml_access_console.web.views import entry_id
    target = entry_id(before[0])
    saved = post(client, "/ui/draft/grants", csrf, replace=target, role=before[0]["role"],
                 catalogs=",".join(before[0]["catalogs"]), schema=before[0]["schema"], privileges="BROWSE",
                 valid_until="2027-01-31")
    assert saved.status_code == 303
    after = store.get_draft(ADMIN).content.to_data()["grants"]
    assert len(after) == len(before) and after[0]["privileges"] == ["BROWSE"]
    assert after[0]["valid_until"] == "2027-01-31T00:00:00+07:00"
    stale = post(client, "/ui/draft/grants", csrf, action="remove", replace=target)
    assert stale.status_code == 400 and "stale" in stale.text


def test_a_wrong_entry_is_refused_with_what_to_fix(app, store):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    refused = post(client, "/ui/draft/grants", csrf, role="analyst", catalogs="aml_ibm", schema="gold")
    assert refused.status_code == 400 and "privileges" in refused.text and "pydantic.dev" not in refused.text
    refused = post(client, "/ui/draft/grants", csrf, role="analyst", catalogs="aml_ibm", schema="gold",
                   privileges="SELECT", valid_from="2027-02-01", valid_until="2027-01-01")
    assert refused.status_code == 400 and "valid_from must be before valid_until" in refused.text


def test_a_second_apply_based_on_an_old_version_is_a_conflict(app, store):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    post(client, "/ui/draft/grants", csrf, **LABELS_GRANT)
    store.add_version(store.live().content, "admin2@aml.local", "another change", 2)
    assert "Apply will be refused" in client.get("/ui/draft").text
    refused = post(client, "/ui/draft/apply", csrf, reason="doc 06 P4: svc-eval reads the labels", confirm_labels="true")
    assert refused.status_code == 409 and "applied by admin2@aml.local" in refused.text
    assert store.live().version == 3 and store.live().created_by == "admin2@aml.local"


def test_restore_puts_an_old_version_into_a_draft_with_the_live_members_and_sources(app, store):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    post(client, "/ui/draft/grants", csrf, **LABELS_GRANT)
    post(client, "/ui/draft/apply", csrf, reason="doc 06 P4: svc-eval reads the labels", confirm_labels="true")
    assert "Restore into a draft" in client.get("/ui/history").text
    assert post(client, "/ui/draft/restore", csrf, version="2").status_code == 303
    draft = store.get_draft(ADMIN)
    assert draft.based_on == 3
    assert draft.content.to_data()["grants"] == store.get_version(2).content.to_data()["grants"]
    assert draft.content.role_sources == store.live().content.role_sources
    assert "svc-eval gain" not in client.get("/ui/draft").text and "svc-eval lose" in client.get("/ui/draft").text


def test_discard_drops_the_draft(app, store):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    assert post(client, "/ui/draft/discard", csrf).status_code == 303 and store.get_draft(ADMIN) is None


def test_a_deny_is_added_from_the_form(app, store):
    client, csrf = admin(app)
    post(client, "/ui/draft/open", csrf)
    saved = client.post("/ui/draft/denies", data={"csrf": csrf, "name": "no-gold-for-mlro", "why": "test",
                                                  "roles": ["mlro"], "catalogs": "aml_ibm", "schema": "gold",
                                                  "privileges": ["*"]}, follow_redirects=False)
    assert saved.status_code == 303
    deny = store.get_draft(ADMIN).content.to_data()["denies"][0]
    assert deny["roles"] == ["mlro"] and deny["privileges"] == ["*"] and deny["except_roles"] == []
    assert "+ deny no-gold-for-mlro" in client.get("/ui/draft").text


def test_the_metrics_count_dated_grants_that_end_soon_or_have_ended(store, seed, keypair):
    now = datetime.now(timezone.utc)
    data = policy.from_seed(seed).to_data()
    data["grants"] += [
        {"role": "analyst", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["MODIFY"],
         "valid_until": (now + timedelta(days=3)).isoformat()},
        {"role": "analyst", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["MODIFY"],
         "valid_until": (now - timedelta(days=1)).isoformat()},
    ]
    store.add_version(policy.parse(data), "seed", "v1", None)
    client = TestClient(create_app(store, keypair[0], "tok"))
    client.get("/readyz")
    text = client.get("/metrics").text
    assert "access_console_grants_ending_soon 1" in text and "access_console_grants_ended 1" in text
    assert bundle.revision(1) == "v1"


def test_the_advanced_form_keeps_group_names_with_spaces_and_drops_an_older_role_once_people_are_named():
    from aml_access_console.web.editor import entry_from_form
    entry = entry_from_form("grants", {"groups": "AML analysts, grp_x", "users": "carol", "role": "analyst",
                                       "catalogs": "aml_ibm", "schema": "gold", "privileges": ["SELECT"]})
    assert entry["groups"] == ["AML analysts", "grp_x"] and entry["users"] == ["carol"] and "role" not in entry
    deny = entry_from_form("denies", {"name": "d", "groups": "AML analysts", "roles": ["analyst"], "catalogs": "aml_ibm",
                                      "schema": "gold", "tables": "alert", "columns": "score", "privileges": ["SELECT"]})
    assert deny["groups"] == ["AML analysts"] and "roles" not in deny and deny["columns"] == ["score"]
