"""The Ranger-like policy screens (web/policies.py): grouping, the form, the draft they write, and the pages."""

import importlib.util
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from starlette.datastructures import FormData

from aml_access_console import policy
from aml_access_console.app import create_app
from aml_access_console.policy import PolicyError
from aml_access_console.sync import SyncStatus
from aml_access_console.web import policies
from aml_access_console.web.oidc import Oidc
from aml_access_console.web.ui import UiSettings

_spec = importlib.util.spec_from_file_location("access_console_test_ui_p", Path(__file__).with_name("test_ui.py"))
_test_ui = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_test_ui)
ADMIN = "admin1@aml.local"


@pytest.fixture
def content(seed):
    return policy.from_seed(seed)


def labels_policy(content):
    return next(p for p in policies.catalog_policies(content) if p["catalogs"] == ["aml_labels"] and p["schema"] == "*")


def test_grants_of_one_resource_make_one_policy_with_allow_rows(content):
    found = labels_policy(content)
    assert {a["role"] for a in found["allows"]} >= {"svc-pipeline", "svc-mlops"}
    assert found["key"] == policies.policy_key("catalog", ["aml_labels"], "*")
    total = sum(len(p["allows"]) for p in policies.catalog_policies(content))
    assert total == len(content.grants)
    assert sum(len(p["allows"]) for p in policies.location_policies(content)) == len(content.location_grants)


def test_the_finder_matches_resources_roles_and_privileges(content):
    p = labels_policy(content)
    assert policies.matches(p, "LABELS") and policies.matches(p, "svc-mlops") and policies.matches(p, "select")
    assert not policies.matches(p, "aml_ibm")


def test_saving_a_policy_replaces_its_rows_and_nothing_else(content):
    p = labels_policy(content)
    form = {**p, "allows": [*({**a, "valid_from": "", "valid_until": ""} for a in p["allows"]),
                            {"role": "svc-eval", "privileges": ["SELECT"], "valid_from": "", "valid_until": "2027-01-31"}],
            "denies": []}
    changed = policies.replace(content, form)
    after = labels_policy(changed)
    assert {"role": "svc-eval", "catalogs": ["aml_labels"], "schema": "*", "privileges": ["SELECT"],
            "valid_until": "2027-01-31T00:00:00+07:00"} in after["allows"]
    others = [g for g in changed.to_data()["grants"] if g["catalogs"] != ["aml_labels"] or g["schema"] != "*"]
    assert others == [g for g in content.to_data()["grants"] if g["catalogs"] != ["aml_labels"] or g["schema"] != "*"]


def test_moving_a_policy_to_another_schema_moves_its_rows(content):
    p = labels_policy(content)
    moved = policies.replace(content, {**p, "schema": "ibm", "allows": [{**a, "valid_from": "", "valid_until": ""}
                                                                         for a in p["allows"]], "denies": []})
    assert policies.find(moved, "catalog", p["key"]) is None
    assert len(policies.find(moved, "catalog", policies.policy_key("catalog", ["aml_labels"], "ibm"))["allows"]) == \
        len(p["allows"])


def test_deleting_a_policy_removes_its_grants_and_denies(content):
    with_deny = policies.replace(content, {"kind": "catalog", "key": "", "catalogs": ["aml_ibm"], "schema": "gold",
                                           "allows": [], "denies": [{"roles": ["mlro"], "except_roles": [], "name": "",
                                                                     "why": "test", "privileges": ["MODIFY"]}]})
    target = policies.policy_key("catalog", ["aml_ibm"], "gold")
    p = policies.find(with_deny, "catalog", target)
    assert p["denies"][0]["name"] == "deny-aml-ibm-gold" and p["denies"][0]["catalogs"] == ["aml_ibm"]
    gone = policies.replace(with_deny, {**p, "allows": [], "denies": []}, delete=True)
    assert policies.find(gone, "catalog", target) is None and gone.denies == []


def test_a_policy_without_rows_or_resource_or_with_a_stale_key_is_refused(content):
    with pytest.raises(PolicyError, match="at least one Allow or Deny"):
        policies.replace(content, {"kind": "catalog", "key": "", "catalogs": ["aml_ibm"], "schema": "*",
                                   "allows": [], "denies": []})
    with pytest.raises(PolicyError, match="at least one catalog"):
        policies.replace(content, {"kind": "catalog", "key": "", "catalogs": [], "schema": "*",
                                   "allows": [{"role": "mlro", "privileges": ["SELECT"]}], "denies": []})
    with pytest.raises(PolicyError, match="stale"):
        policies.replace(content, {"kind": "catalog", "key": "000000000000", "catalogs": ["aml_ibm"], "schema": "*",
                                   "allows": [{"role": "mlro", "privileges": ["SELECT"]}], "denies": []})


def test_the_form_gives_rows_in_order_and_skips_the_empty_ones():
    form = FormData([("kind", "catalog"), ("catalogs", "aml_ibm"), ("catalogs_typed", "aml_shared"), ("schema", "gold"),
                     ("allow-0-role", "mlro"), ("allow-0-privileges", "SELECT"), ("allow-1-role", ""),
                     ("allow-2-role", "auditor"), ("allow-2-privileges", "SELECT"), ("allow-2-privileges", "BROWSE"),
                     ("deny-0-roles", "*"), ("deny-0-except_roles", "mlro"), ("deny-0-privileges", "MODIFY")])
    p = policies.policy_from_form(form)
    assert p["catalogs"] == ["aml_ibm", "aml_shared"] and p["schema"] == "gold"
    assert [(a["role"], a["privileges"]) for a in p["allows"]] == [("mlro", ["SELECT"]), ("auditor", ["SELECT", "BROWSE"])]
    assert p["denies"][0]["roles"] == ["*"] and p["denies"][0]["except_roles"] == ["mlro"]


@pytest.fixture
def app(store, seed, keypair, identities):
    content = policy.from_seed(seed)
    store.add_version(content, "seed", "version 1", None)
    store.add_version(content.with_role_sources(policy.default_role_sources(content.roles)), "seed", "sources", 1)
    store.add_snapshot(content.roles, [], {}, identities)
    from cryptography.hazmat.primitives import serialization
    public = serialization.load_pem_public_key(keypair[1])
    kc = _test_ui.FakeKeycloak(keypair[0])
    settings = UiSettings(oidc=Oidc(_test_ui.CONFIG, post_form=kc.post_form, signing_key=lambda token: public),
                          session_key="k" * 32, cookie_secure=False, ask_opa=lambda *a: True,
                          golden=lambda data: (41, []))
    client = TestClient(create_app(store, keypair[0], "tok", sync_status=SyncStatus(), ui=settings),
                        base_url="https://testserver")
    return client, kc


def as_form(fields: list[tuple[str, str]]) -> dict[str, list[str]]:
    """Repeated keys as the browser sends them (httpx takes a dict of lists)."""
    form: dict[str, list[str]] = {}
    for key, value in fields:
        form.setdefault(key, []).append(value)
    return form


def csrf_of(page: str) -> str:
    return re.search(r'name="csrf" value="([^"]+)"', page).group(1)


def labels_form(client, key):
    page = client.get(f"/ui/policies/edit?kind=catalog&key={key}").text
    return page, csrf_of(page)


def test_an_auditor_reads_the_policies_and_cannot_edit(app):
    client, kc = app
    kc.groups = ["grp_auditor"]
    _test_ui.sign_in(client, kc)
    page = client.get("/ui/policies").text
    assert "aml_labels" in page and "Add new policy" not in page and "/ui/policies/edit" not in page
    assert client.get("/ui/policies/edit?kind=catalog").status_code == 403
    assert client.post("/ui/policies/save", data={"csrf": "x"}, follow_redirects=False).status_code == 403


def test_an_admin_edits_a_policy_into_a_draft_then_reviews_and_applies_it(app, store, seed):
    client, kc = app
    _test_ui.sign_in(client, kc)
    key = policies.policy_key("catalog", ["aml_labels"], "*")
    page, csrf = labels_form(client, key)
    assert "Allow conditions" in page and "Deny conditions" in page
    rows = len(re.findall(r'name="allow-\d+-role"', page))
    p = labels_policy(policy.from_seed(seed))
    fields = [("csrf", csrf), ("kind", "catalog"), ("key", key), ("catalogs", "aml_labels"), ("schema", "*")]
    for i, a in enumerate(p["allows"]):
        fields += [(f"allow-{i}-role", a["role"])] + [(f"allow-{i}-privileges", pr) for pr in a["privileges"]]
    fields += [(f"allow-{len(p['allows'])}-users", "service-account-svc-eval"), (f"allow-{len(p['allows'])}-privileges", "SELECT")]
    saved = client.post("/ui/policies/save", data=as_form(fields), follow_redirects=False)
    assert saved.status_code == 303 and rows == len(p["allows"]) + policies.EMPTY_ROWS
    draft = store.get_draft(ADMIN)
    assert draft.based_on == 2 and store.live().version == 2
    listed = client.get("/ui/policies").text
    assert "changed in draft" in listed and "1 change," in listed and "Review &amp; Apply" in listed
    assert "1 change," in client.get("/ui").text  # the bar is on every page

    review = client.get("/ui/draft").text
    assert 'href="#apply"' in review and 'id="apply"' in review      # on this page the bar leads to the form, not to itself
    assert "user service-account-svc-eval (1 account(s)) gain SELECT on aml_labels" in review
    sha = re.search(r'name="draft_sha" value="([0-9a-f]+)"', review).group(1)
    applied = client.post("/ui/draft/apply", data={"csrf": csrf, "reason": "doc 06 P4: svc-eval reads the labels",
                                                   "confirm_labels": "true", "draft_sha": sha}, follow_redirects=False)
    assert applied.status_code == 303 and store.live().version == 3
    assert "Review &amp; Apply ›" not in client.get("/ui").text  # no draft, no bar


def test_a_new_policy_from_the_resources_page_is_prefilled_and_saved(app, store):
    client, kc = app
    _test_ui.sign_in(client, kc)
    page = client.get("/ui/policies/edit?kind=catalog&catalog=aml_ibm&schema=gold").text
    assert re.search(r"<option selected>aml_ibm</option>", page) and 'value="gold"' in page
    saved = client.post("/ui/policies/save", data=as_form([
        ("csrf", csrf_of(page)), ("kind", "catalog"), ("key", ""), ("catalogs", "aml_ibm"), ("schema", "gold"),
        ("deny-0-roles", "mlro"), ("deny-0-privileges", "MODIFY"), ("deny-0-why", "read only")]), follow_redirects=False)
    assert saved.status_code == 303
    deny = store.get_draft(ADMIN).content.to_data()["denies"][0]
    assert deny["roles"] == ["mlro"] and deny["catalogs"] == ["aml_ibm"] and deny["schema"] == "gold"


def test_more_rows_keeps_what_was_typed_and_a_wrong_form_says_what_to_fix(app, store):
    client, kc = app
    _test_ui.sign_in(client, kc)
    page = client.get("/ui/policies/edit?kind=catalog").text
    base = [("csrf", csrf_of(page)), ("kind", "catalog"), ("key", ""), ("catalogs", "aml_ibm"), ("schema", "gold"),
            ("allow-0-role", "mlro"), ("allow-0-privileges", "SELECT")]
    more = client.post("/ui/policies/save", data=as_form(base + [("action", "more"), ("extra", "2")]))
    assert more.status_code == 200 and len(re.findall(r'name="allow-\d+-role"', more.text)) == 4
    assert re.search(r"<option selected>mlro</option>", more.text) and store.get_draft(ADMIN) is None
    wrong = client.post("/ui/policies/save", data=as_form([*base[:5], ("allow-0-role", "mlro")]))  # no privilege
    assert wrong.status_code == 400 and "privileges" in wrong.text and store.get_draft(ADMIN) is None


def test_saving_needs_the_csrf_token(app, store):
    client, kc = app
    _test_ui.sign_in(client, kc)
    refused = client.post("/ui/policies/save", data={"csrf": "wrong", "kind": "catalog", "catalogs": "aml_ibm",
                                                     "allow-0-role": "mlro", "allow-0-privileges": "SELECT"},
                          follow_redirects=False)
    assert refused.status_code == 403 and store.get_draft(ADMIN) is None


def test_location_policies_have_their_own_tab_and_no_deny(app, store):
    client, kc = app
    _test_ui.sign_in(client, kc)
    page = client.get("/ui/policies?tab=location").text
    assert "s3://" in page and "<th style=\"width:28%\">Deny</th>" not in page
    form = client.get("/ui/policies/edit?kind=location").text
    assert "Locations (buckets)" in form and "Deny conditions" not in form


def test_a_privilege_that_a_deny_takes_back_is_named(seed):
    labels = {"catalogs": ["aml_labels"], "schema": "*"}
    fixed = seed["fixed_denies"]
    assert policies.overridden(labels, {"role": "svc-eval", "privileges": ["SELECT", "MODIFY"]}, fixed) == \
        {"MODIFY": "labels-write"}
    assert policies.overridden(labels, {"role": "svc-pipeline", "privileges": ["MODIFY"]}, fixed) == {}
    assert policies.overridden({"catalogs": ["aml_ibm"], "schema": "*"}, {"role": "analyst", "privileges": ["SELECT"]},
                               fixed) == {}  # bronze covers only one schema of aml_ibm
    assert policies.overridden({"catalogs": ["aml_ibm"], "schema": "gold"}, {"role": "investigator", "privileges": ["SELECT"]},
                               fixed) == {"SELECT": "investigator"}


# --- step B1 of doc 14 s16.7: entries that name Keycloak users or groups are shown, not yet edited

def _with_subjects(seed):
    data = policy.from_seed(seed).to_data()
    data["grants"].append({"groups": ["grp_reporting"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
    return policy.parse(data)


def test_the_finder_and_the_deny_marks_read_users_and_groups(seed):
    content = _with_subjects(seed)
    found = next(p for p in policies.catalog_policies(content) if p["catalogs"] == ["aml_ibm"] and p["schema"] == "gold")
    assert policies.matches(found, "grp_report")
    allow = {"users": ["carol", "dave"], "privileges": ["SELECT"]}
    one = {"name": "d", "users": ["carol"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["SELECT"]}
    both = {**one, "users": ["carol", "dave"]}
    place = {"catalogs": ["aml_ibm"], "schema": "gold"}
    assert policies.overridden(place, allow, [one]) == {}               # dave still reads: the row is not struck
    assert policies.overridden(place, allow, [both]) == {"SELECT": "d"}


def test_a_deny_on_some_tables_does_not_strike_the_privileges_of_another_resource():
    allow = {"role": "analyst", "privileges": ["SELECT"]}
    deny = {"name": "d", "roles": ["analyst"], "catalogs": ["aml_ibm"], "schema": "gold", "tables": ["alert"],
            "privileges": ["SELECT"]}
    assert policies.overridden({"catalogs": ["aml_ibm"], "schema": "gold"}, allow, [deny]) == {}
    assert policies.overridden({"catalogs": ["aml_ibm"], "schema": "gold", "tables": ["aml_case"]}, allow, [deny]) == {}
    assert policies.overridden({"catalogs": ["aml_ibm"], "schema": "gold", "tables": ["alert"]}, allow, [deny]) == \
        {"SELECT": "d"}



IDENTITIES = __import__("json").loads((Path(__file__).resolve().parents[2] / "deploy" / "helm" / "opa" / "tests" /
                                       "golden_identities.json").read_text())


def test_a_policy_with_groups_users_tables_and_columns_is_saved_through_the_form_and_kept(app, store):
    client, kc = app
    store.add_snapshot(store.latest_snapshot().membership, [], {}, IDENTITIES)
    _test_ui.sign_in(client, kc)
    page = client.get("/ui/policies/edit?kind=catalog&catalog=aml_ibm&schema=gold&table=alert").text
    assert "grp_analyst" in page and "service-account-svc-eval" in page and "Role (older form)" not in page
    fields = [("csrf", csrf_of(page)), ("kind", "catalog"), ("key", ""), ("catalogs", "aml_ibm"), ("schema", "gold"),
              ("tables_typed", "alert"), ("columns_typed", "score"),
              ("allow-0-groups", "grp_analyst"), ("allow-0-users", "validator1"), ("allow-0-privileges", "SELECT"),
              ("deny-0-users", "*"), ("deny-0-except_groups", "grp_analyst"), ("deny-0-privileges", "MODIFY")]
    assert client.post("/ui/policies/save", data=as_form(fields), follow_redirects=False).status_code == 303
    data = store.get_draft(ADMIN).content.to_data()
    grant = next(g for g in data["grants"] if g.get("groups"))
    assert grant == {"groups": ["grp_analyst"], "users": ["validator1"], "catalogs": ["aml_ibm"], "schema": "gold",
                     "tables": ["alert"], "columns": ["score"], "privileges": ["SELECT"]}
    deny = data["denies"][0]
    assert deny["users"] == ["*"] and deny["except_groups"] == ["grp_analyst"] and deny["tables"] == ["alert"]
    key = policies.policy_key("catalog", ["aml_ibm"], "gold", ["alert"], ["score"])
    again = client.get(f"/ui/policies/edit?kind=catalog&key={key}").text
    assert re.search(r"<option selected>grp_analyst</option>", again) and 'value="alert"' in again
    resave = [("csrf", csrf_of(again)), ("kind", "catalog"), ("key", key)] + fields[3:] + [("deny-0-name", deny["name"])]
    assert client.post("/ui/policies/save", data=as_form(resave), follow_redirects=False).status_code == 303
    assert store.get_draft(ADMIN).content.to_data() == data          # saved unchanged: nothing is lost


def test_the_move_to_users_and_groups_writes_a_draft_once(app, store):
    client, kc = app
    store.add_snapshot(store.latest_snapshot().membership, [], {}, IDENTITIES)
    _test_ui.sign_in(client, kc)
    page = client.get("/ui/policies").text
    assert "Write the draft with users and groups" in page
    moved = client.post("/ui/policies/convert", data={"csrf": csrf_of(page)}, follow_redirects=False)
    assert moved.status_code == 303 and moved.headers["location"] == "/ui/draft"
    data = store.get_draft(ADMIN).content.to_data()
    assert data["grants"] and all("role" not in g for g in data["grants"])
    again = client.post("/ui/policies/convert", data={"csrf": csrf_of(page)}, follow_redirects=False)
    assert "problem=draft" in again.headers["location"]
    review = client.get("/ui/draft").text
    assert "G3 self-grant" not in review and "golden" in review.lower()


def test_the_move_says_what_is_missing_in_keycloak(app, store):
    client, kc = app
    store.add_snapshot(store.latest_snapshot().membership, [], {}, {"users": {}, "groups": {}})
    _test_ui.sign_in(client, kc)
    page = client.get("/ui/policies").text
    moved = client.post("/ui/policies/convert", data={"csrf": csrf_of(page)}, follow_redirects=True)
    assert "cannot move" in moved.text and store.get_draft(ADMIN) is None


def test_a_row_with_a_role_and_users_is_refused_not_cut(app, store):
    client, kc = app
    _test_ui.sign_in(client, kc)
    page = client.get("/ui/policies/edit?kind=catalog").text
    fields = [("csrf", csrf_of(page)), ("kind", "catalog"), ("key", ""), ("catalogs", "aml_ibm"), ("schema", "gold"),
              ("allow-0-role", "analyst"), ("allow-0-users", "validator1"), ("allow-0-privileges", "SELECT")]
    refused = client.post("/ui/policies/save", data=as_form(fields), follow_redirects=False)
    assert refused.status_code == 400 and "either a role or users and groups" in refused.text
    half = [("csrf", csrf_of(page)), ("kind", "catalog"), ("key", ""), ("catalogs", "aml_ibm"), ("schema", "gold"),
            ("allow-0-privileges", "SELECT")]
    assert client.post("/ui/policies/save", data=as_form(half), follow_redirects=False).status_code == 400


def test_the_move_needs_an_admin_and_the_csrf_token(app, store):
    client, kc = app
    store.add_snapshot(store.latest_snapshot().membership, [], {}, IDENTITIES)
    _test_ui.sign_in(client, kc)
    assert client.post("/ui/policies/convert", data={"csrf": "wrong"}, follow_redirects=False).status_code == 403
    kc.groups = ["grp_auditor"]
    _test_ui.sign_in(client, kc)
    page = client.get("/ui/policies").text
    assert "Write the draft with users and groups" not in page
    assert client.post("/ui/policies/convert", data={"csrf": "x"}, follow_redirects=False).status_code == 403
    assert store.get_draft(ADMIN) is None
