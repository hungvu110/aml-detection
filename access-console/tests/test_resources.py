"""The Resources page (web/resources.py): the tree read from Unity Catalog as the lookup identity, who may do what, the page."""

import importlib.util
import json
import os
import re
import shutil
import urllib.parse
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from aml_access_console import policy
from aml_access_console.app import create_app
from aml_access_console.web import resources
from aml_access_console.web.oidc import Oidc
from aml_access_console.web.ui import UiSettings

REPO = Path(__file__).resolve().parents[2]
OPA_CHART = REPO / "deploy" / "helm" / "opa"
_spec = importlib.util.spec_from_file_location("access_console_test_ui_r", Path(__file__).with_name("test_ui.py"))
_test_ui = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_test_ui)


class FakeUnityCatalog:
    """Keycloak's token endpoint and the three list calls of UC, with catalogs that come in two pages."""

    def __init__(self):
        self.calls, self.down = [], False
        self.catalogs = [[{"name": "aml_labels"}, {"name": "aml_ibm", "comment": "IBM"}], [{"name": "aml_shared"}]]
        self.schemas = {"aml_ibm": [{"name": "gold"}, {"name": "bronze"}], "aml_labels": [{"name": "ibm"}], "aml_shared": []}
        self.tables = {("aml_ibm", "gold"): [{"name": "alert", "table_type": "EXTERNAL", "data_source_format": "DELTA",
                                                    "columns": [{"name": "score", "type_name": "DOUBLE", "position": 1},
                                                                {"name": "alert_id", "type_name": "STRING", "position": 0}]}],
                       ("aml_labels", "ibm"): [{"name": "txn_label"}]}

    def __call__(self, method, url, token=None, form=None, timeout=10):
        self.calls.append((method, url, token, form))
        if self.down:
            raise resources.CatalogUnavailable("unitycatalog did not answer")
        parts = urllib.parse.urlsplit(url)
        query = dict(urllib.parse.parse_qsl(parts.query))
        if url.endswith("/token"):
            return {"access_token": "kc-token"}
        if parts.path.endswith("/auth/tokens"):
            assert form["subject_token"] == "kc-token"
            return {"access_token": "uc-token"}
        assert token == "uc-token" and query["include_browse"] == "true"
        if parts.path.endswith("/catalogs"):
            page = int(query.get("page_token", "0"))
            return {"catalogs": self.catalogs[page], **({"next_page_token": "1"} if page == 0 else {})}
        if parts.path.endswith("/schemas"):
            return {"schemas": self.schemas[query["catalog_name"]]}
        return {"tables": self.tables.get((query["catalog_name"], query["schema_name"]), [])}


def reader(fake):
    return resources.UnityCatalogReader("http://uc:8080", "http://kc:8080/realms/aml/protocol/openid-connect/token",
                                        "access-console", "s" * 32, call=fake)


def test_the_tree_is_read_as_the_lookup_identity_with_every_page_and_include_browse():
    fake = FakeUnityCatalog()
    tree = reader(fake).tree()
    assert [c["name"] for c in tree.catalogs] == ["aml_ibm", "aml_labels", "aml_shared"]
    assert [s["name"] for s in tree.find("aml_ibm")["schemas"]] == ["bronze", "gold"]
    assert tree.find("aml_ibm", "gold", "alert") == {"name": "alert", "type": "EXTERNAL", "format": "DELTA", "columns": [
        {"name": "alert_id", "type": "STRING"}, {"name": "score", "type": "DOUBLE"}]}   # in the table's order
    assert tree.counts == {"catalogs": 3, "schemas": 3, "tables": 2}
    first = fake.calls[0]
    assert first[3]["grant_type"] == "client_credentials" and first[3]["client_id"] == "access-console"


def test_the_tree_is_kept_and_read_again_only_when_old_or_asked():
    fake = FakeUnityCatalog()
    cache = resources.TreeCache(reader(fake))
    cache.get({})
    calls = len(fake.calls)
    cache.get({})
    assert len(fake.calls) == calls
    cache.get({}, refresh=True)
    assert len(fake.calls) == 2 * calls


def test_when_unity_catalog_is_down_the_last_tree_or_the_names_of_the_policy_are_shown(seed):
    fake = FakeUnityCatalog()
    fake.down = True
    data = {**policy.from_seed(seed).bundle_data(), "fixed_denies": seed["fixed_denies"]}
    fallback = resources.TreeCache(reader(fake)).get(data)
    assert fallback.source == "policy" and "did not answer" in fallback.error
    assert "aml_labels" in [c["name"] for c in fallback.catalogs] and fallback.counts["tables"] == 0
    assert "uc-token" not in fallback.error and "s" * 32 not in fallback.error

    fake.down = False
    cache = resources.TreeCache(reader(fake))
    cache.get(data)
    fake.down = True
    kept = cache.get(data, refresh=True)
    assert kept.source == "unity-catalog" and kept.error and kept.counts["tables"] == 2


def test_the_finder_keeps_the_parents_of_what_matches():
    tree = reader(FakeUnityCatalog()).tree()
    found = resources.filter_tree(tree.catalogs, "LABEL")
    assert [c["name"] for c in found] == ["aml_labels"]
    only_table = resources.filter_tree(tree.catalogs, "alert")
    assert [(c["name"], [s["name"] for s in c["schemas"]]) for c in only_table] == [("aml_ibm", ["gold"])]


def test_the_policies_of_a_node_include_the_fixed_denies_of_git(seed):
    data = policy.from_seed(seed).bundle_data()
    covering = resources.covering(data, seed["fixed_denies"], "aml_labels", "ibm")
    assert {g["role"] for g in covering["grants"]} >= {"svc-pipeline", "analyst"}
    assert {d["name"] for d in covering["denies"] if d["fixed"]} >= {"labels-read", "labels-write", "investigator"}
    assert "bronze" not in {d["name"] for d in covering["denies"]}


def _opa():
    return os.environ.get("ACCESS_CONSOLE_TEST_OPA") or shutil.which("opa")


def _policy_dir(path: Path, seed: dict) -> Path:
    """What the chart mounts at /policy: uc.rego and bootstrap.json (the parts of data.json that stay in Git)."""
    path.mkdir(exist_ok=True)
    shutil.copyfile(OPA_CHART / "files" / "uc.rego", path / "uc.rego")
    git = json.loads((OPA_CHART / "files" / "data.json").read_text())   # the fixed denies of Git today, by user and group
    (path / "bootstrap.json").write_text(json.dumps({k: git[k] for k in policy.GIT_ONLY}))
    return path


@pytest.fixture
def matrix(tmp_path, seed):
    opa = _opa()
    if not opa:
        pytest.skip("no opa binary (ACCESS_CONSOLE_TEST_OPA)")
    return resources.OpaMatrix(opa, _policy_dir(tmp_path / "policy", seed))


MAPS = {"users": {"carol": "carol@aml.local", "admin1": "admin1@aml.local",
                  "service-account-svc-pipeline": "svc-pipeline@aml.local"},
        "groups": {"grp_reporting": ["carol"], "grp_admin": ["admin1"]}}


def test_the_real_rego_says_who_may_do_what_on_the_labels(matrix, repo_seed, identities):
    data = policy.from_seed(repo_seed).bundle_data(None, identities["users"], identities["groups"])
    result = resources.effective(matrix, data, {}, identities, "table", "aml_labels", "ibm", "txn_label")
    rights = {r["role"]: {p for p, ok in r["allowed"].items() if ok} for r in result.roles}
    assert rights["service-account-svc-pipeline"] == {"SELECT", "MODIFY"} and rights["service-account-svc-detect"] == set()
    assert rights["admin1"] == {"BROWSE"} and rights["analyst1"] == {"SELECT"}
    assert any(result.roles[0]["allowed"].values()) and not any(result.roles[-1]["allowed"].values())


def test_each_row_is_a_person_with_the_rights_of_their_group_grants(matrix, seed):
    data = policy.from_seed(seed).to_data()
    data["grants"].append({"groups": ["grp_reporting"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
    served = policy.parse(data).bundle_data(None, MAPS["users"], MAPS["groups"])
    result = resources.effective(matrix, served, seed["roles"], MAPS, "table", "aml_ibm", "gold", "alert")
    rows = {r["role"]: r for r in result.roles}
    assert rows["carol"]["allowed"]["SELECT"] and rows["carol"]["members"] == ["groups grp_reporting"]
    assert rows["admin1"]["members"] == ["groups grp_admin · roles admin"] and rows["admin1"]["email"] == "admin1@aml.local"
    assert rows["service-account-svc-pipeline"]["members"] == ["roles svc-pipeline"]


def test_a_schema_node_shows_what_its_tables_allow(matrix, repo_seed, identities):
    data = policy.from_seed(repo_seed).bundle_data(None, identities["users"], identities["groups"])
    rights = {r["role"]: r["allowed"] for r in
              resources.effective(matrix, data, {}, identities, "schema", "aml_ibm", "bronze").roles}
    assert rights["service-account-svc-pipeline"]["SELECT"] and rights["service-account-svc-pipeline"]["MODIFY"]
    assert not rights["analyst1"]["SELECT"]  # the fixed deny bronze


def test_without_opa_the_rights_say_so():
    result = resources.effective(None, {"roles": {}}, {}, {}, "catalog", "aml_ibm")
    assert result.error and result.roles == []


@pytest.fixture
def page(store, seed, keypair, tmp_path, identities):
    content = policy.from_seed(seed)
    store.add_version(content, "seed", "version 1", None)
    store.add_snapshot({}, [], {}, identities)
    from cryptography.hazmat.primitives import serialization
    public = serialization.load_pem_public_key(keypair[1])
    kc = _test_ui.FakeKeycloak(keypair[0])
    fake = FakeUnityCatalog()
    asked = []

    def matrix(data, people, level, catalog, schema="", table=""):
        asked.append((level, catalog, schema, table))
        return {"svc-pipeline@aml.local": {"SELECT", "MODIFY"}, "admin1@aml.local": {"BROWSE"}}

    settings = UiSettings(oidc=Oidc(_test_ui.CONFIG, post_form=kc.post_form, signing_key=lambda token: public),
                          session_key="k" * 32, cookie_secure=False, ask_opa=lambda *a: True,
                          tree=resources.TreeCache(reader(fake)), matrix=matrix,
                          policy_dir=_policy_dir(tmp_path / "policy", seed))
    client = TestClient(create_app(store, keypair[0], "tok", ui=settings), base_url="https://testserver")
    return client, kc, fake, asked


def test_an_auditor_sees_the_tree_and_who_may_do_what_on_a_table(page):
    client, kc, fake, asked = page
    kc.groups = ["grp_auditor"]
    _test_ui.sign_in(client, kc)
    home = client.get("/ui/resources")
    assert home.status_code == 200 and "aml_ibm" in home.text and "3 catalogs" in home.text
    node = client.get("/ui/resources?catalog=aml_labels&schema=ibm&table=txn_label")
    assert node.status_code == 200 and asked == [("table", "aml_labels", "ibm", "txn_label")]
    assert re.search(r"service-account-svc-pipeline</b>.*?✓.*?✓", node.text, re.S)
    assert "Add a policy on this" not in node.text and "/ui/policies/edit" not in node.text  # an auditor reads only


def test_the_fixed_denies_of_git_are_marked_on_a_node(page):
    client, kc, *_ = page
    _test_ui.sign_in(client, kc)
    node = client.get("/ui/resources?catalog=aml_labels&schema=ibm").text
    assert "labels-read" in node and "🔒 Git" in node and "Add a policy on this schema" in node
    assert "/ui/policies/edit?kind=catalog&key=" in node


def test_a_node_that_unity_catalog_does_not_know_is_marked(page):
    client, kc, *_ = page
    _test_ui.sign_in(client, kc)
    response = client.get("/ui/resources?catalog=aml_nowhere")
    assert response.status_code == 200 and "not in Unity Catalog" in response.text


def test_when_unity_catalog_is_down_the_page_says_so_and_shows_the_policy_names(page):
    client, kc, fake, _ = page
    fake.down = True
    _test_ui.sign_in(client, kc)
    response = client.get("/ui/resources?q=labels")
    assert "could not be read" in response.text and "aml_labels" in response.text



def test_a_table_node_lists_its_columns_and_the_policies_on_that_table(page, store):
    client, kc, *_ = page
    data = store.live().content.to_data()
    data["grants"] += [{"role": "analyst", "catalogs": ["aml_ibm"], "schema": "gold", "tables": ["alert"],
                        "columns": ["score"], "privileges": ["SELECT"]},
                       {"role": "analyst", "catalogs": ["aml_ibm"], "schema": "gold", "tables": ["aml_case"],
                        "privileges": ["SELECT"]}]
    store.add_version(policy.parse(data), "admin1@aml.local", "tables", store.live().version)
    _test_ui.sign_in(client, kc)
    node = client.get("/ui/resources?catalog=aml_ibm&schema=gold&table=alert").text
    assert "alert_id" in node and "DOUBLE" in node and "phase 6" in node
    assert "aml_ibm · gold · alert · columns score" in node and "aml_case" not in node


def test_coverage_follows_the_tables_of_an_entry():
    data = {"grants": [{"catalogs": ["c"], "schema": "s", "tables": ["t1"], "privileges": ["SELECT"]},
                       {"catalogs": ["c"], "schema": "s", "privileges": ["SELECT"]}], "denies": []}
    assert len(resources.covering(data, [], "c", "s", "t1")["grants"]) == 2
    assert len(resources.covering(data, [], "c", "s", "t2")["grants"]) == 1
    assert len(resources.covering(data, [], "c", "s")["grants"]) == 2
