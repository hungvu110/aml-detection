"""files/ensure_secrets.py (the Sync hook Job of the chart), against a Kubernetes API kept in memory, with the chart's own SPEC."""

import base64
import importlib.util
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

CHART = Path(__file__).resolve().parents[1]
SCRIPT = CHART / "files" / "ensure_secrets.py"


@pytest.fixture(scope="module")
def module():
    spec = importlib.util.spec_from_file_location("ensure_secrets", SCRIPT)
    loaded = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


@pytest.fixture(autouse=True)
def _fake_knows_the_module(module):
    FakeApi.module = module


@pytest.fixture(scope="module")
def chart_spec():
    values = yaml.safe_load((CHART / "values.yaml").read_text())
    return {"secrets": values["secrets"], "copies": values["copies"]}


class FakeApi:
    """The Secrets the chart makes (empty), and the calls of the Job."""

    module = None

    def __init__(self, spec, existing=None):
        self.store = {}
        for entry in spec["secrets"]:
            self.store.setdefault((entry["namespace"], entry["name"]), {})
        for copy in spec["copies"]:
            self.store.setdefault((copy["to"]["namespace"], copy["to"]["secret"]), {})
        for key, values in (existing or {}).items():
            self.store[key].update(values)
        self.patches = []
        self.last_applied = {}   # (namespace, name) -> the annotation

    def drop_last_applied_values(self, namespace, name):
        last = self.last_applied.get((namespace, name))
        if last and self.module.holds_values(last):
            del self.last_applied[(namespace, name)]
            return True
        return False

    def get(self, namespace, name):
        if (namespace, name) not in self.store:
            raise AssertionError(f"the chart does not make {namespace}/{name}")
        return dict(self.store[(namespace, name)])

    def patch(self, namespace, name, values):
        self.patches.append((namespace, name, sorted(values)))
        self.store[(namespace, name)].update(values)


def test_a_new_cluster_gets_every_key_and_a_second_run_changes_nothing(module, chart_spec):
    api = FakeApi(chart_spec)
    changed = module.ensure(api, chart_spec)
    for entry in chart_spec["secrets"]:
        assert set(api.store[(entry["namespace"], entry["name"])]) >= set(entry["keys"])
    for copy in chart_spec["copies"]:
        source = api.store[(copy["from"]["namespace"], copy["from"]["secret"])][copy["from"]["key"]]
        assert api.store[(copy["to"]["namespace"], copy["to"]["secret"])][copy["to"]["key"]] == source
    assert changed and len(api.patches) == len(changed) - sum(len(e["keys"]) for e in chart_spec["secrets"]) + \
        len(chart_spec["secrets"])
    api.patches.clear()
    assert module.ensure(api, chart_spec) == [] and api.patches == []


def test_a_key_that_exists_is_never_replaced(module, chart_spec):
    api = FakeApi(chart_spec, {("platform", "postgres-users"): {"airflow": "existing-value"},
                               ("aml", "unity-catalog-jwt-key"): {"private_key.pem": "existing-pem"}})
    module.ensure(api, chart_spec)
    assert api.store[("platform", "postgres-users")]["airflow"] == "existing-value"
    assert api.store[("aml", "unity-catalog-jwt-key")]["private_key.pem"] == "existing-pem"
    # the address of the Airflow database is built from the password that exists
    assert api.store[("aml", "airflow-metadata")]["connection"] == \
        "postgresql://airflow:existing-value@postgres.platform.svc.cluster.local:5432/airflow"


def test_each_generator_makes_what_its_reader_expects(module):
    read = lambda ref: "x"  # noqa: E731
    assert re.fullmatch(r"[A-Za-z0-9]{32}", module.generate("random", read))
    assert module.generate("fixed:minio-admin", read) == "minio-admin"
    assert len(base64.b64decode(module.generate("base64-32", read))) == 32
    fernet = module.generate("fernet", read)
    assert len(base64.urlsafe_b64decode(fernet)) == 32 and "+" not in fernet and "/" not in fernet
    pem = module.generate("rsa-2048", read)
    assert pem.startswith("-----BEGIN PRIVATE KEY-----")  # PKCS#8, as the key of the cluster
    from cryptography.hazmat.primitives import serialization
    assert serialization.load_pem_private_key(pem.encode(), password=None).key_size == 2048
    with pytest.raises(module.SpecError):
        module.generate("magic", read)


def test_a_copy_that_differs_is_set_again_from_its_source(module, chart_spec):
    api = FakeApi(chart_spec)
    module.ensure(api, chart_spec)
    api.store[("aml", "uc-clients")]["svc-detect"] = "stale"
    changed = module.ensure(api, chart_spec)
    assert changed == ["aml/uc-clients: svc-detect (copied from platform/keycloak-clients)"]
    assert api.store[("aml", "uc-clients")]["svc-detect"] == api.store[("platform", "keycloak-clients")]["CLIENT_SVC_DETECT"]


def test_a_missing_source_stops_with_its_name_and_no_value(module, capsys, monkeypatch):
    spec = {"secrets": [], "copies": [{"from": {"namespace": "platform", "secret": "keycloak-clients", "key": "CLIENT_X"},
                                       "to": {"namespace": "aml", "secret": "x", "key": "y"}}]}
    api = FakeApi({"secrets": [{"namespace": "platform", "name": "keycloak-clients", "keys": {}}], "copies": spec["copies"]})
    monkeypatch.setenv("SPEC", json.dumps(spec))
    assert module.main(api) == 1
    assert "platform/keycloak-clients has no key CLIENT_X" in capsys.readouterr().err


def test_nothing_secret_is_printed(module, chart_spec, capsys, monkeypatch):
    api = FakeApi(chart_spec)
    monkeypatch.setenv("SPEC", json.dumps(chart_spec))
    assert module.main(api) == 0
    out = capsys.readouterr().out
    values = [v for secret in api.store.values() for v in secret.values() if len(v) >= 16]
    assert values and not any(v in out for v in values)
    assert "platform/keycloak-clients: CLIENT_AIRFLOW (made)" in out


@pytest.fixture(scope="module")
def rendered():
    if not shutil.which("helm"):
        pytest.skip("no helm")
    done = subprocess.run(["helm", "template", "ps", str(CHART), "-n", "platform", "--set", "tools.tag=sha-test"],
                          capture_output=True, text=True, check=True)
    return [d for d in yaml.safe_load_all(done.stdout) if d]


def test_the_roles_let_the_job_get_and_patch_exactly_the_secrets_it_handles(chart_spec, rendered):
    touched = {(e["namespace"], e["name"]) for e in chart_spec["secrets"]}
    touched |= {(c["to"]["namespace"], c["to"]["secret"]) for c in chart_spec["copies"]}
    touched |= {(c["from"]["namespace"], c["from"]["secret"]) for c in chart_spec["copies"]}
    allowed = set()
    for doc in rendered:
        if doc["kind"] == "Role" and doc["metadata"]["name"] == "platform-secrets":
            rule, = doc["rules"]
            assert rule["verbs"] == ["get", "patch"] and rule["resources"] == ["secrets"]
            allowed |= {(doc["metadata"]["namespace"], name) for name in rule["resourceNames"]}
    assert allowed == touched
    assert not any(doc["kind"] in ("ClusterRole", "ClusterRoleBinding") for doc in rendered)


def test_every_secret_and_namespace_survives_the_deletion_of_the_application(rendered):
    kept = [doc for doc in rendered if doc["kind"] in ("Secret", "Namespace")]
    assert len([d for d in kept if d["kind"] == "Secret"]) == 23
    for doc in kept:
        assert doc["metadata"]["annotations"]["argocd.argoproj.io/sync-options"] == "Prune=false,Delete=false"
        assert "data" not in doc and "stringData" not in doc  # values never come from Git
    oidc = next(d for d in kept if d["metadata"]["name"] == "argocd-keycloak-oidc")
    assert oidc["metadata"]["labels"]["app.kubernetes.io/part-of"] == "argocd"


def test_without_an_image_tag_no_job_is_rendered():
    if not shutil.which("helm"):
        pytest.skip("no helm")
    done = subprocess.run(["helm", "template", "ps", str(CHART), "-n", "platform"], capture_output=True, text=True, check=True)
    assert "kind: Job" not in done.stdout and "kind: Secret" in done.stdout


def test_a_copy_of_the_values_kept_by_kubectl_apply_is_removed_and_the_values_stay(module, chart_spec):
    api = FakeApi(chart_spec, {("platform", "postgres-users"): {"airflow": "existing-value"}})
    api.last_applied[("platform", "postgres-users")] = json.dumps({"apiVersion": "v1", "kind": "Secret",
                                                                   "data": {"airflow": "ZXhpc3Rpbmc="}})
    api.last_applied[("aml", "minio-root")] = json.dumps({"apiVersion": "v1", "kind": "Secret", "metadata": {}})
    changed = module.ensure(api, chart_spec)
    assert "platform/postgres-users: removed the copy of its values kept in " \
           "kubectl.kubernetes.io/last-applied-configuration" in changed
    assert ("platform", "postgres-users") not in api.last_applied and ("aml", "minio-root") in api.last_applied
    assert api.store[("platform", "postgres-users")]["airflow"] == "existing-value"


def test_the_application_syncs_with_server_side_apply_and_ignores_the_data():
    app = yaml.safe_load((CHART.parents[1] / "argocd" / "apps" / "platform-secrets.yaml").read_text())
    options = app["spec"]["syncPolicy"]["syncOptions"]
    assert "ServerSideApply=true" in options and "RespectIgnoreDifferences=true" in options
    assert {"kind": "Secret", "jsonPointers": ["/data", "/stringData"]} in app["spec"]["ignoreDifferences"]
