"""What the values of deploy/values/datahub must still do after an upgrade of the chart: it drops or renames settings without an error."""

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[4]
GMS, FRONTEND = "datahub-datahub-gms", "datahub-datahub-frontend"
SETUP = ("datahub-system-update", "datahub-system-update-nonblk")


def render() -> str:
    if not shutil.which("helm"):
        pytest.skip("no helm")
    command = ["helm", "template", "datahub", str(ROOT / "deploy/helm/datahub"), "-n", "aml",
               "-f", str(ROOT / "deploy/values/datahub/values.yaml")]
    return subprocess.run(command, capture_output=True, text=True, check=True).stdout


@pytest.fixture(scope="module")
def docs() -> dict[tuple[str, str], dict]:
    return {(d["kind"], d["metadata"]["name"]): d for d in yaml.safe_load_all(render()) if d}


def env(docs, name: str) -> dict:
    kind = "Job" if name in SETUP else "Deployment"
    [container] = docs[(kind, name)]["spec"]["template"]["spec"]["containers"]
    return {e["name"]: e.get("value", e.get("valueFrom")) for e in container["env"]}


@pytest.mark.parametrize("name", [GMS, *SETUP])
def test_secrets_in_the_database_are_encrypted_with_our_key(docs, name):
    """Without this variable DataHub falls back to a key written in its public source, and says nothing."""
    assert env(docs, name)["SECRET_SERVICE_ENCRYPTION_KEY"] == {
        "secretKeyRef": {"name": "datahub-encryption-secrets", "key": "encryption_key_secret"}}


def test_the_only_way_in_is_keycloak_and_only_for_four_groups(docs):
    """Doc 06 s6.3, test G14. The groups are checked in the sign-in through Keycloak only, so the other ways in must be off."""
    frontend = env(docs, FRONTEND)
    assert frontend["AUTH_OIDC_ENABLED"] == "true"
    assert set(frontend["AUTH_OIDC_REQUIRED_GROUPS"].split(",")) == {"grp_admin", "grp_analyst", "grp_mlro", "grp_auditor"}
    assert frontend["AUTH_JAAS_ENABLED"] == frontend["AUTH_NATIVE_ENABLED"] == "false"
    assert "GUEST_AUTHENTICATION_ENABLED" not in frontend
    assert frontend["METADATA_SERVICE_AUTH_ENABLED"] == env(docs, GMS)["METADATA_SERVICE_AUTH_ENABLED"] == "true"


@pytest.mark.parametrize("name", [GMS, FRONTEND, *SETUP])
def test_messages_go_through_postgresql(docs, name):
    assert env(docs, name)["DATAHUB_MESSAGING_TRANSPORT"] == "pgqueue"


def test_only_the_frontend_is_reachable_from_outside(docs):
    assert {d["spec"].get("type", "ClusterIP") for (kind, _), d in docs.items() if kind == "Service"} == {"ClusterIP"}
    [ingress] = [d for (kind, _), d in docs.items() if kind == "Ingress"]
    assert {p["backend"]["service"]["name"] for r in ingress["spec"]["rules"] for p in r["http"]["paths"]} == {FRONTEND}


def test_no_secret_is_made_while_rendering_and_two_renders_are_the_same(docs):
    assert not [name for kind, name in docs if kind == "Secret"]
    assert render() == render()


def test_no_address_of_the_chart_authors_reaches_a_pod(docs):
    assert not docs[("Deployment", GMS)]["spec"]["template"]["spec"].get("hostAliases")


BOTH = {GMS: "datahub-app-sa", **dict.fromkeys(SETUP, "datahub-operator-sa")}


@pytest.mark.parametrize("secret, expected", [
    ("datahub-auth-secrets", {**BOTH, FRONTEND: "datahub-app-sa"}), ("datahub-db", {**BOTH, "datahub-postgres": "datahub-postgres"})])
def test_the_pods_that_use_the_keys_run_under_the_accounts_the_admission_policy_knows(docs, secret, expected):
    """deploy/k8s/admission-policies/datahub-key.yaml refuses every other account: after a rename DataHub would not start."""
    store = subprocess.run(["helm", "template", "datahub-store", str(ROOT / "deploy/helm/datahub-store"), "-n", "aml"],
                           capture_output=True, text=True, check=True).stdout
    accounts = {name for (kind, name) in docs if kind == "ServiceAccount"}
    found = {}
    for doc in [*docs.values(), *filter(None, yaml.safe_load_all(store))]:
        if doc["kind"] == "ServiceAccount":
            accounts.add(doc["metadata"]["name"])
        spec = doc.get("spec", {})
        template = spec.get("jobTemplate", {}).get("spec", spec).get("template", {})
        if secret in yaml.safe_dump(template):
            found[doc["metadata"]["name"]] = template["spec"].get("serviceAccountName")
    assert found == expected
    assert set(found.values()) <= accounts
