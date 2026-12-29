"""The provisioner Job is an Argo CD hook: a change that is only in a hook does not make the application OutOfSync, so it never runs.
The list must therefore be in an object that Argo CD compares (found on 30 Dec 2026: the client of DataHub was merged and not made)."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[4]
VALUES = ROOT / "deploy/values/keycloak/values.yaml"


@pytest.fixture(scope="module")
def docs():
    if not shutil.which("helm"):
        pytest.skip("no helm")
    done = subprocess.run(["helm", "template", "keycloak", str(ROOT / "deploy/helm/keycloak"), "-n", "platform", "-f", str(VALUES)],
                          capture_output=True, text=True, check=True)
    return {(d["kind"], d["metadata"]["name"]): d for d in yaml.safe_load_all(done.stdout) if d}


def test_the_list_is_in_a_configmap_that_argo_cd_compares(docs):
    config = docs[("ConfigMap", "keycloak-provisioner")]
    assert "argocd.argoproj.io/hook" not in (config["metadata"].get("annotations") or {})
    assert json.loads(config["data"]["provision.json"]) == yaml.safe_load(VALUES.read_text())["provisionClients"]


def test_the_job_reads_that_list(docs):
    pod = docs[("Job", "keycloak-provisioner")]["spec"]["template"]["spec"]
    [provision] = [e for c in [*pod.get("initContainers", []), *pod["containers"]] for e in c["env"] if e["name"] == "PROVISION"]
    assert provision["valueFrom"] == {"configMapKeyRef": {"name": "keycloak-provisioner", "key": "provision.json"}}
