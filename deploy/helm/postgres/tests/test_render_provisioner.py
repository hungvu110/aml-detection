"""The provisioner Job is an Argo CD hook: a change that is only in a hook does not make the application OutOfSync, so it never runs.
The list must therefore be in an object that Argo CD compares (found on 30 Dec 2026: the client of DataHub was merged and not made)."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[4]
VALUES = ROOT / "deploy/values/postgres/values.yaml"


@pytest.fixture(scope="module")
def docs():
    if not shutil.which("helm"):
        pytest.skip("no helm")
    done = subprocess.run(["helm", "template", "postgres", str(ROOT / "deploy/helm/postgres"), "-n", "platform", "-f", str(VALUES)],
                          capture_output=True, text=True, check=True)
    return {(d["kind"], d["metadata"]["name"]): d for d in yaml.safe_load_all(done.stdout) if d}


def test_the_list_is_in_a_configmap_that_argo_cd_compares(docs):
    config = docs[("ConfigMap", "postgres-provisioner")]
    assert "argocd.argoproj.io/hook" not in (config["metadata"].get("annotations") or {})
    assert json.loads(config["data"]["provision.json"]) == yaml.safe_load(VALUES.read_text())["provision"]


def test_the_job_reads_that_list(docs):
    pod = docs[("Job", "postgres-provisioner")]["spec"]["template"]["spec"]
    [provision] = [e for c in [*pod.get("initContainers", []), *pod["containers"]] for e in c["env"] if e["name"] == "PROVISION"]
    assert provision["valueFrom"] == {"configMapKeyRef": {"name": "postgres-provisioner", "key": "provision.json"}}


def test_the_job_gets_every_file_of_the_chart_as_it_is(docs):
    """A schema that is not in the ConfigMap would be left out without an error: the script runs what it finds."""
    files = {f.name: f.read_text().strip() for f in (ROOT / "deploy/helm/postgres/files").iterdir() if f.suffix in (".sql", ".sh", ".py")}
    data = docs[("ConfigMap", "postgres-provisioner")]["data"]
    assert "aml_ops.model_gov.sql" in files and {name: data.get(name, "").strip() for name in files} == files


def test_no_login_is_on_both_sides_of_the_approval_of_a_model():
    """Document 07: the login says who the person is, so one that may build and validate would approve its own model."""
    for entry in yaml.safe_load(VALUES.read_text())["provision"]:
        roles = set(entry.get("memberOf", []))
        assert "role_validator" not in roles or not roles & {"role_developer", "role_mlops"}, entry["name"]
