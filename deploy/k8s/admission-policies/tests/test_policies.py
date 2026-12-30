"""The admission policies, tried on a real API server (etcd and kube-apiserver only: no node, no pod ever runs).

A policy with a mistake does not only let the wrong pod in: with failurePolicy Fail, an expression that breaks refuses every pod of the
namespace aml. KUBEBUILDER_ASSETS is the folder of etcd, kube-apiserver and kubectl (envtest of controller-tools, see deploy.yml).
"""
import json
import os
import socket
import subprocess
import time
from pathlib import Path

import pytest
import yaml

POLICIES = Path(__file__).resolve().parents[1]
ASSETS = Path(os.environ.get("KUBEBUILDER_ASSETS", "/nowhere"))
TOKEN = "only-for-this-test-server"
START_SECONDS = 60
DATAHUB = "datahub-auth-secrets"
DATAHUB_PODS = ("datahub-app-sa", "datahub-operator-sa")
OTHERS = ("default", "svc-pipeline", "airflow-scheduler", "minio-sa")
ACCOUNTS = (*DATAHUB_PODS, *OTHERS, "svc-metadata")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, url: str):
        self.command = [str(ASSETS / "kubectl"), "--server", url, "--token", TOKEN, "--insecure-skip-tls-verify", "--kubeconfig", "/dev/null"]

    def kubectl(self, *args: str, stdin: str = "") -> subprocess.CompletedProcess:
        return subprocess.run([*self.command, *args], input=stdin, capture_output=True, text=True)

    def must(self, *args: str, stdin: str = "") -> None:
        done = self.kubectl(*args, stdin=stdin)
        assert done.returncode == 0, done.stderr

    def create(self, pod: dict, namespace: str = "aml") -> str:
        """The refusal of the server, or an empty string when it takes the pod."""
        done = self.kubectl("create", "--dry-run=server", "-n", namespace, "-f", "-", stdin=json.dumps(pod))
        return done.stderr if done.returncode else ""


def wait(what: str, ready) -> None:
    end = time.monotonic() + START_SECONDS
    while not ready():
        assert time.monotonic() < end, f"not ready after {START_SECONDS} s: {what}"
        time.sleep(0.3)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    assert (ASSETS / "kube-apiserver").exists(), "set KUBEBUILDER_ASSETS to the folder of kube-apiserver, etcd and kubectl"
    tmp = tmp_path_factory.mktemp("api")
    client, peer, api = free_port(), free_port(), free_port()
    (tmp / "tokens.csv").write_text(f"{TOKEN},admin,admin,system:masters\n")
    subprocess.run(["openssl", "genrsa", "-out", tmp / "sa.key", "2048"], check=True, capture_output=True)
    etcd_url = f"http://127.0.0.1:{client}"
    commands = [
        [ASSETS / "etcd", "--data-dir", tmp / "etcd", "--listen-client-urls", etcd_url, "--advertise-client-urls", etcd_url,
         "--listen-peer-urls", f"http://127.0.0.1:{peer}", "--unsafe-no-fsync"],
        [ASSETS / "kube-apiserver", "--etcd-servers", etcd_url, "--secure-port", str(api), "--bind-address", "127.0.0.1",
         "--cert-dir", tmp / "certs", "--token-auth-file", tmp / "tokens.csv", "--authorization-mode", "RBAC",
         "--service-account-issuer", "https://test", "--service-account-key-file", tmp / "sa.key",
         "--service-account-signing-key-file", tmp / "sa.key", "--service-cluster-ip-range", "10.0.0.0/24"],
    ]
    with (tmp / "log").open("w") as log:
        running = [subprocess.Popen([str(part) for part in c], stdout=log, stderr=log) for c in commands]
        try:
            found = Server(f"https://127.0.0.1:{api}")
            wait("API server", lambda: found.kubectl("get", "--raw", "/readyz").returncode == 0)
            for namespace in ("aml", "elsewhere"):
                found.must("create", "namespace", namespace)
                for account in ACCOUNTS:
                    found.must("create", "serviceaccount", account, "-n", namespace)
            # not the kind SparkApplication: its CRD is not on this server, and the policy on it does not look at pods
            found.must("apply", "-f", str(POLICIES))
            # a new policy works after a moment: wait until each one that looks at pods refuses
            for secret in ("minio-root", DATAHUB):
                wait(f"policy on {secret}", lambda: found.create(pod("default", env(secret, "x"))))
            yield found
        finally:
            for process in reversed(running):
                process.terminate()
                process.wait(timeout=30)


def pod(account: str, spec: dict | None = None, init: bool = False) -> dict:
    extra = spec or {}
    plain = {"name": "main", "image": "x"}
    used = {**plain, "name": "used", **extra.get("container", {})}
    containers = {"containers": [plain], "initContainers": [used]} if init else {"containers": [plain, used]}
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p"},
            "spec": {"serviceAccountName": account, **containers, **extra.get("pod", {})}}


def env(secret: str, key: str) -> dict:
    return {"container": {"env": [{"name": "PLAIN", "value": "1"},
                                  {"name": "V", "valueFrom": {"secretKeyRef": {"name": secret, "key": key}}}]}}


def env_from(secret: str) -> dict:
    return {"container": {"envFrom": [{"configMapRef": {"name": "c"}}, {"secretRef": {"name": secret}}]}}


def volume(secret: str) -> dict:
    return {"pod": {"volumes": [{"name": "e", "emptyDir": {}}, {"name": "v", "secret": {"secretName": secret}}]}}


def projected(secret: str) -> dict:
    return {"pod": {"volumes": [{"name": "v", "projected": {"sources": [{"configMap": {"name": "c"}}, {"secret": {"name": secret}}]}}]}}


EVERY_WAY = {
    "system key": env(DATAHUB, "system_client_secret"), "signing key": env(DATAHUB, "token_service_signing_key"),
    "envFrom": env_from(DATAHUB), "volume": volume(DATAHUB), "projected volume": projected(DATAHUB),
}


@pytest.mark.parametrize("account", ACCOUNTS)
def test_a_pod_without_these_secrets_is_never_stopped(server, account):
    for spec in (None, env("other", "k"), env_from("other"), volume("other"), projected("other")):
        assert server.create(pod(account, spec)) == ""


@pytest.mark.parametrize("way", EVERY_WAY)
@pytest.mark.parametrize("account", DATAHUB_PODS)
def test_datahub_uses_its_own_keys_in_any_way(server, account, way):
    assert server.create(pod(account, EVERY_WAY[way])) == ""


@pytest.mark.parametrize("init", [False, True])
@pytest.mark.parametrize("way", EVERY_WAY)
@pytest.mark.parametrize("account", OTHERS)
def test_no_other_account_gets_a_key_of_datahub(server, account, way, init):
    assert DATAHUB in server.create(pod(account, EVERY_WAY[way], init))


def test_svc_metadata_gets_the_system_key_and_nothing_else(server):
    assert server.create(pod("svc-metadata", EVERY_WAY["system key"])) == ""
    for way in set(EVERY_WAY) - {"system key"}:
        assert DATAHUB in server.create(pod("svc-metadata", EVERY_WAY[way])), way


def test_the_rule_is_for_the_namespace_aml_only(server):
    assert server.create(pod("default", EVERY_WAY["system key"]), "elsewhere") == ""


def test_the_minio_and_unity_catalog_keys_belong_to_their_identity(server):
    """Test T25 of doc 06."""
    for secret in ("minio-users", "uc-clients"):
        assert server.create(pod("svc-pipeline", env(secret, "svc-pipeline"))) == ""
        assert secret in server.create(pod("svc-pipeline", env(secret, "svc-metadata")))
        assert secret in server.create(pod("svc-pipeline", env_from(secret)))
        assert secret in server.create(pod("svc-pipeline", volume(secret)))
    assert "minio-root" in server.create(pod("svc-pipeline", env("minio-root", "root-password")))
    assert server.create(pod("minio-sa", env("minio-root", "root-password"))) == ""


def test_every_policy_is_turned_on():
    docs = [d for f in POLICIES.glob("*.yaml") for d in yaml.safe_load_all(f.read_text()) if d]
    names = {d["metadata"]["name"] for d in docs if d["kind"] == "ValidatingAdmissionPolicy"}
    on = {d["spec"]["policyName"] for d in docs
          if d["kind"] == "ValidatingAdmissionPolicyBinding" and "Deny" in d["spec"]["validationActions"]}
    assert names == on
