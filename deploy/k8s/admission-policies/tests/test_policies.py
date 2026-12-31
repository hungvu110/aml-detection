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
DATABASE = "datahub-db"
SQL_ENGINE = ("sql-engine-internal", "sql-engine-oidc")
DATAHUB_PODS = ("datahub-app-sa", "datahub-operator-sa")
OTHERS = ("default", "svc-pipeline", "airflow-scheduler", "minio-sa")
ACCOUNTS = (*DATAHUB_PODS, *OTHERS, "svc-metadata", "svc-eval", "svc-sql", "datahub-postgres")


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

    def create(self, pod: dict, namespace: str = "aml", by: str = "") -> str:
        """The refusal of the server, or an empty string when it takes the pod. `by`: the ServiceAccount of aml that asks."""
        done = self.kubectl("create", "--dry-run=server", "-n", namespace, "-f", "-", *asking(by), stdin=json.dumps(pod))
        return done.stderr if done.returncode else ""

    def change_image(self, name: str, by: str) -> str:
        done = self.kubectl("set", "image", f"pod/{name}", "main=other", "--dry-run=server", "-n", "aml", *asking(by))
        return done.stderr if done.returncode else ""


def asking(account: str) -> list[str]:
    return ["--as", f"system:serviceaccount:aml:{account}"] if account else []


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
            # RBAC lets every account do everything here: what is refused is refused by a policy
            found.must("create", "clusterrolebinding", "all", "--clusterrole=cluster-admin", "--group=system:serviceaccounts")
            for account in ("svc-pipeline", "svc-eval"):
                found.must("create", "-n", "aml", "-f", "-", stdin=json.dumps(pod(account, name=f"running-{account}")))
            # not the kind SparkApplication: its CRD is not on this server, and the policy on it does not look at pods
            found.must("apply", "-f", str(POLICIES))
            # a new policy works after a moment: wait until each one that looks at pods refuses
            for secret in ("minio-root", DATAHUB, DATABASE, SQL_ENGINE[0]):
                wait(f"policy on {secret}", lambda: secret in found.create(pod("default", env(secret, "x"))))
            wait("policy on the pods of jobs", lambda: "its own ServiceAccount" in found.create(pod("default"), by="svc-pipeline"))
            yield found
        finally:
            for process in reversed(running):
                process.terminate()
                process.wait(timeout=30)


def pod(account: str, spec: dict | None = None, init: bool = False, name: str = "p") -> dict:
    extra = spec or {}
    plain = {"name": "main", "image": "x"}
    used = {**plain, "name": "used", **extra.get("container", {})}
    containers = {"containers": [plain], "initContainers": [used]} if init else {"containers": [plain, used]}
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name},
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
EVERY_WAY_DATABASE = {
    "env": env(DATABASE, "password"), "envFrom": env_from(DATABASE), "volume": volume(DATABASE), "projected volume": projected(DATABASE),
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


@pytest.mark.parametrize("way", EVERY_WAY_DATABASE)
def test_only_datahub_and_its_database_get_the_password_of_the_database(server, way):
    for account in ACCOUNTS:
        refused = server.create(pod(account, EVERY_WAY_DATABASE[way]))
        if account in (*DATAHUB_PODS, "datahub-postgres"):
            assert refused == "", account
        else:
            assert DATABASE in refused, account


def test_the_database_of_datahub_does_not_get_its_other_keys(server):
    assert DATAHUB in server.create(pod("datahub-postgres", EVERY_WAY["system key"]))


@pytest.mark.parametrize("secret", SQL_ENGINE)
@pytest.mark.parametrize("way", [lambda s: env(s, "seal"), env_from, volume, projected], ids=["env", "envFrom", "volume", "projected"])
def test_only_the_sql_engine_gets_its_keys(server, way, secret):
    for account in ACCOUNTS:
        refused = server.create(pod(account, way(secret)))
        assert refused == "" if account == "svc-sql" else "for the SQL engine only" in refused, account
    assert "for the SQL engine only" in server.create(pod("svc-pipeline", way(secret), init=True))


def test_a_job_makes_and_changes_only_pods_of_its_own_account(server):
    """A pod of another account would get the MinIO key of that account, which minio-secrets then finds right."""
    own = env("minio-users", "svc-pipeline")
    assert server.create(pod("svc-pipeline", own), by="svc-pipeline") == ""
    assert server.change_image("running-svc-pipeline", by="svc-pipeline") == ""
    for account in set(ACCOUNTS) - {"svc-pipeline"}:
        assert "its own ServiceAccount" in server.create(pod(account), by="svc-pipeline"), account
    without = pod("default")
    del without["spec"]["serviceAccountName"]
    assert "its own ServiceAccount" in server.create(without, by="svc-pipeline")
    assert "its own ServiceAccount" in server.change_image("running-svc-eval", by="svc-pipeline")


def test_airflow_still_starts_the_task_pod_of_every_identity(server):
    for account in ("svc-pipeline", "svc-eval", "svc-metadata"):
        assert server.create(pod(account, env("uc-clients", account)), by="airflow-scheduler") == ""
    assert server.change_image("running-svc-eval", by="airflow-scheduler") == ""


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
