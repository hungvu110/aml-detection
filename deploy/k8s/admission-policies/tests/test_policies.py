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
HELM = Path(__file__).resolve().parents[3] / "helm"
ASSETS = Path(os.environ.get("KUBEBUILDER_ASSETS", "/nowhere"))
TOKEN = "only-for-this-test-server"
START_SECONDS = 60
DATAHUB = "datahub-auth-secrets"
DATABASE = "datahub-db"
DATAHUB_PODS = ("datahub-app-sa", "datahub-operator-sa")
OTHERS = ("default", "svc-pipeline", "airflow-scheduler", "minio-sa")
OPERATOR = "spark-operator:spark-operator-controller"      # it makes the drivers, from what a job identity submits
SPARK_LABEL = {"spark-app-selector": "spark-1"}
ACCOUNTS = (*DATAHUB_PODS, *OTHERS, "svc-metadata", "svc-eval", "datahub-postgres")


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
    name = account if ":" in account else f"aml:{account}"
    return ["--as", f"system:serviceaccount:{name}"] if account else []


def chart(name: str, *args: str) -> str:
    return subprocess.run(["helm", "template", "x", str(HELM / name), "-n", "aml", *args], capture_output=True, text=True, check=True).stdout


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
         "--service-account-signing-key-file", tmp / "sa.key", "--service-cluster-ip-range", "10.0.0.0/24",
         "--allow-privileged=true"],   # as on the cluster: the namespace refuses it, not the server
    ]
    with (tmp / "log").open("w") as log:
        running = [subprocess.Popen([str(part) for part in c], stdout=log, stderr=log) for c in commands]
        try:
            found = Server(f"https://127.0.0.1:{api}")
            wait("API server", lambda: found.kubectl("get", "--raw", "/readyz").returncode == 0)
            found.must("create", "namespace", "elsewhere")
            found.must("apply", "-f", "-", stdin=chart("platform-secrets", "-s", "templates/namespaces.yaml"))
            for namespace in ("aml", "elsewhere"):
                for account in ACCOUNTS:
                    found.must("create", "serviceaccount", account, "-n", namespace)
            # RBAC lets every account do everything here: what is refused is refused by a policy
            found.must("create", "clusterrolebinding", "all", "--clusterrole=cluster-admin", "--group=system:serviceaccounts")
            for account in ("svc-pipeline", "svc-eval"):
                found.must("create", "-n", "aml", "-f", "-", stdin=json.dumps(pod(account, name=f"running-{account}")))
            for name, labels in (("of-an-application", {}), ("of-a-job", SPARK_LABEL)):
                for kind in OBJECTS:
                    found.must("create", "-n", "aml", "-f", "-", stdin=json.dumps(thing(kind, name, labels)))
            # not the kind SparkApplication: its CRD is not on this server, and the policy on it does not look at pods
            found.must("apply", "-f", str(POLICIES))
            # a new policy works after a moment: wait until each one that looks at pods refuses
            for secret in ("minio-root", DATAHUB, DATABASE):
                wait(f"policy on {secret}", lambda: secret in found.create(pod("default", env(secret, "x"))))
            wait("policy on the pods of jobs", lambda: "its own ServiceAccount" in found.create(pod("default"), by="svc-pipeline"))
            wait("policy on the volumes", lambda: "no disk" in found.create(pod("svc-pipeline", DISK), by="svc-pipeline"))
            wait("policy on the objects", lambda: "spark-app-selector" in found.create(thing("ConfigMap", "new", {}), by="svc-pipeline"))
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


OBJECTS = {
    "ConfigMap": {"data": {"k": "v"}},
    "Service": {"spec": {"ports": [{"port": 80}]}},
    "PersistentVolumeClaim": {"spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}},
}


def thing(kind: str, name: str, labels: dict) -> dict:
    return {"apiVersion": "v1", "kind": kind, "metadata": {"name": name, "labels": labels}, **OBJECTS[kind]}


DISK = {"pod": {"volumes": [{"name": "logs", "persistentVolumeClaim": {"claimName": "airflow-logs"}}]}}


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


@pytest.mark.parametrize("by", ["svc-pipeline", OPERATOR])
def test_a_spark_pod_mounts_no_disk(server, by):
    """The disk of MinIO or of a database holds the data of every identity; a folder of the node holds all of them."""
    def refused(source: dict) -> str:
        return server.create(pod("svc-pipeline", {"pod": {"volumes": [{"name": "v", **source}]}}), by=by)

    for source in ({"emptyDir": {}}, {"configMap": {"name": "c"}}, {"secret": {"secretName": "s"}},
                   {"downwardAPI": {"items": [{"path": "p", "fieldRef": {"fieldPath": "metadata.name"}}]}}, {"projected": {"sources": [{"serviceAccountToken": {"path": "t"}}]}}):
        assert refused(source) == "", source
    claim = {"spec": OBJECTS["PersistentVolumeClaim"]["spec"]}
    for source in ({"persistentVolumeClaim": {"claimName": "export-0-minio-0"}}, {"ephemeral": {"volumeClaimTemplate": claim}},
                   {"csi": {"driver": "x"}}, {"nfs": {"server": "x", "path": "/"}}):
        assert "no disk" in refused(source), source
    assert refused({"hostPath": {"path": "/"}})


def test_other_pods_keep_their_disks(server):
    assert server.create(pod("svc-pipeline", DISK), by="airflow-scheduler") == ""
    assert server.create(pod("minio-sa", DISK)) == ""


def test_no_pod_of_aml_reaches_the_node(server):
    """Pod Security Standard `baseline`, a label of the namespace (deploy/helm/platform-secrets)."""
    for spec in ({"pod": {"volumes": [{"name": "v", "hostPath": {"path": "/"}}]}}, {"pod": {"hostPID": True}},
                 {"container": {"securityContext": {"privileged": True}}}):
        for by in ("", "svc-pipeline", OPERATOR, "airflow-scheduler"):
            refusal = server.create(pod("svc-pipeline", spec), by=by)
            assert "PodSecurity" in refusal or "no disk" in refusal, (spec, by, refusal)
        assert "PodSecurity" in server.create(pod("default", spec)), spec


@pytest.mark.parametrize("kind", OBJECTS)
def test_a_job_changes_only_the_objects_of_spark_jobs(server, kind):
    def ask(verb: str, name: str, by: str = "svc-pipeline") -> str:
        done = server.kubectl(*verb.split(), kind, name, "--dry-run=server", "-n", "aml", *asking(by), *(["a=b"] if verb == "label" else []))
        return done.stderr if done.returncode else ""

    def create(labels: dict) -> str:
        return server.create(thing(kind, "new", labels), by="svc-pipeline")

    assert create(SPARK_LABEL) == ""
    assert "spark-app-selector" in create({})
    for verb in ("delete", "label"):
        assert ask(verb, "of-a-job") == ""
        assert "spark-app-selector" in ask(verb, "of-an-application"), verb
        assert ask(verb, "of-an-application", by="airflow-scheduler") == ""
    steal = server.kubectl("label", kind, "of-an-application", "spark-app-selector=x", "--dry-run=server", "-n", "aml", *asking("svc-pipeline"))
    assert "spark-app-selector" in steal.stderr and steal.returncode


def test_a_driver_cleans_up_by_label_and_cannot_empty_the_namespace(server):
    """What Spark does at its end, as one request on the collection."""
    def delete(selector: str) -> subprocess.CompletedProcess:
        return server.kubectl("delete", "--raw", f"/api/v1/namespaces/aml/configmaps?dryRun=All{selector}", *asking("svc-pipeline"))

    assert delete("&labelSelector=spark-app-selector%3Dspark-1").returncode == 0
    everything = delete("")
    assert everything.returncode and "spark-app-selector" in everything.stderr


def test_the_role_of_a_driver_is_what_spark_needs():
    """Spark 3.5.2 creates its executors and one ConfigMap, and at the end deletes by label. It changes nothing but its pods."""
    [role] = [d for d in yaml.safe_load_all(chart("job-identities")) if d and d["kind"] == "Role" and d["metadata"]["name"] == "spark-driver"]
    verbs = {resource: set(rule["verbs"]) for rule in role["rules"] for resource in rule["resources"]}
    read_and_clean = {"get", "list", "watch", "delete", "deletecollection"}
    assert verbs == {"pods": read_and_clean | {"create", "update", "patch"}, "configmaps": read_and_clean | {"create"},
                     "services": read_and_clean, "persistentvolumeclaims": read_and_clean}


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
