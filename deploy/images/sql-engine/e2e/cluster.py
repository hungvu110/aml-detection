"""A small Kubernetes (kind) for the end-to-end test: the SQL engine runs in it as in the cluster, with the same chart, the same role and the same admission
policies. Keycloak, Unity Catalog, OPA and MinIO stay plain containers on the same Docker network."""
from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[4]
NAME, NAMESPACE = "sql-e2e", "aml"
SERVER = "app.kubernetes.io/name=sql-engine"


def run(*args: str, text: str | None = None, check: bool = True) -> str:
    done = subprocess.run(args, input=text, text=True, capture_output=True)
    if check and done.returncode:
        raise SystemExit(f"{' '.join(args)[:200]}: {done.stderr[-2000:]}")
    return done.stdout


def kubectl(*args: str, text: str | None = None, check: bool = True) -> str:
    return run("kubectl", "--context", f"kind-{NAME}", *args, text=text, check=check)


def create(network: str, image: str) -> None:
    subprocess.run(["kind", "delete", "cluster", "--name", NAME], capture_output=True)
    done = subprocess.run(["kind", "create", "cluster", "--name", NAME, "--wait", "180s"], env={**os.environ, "KIND_EXPERIMENTAL_DOCKER_NETWORK": network}, text=True, capture_output=True)
    if done.returncode:
        raise SystemExit(done.stderr[-3000:])
    run("kind", "load", "docker-image", image, "--name", NAME)
    # the addresses of the pods, from this machine: the test tries their ports as another pod of the cluster could
    node = address(f"{NAME}-control-plane", network)
    pods = kubectl("get", "node", "-o", "jsonpath={.items[0].spec.podCIDR}").strip()
    run("sudo", "ip", "route", "replace", pods, "via", node)


def address(container: str, network: str) -> str:
    return json.loads(run("docker", "inspect", container))[0]["NetworkSettings"]["Networks"][network]["IPAddress"]


def secret(name: str, values: dict[str, str]) -> None:
    kubectl("apply", "-f", "-", text=json.dumps({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": name, "namespace": NAMESPACE},
                                                "data": {k: base64.b64encode(v.encode()).decode() for k, v in values.items()}}))


def install(image: str, settings: dict[str, str]) -> None:
    for policy in sorted((REPO / "deploy/k8s/admission-policies").glob("*.yaml")):
        kubectl("apply", "-f", str(policy))
    kubectl("apply", "-n", NAMESPACE, "-f", "-", text=run("helm", "template", "job-identities", str(REPO / "deploy/helm/job-identities"), "-n", NAMESPACE))
    repository, tag = image.rsplit(":", 1)
    chosen = {"image.repository": repository, "image.tag": tag, "image.pullPolicy": "Never", **settings}
    manifests = run("helm", "template", "sql-engine", str(REPO / "deploy/helm/sql-engine"), "-n", NAMESPACE, *[a for k, v in chosen.items() for a in ("--set-string", f"{k}={v}")])
    kubectl("apply", "-n", NAMESPACE, "-f", "-", text=manifests)
    kubectl("rollout", "status", "-n", NAMESPACE, "deploy/sql-engine", "--timeout=180s")


def pods(selector: str) -> list[dict]:
    """The pods that are not on their way out."""
    found = json.loads(kubectl("get", "pods", "-n", NAMESPACE, "-l", selector, "-o", "json"))["items"]
    return [p for p in found if not p["metadata"].get("deletionTimestamp") and p["status"].get("phase") not in ("Succeeded", "Failed")]


def left_over() -> list[str]:
    """What the engine leaves in Kubernetes, the pods that ended included."""
    names = kubectl("get", "pods,configmaps", "-n", NAMESPACE, "-o", "name").split()
    return [n for n in names if "kyuubi-" in n or "spark-" in n or "podspec" in n]


def server() -> dict:
    return pods(SERVER)[0]


def driver() -> dict | None:
    return next(iter(pods("spark-role=driver")), None)


def listening(pod: dict) -> set[int]:
    """The TCP ports of a pod that are not only for itself."""
    found = set()
    table = kubectl("exec", "-n", NAMESPACE, pod["metadata"]["name"], "--", "sh", "-c", "cat /proc/net/tcp /proc/net/tcp6")
    for fields in (line.split() for line in table.splitlines()):
        if len(fields) > 3 and fields[3] == "0A":
            place, port = fields[1].split(":")
            own = place.endswith("7F") and (len(place) == 8 or place[16:24] == "FFFF0000") or place == "0" * 24 + "01000000"
            if not own:
                found.add(int(port, 16))
    return found


def memory(what: str) -> None:
    shown = []
    for name, selector in (("server", SERVER), ("driver", "spark-role=driver"), ("executor", "spark-role=executor")):
        for pod in pods(selector):
            read = kubectl("exec", "-n", NAMESPACE, pod["metadata"]["name"], "--", "sh", "-c", "cd /sys/fs/cgroup; echo used $(cat memory.current); cat memory.stat", check=False)
            size = {k: int(v) // 2**20 for k, v in (line.split() for line in read.splitlines() if len(line.split()) == 2)}
            limit = pod["spec"]["containers"][0]["resources"].get("limits", {}).get("memory")
            # the kernel gives the memory of files back when a pod needs it; that of the programs (anon) it cannot
            shown.append(f"{name} {size.get('anon')} MiB of programs and {size.get('file')} of files, limit {limit}")
    print(f"      memory, {what}: " + ", ".join(shown), flush=True)


def threads(pod: dict) -> str:
    """What the threads of Kyuubi in a pod are doing now: Java writes it in the log of the pod when it gets the signal 3."""
    name = pod["metadata"]["name"]
    kubectl("exec", "-n", NAMESPACE, name, "--", "bash", "-c", 'for p in /proc/[0-9]*; do [ "$(cat $p/comm)" = java ] && kill -3 "${p#/proc/}"; done; sleep 2', check=False)
    dump = kubectl("logs", "-n", NAMESPACE, name, check=False).rpartition("Full thread dump")[2]
    return "\n\n".join(block for block in dump.split("\n\n") if "at org.apache.kyuubi." in block and "shaded.zookeeper.server" not in block)


def wait_for(what: str, check, seconds: float) -> bool:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if check():
            return True
        time.sleep(3)
    print(f"      still waiting for {what} after {seconds:.0f} s", flush=True)
    return False


def everything() -> dict[str, str]:
    """What others can read about the engine: the logs of its pods, their description, and the settings that Spark puts in ConfigMaps."""
    found = {}
    for pod in json.loads(kubectl("get", "pods", "-n", NAMESPACE, "-o", "json"))["items"]:
        name = pod["metadata"]["name"]
        found[f"the log of {name}"] = kubectl("logs", "-n", NAMESPACE, name, check=False) + kubectl("logs", "-n", NAMESPACE, name, "--previous", check=False)
        found[f"the pod {name}"] = json.dumps(pod)
        if pod["metadata"]["labels"].get("app.kubernetes.io/name") == "sql-engine":
            found["the files of the engine's start"] = kubectl("exec", "-n", NAMESPACE, name, "--", "sh", "-c", "cat /tmp/kyuubi-work/*/*.log* 2>/dev/null", check=False)
    found["the ConfigMaps"] = kubectl("get", "configmaps", "-n", NAMESPACE, "-o", "json")
    found["the events"] = kubectl("get", "events", "-n", NAMESPACE, "-o", "json")
    return found


def tokens(text: str) -> list[str]:
    """What looks like a token of Keycloak or Unity Catalog (a JWT)."""
    return re.findall(r"eyJ[\w-]{10,}\.eyJ[\w-]{10,}\.[\w-]{10,}", text)
