"""End-to-end check of phase 1 (doc 14 s14): a real OPA fed by the console answers every golden question as before.

  1. start `aml-access-console serve` with the seed data.json, as the chart does: it creates the tables and imports version 1
  2. OPA "before": uc.rego, authz.rego, the full data.json and the users and groups of the realm file (golden_identities.json),
     as OPA would hold them without the console
  3. OPA "after":  uc.rego, authz.rego, only bootstrap_admin, and files/bundle.yaml (the chart's config) pulling the bundle
  4. OPA "wrong key": the same, with a public key that did not sign the bundle: it must never activate it
  5. every question of tests/golden.json gets its expected answer from "before" and from "after". The console has no Keycloak
     here: its last snapshot holds the users and groups of the realm file, as if read before Keycloak went away (the sync
     then keeps it), and the bundle serves them (doc 14 s16.7)
  6. phase 4a: "after" sends its decisions to the console; a refused question is in decision_log, with its user, privilege,
     resource and bundle revision, within 15 s; and its status report reaches the console

Needs docker, the console installed (uv run --package aml-access-console) and PGHOST/PGPORT/PGUSER/PGPASSWORD/PGDATABASE of a
throwaway database. Run from the repo root: python access-console/e2e/opa_e2e.py
"""

from __future__ import annotations

import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

REPO = Path(__file__).resolve().parents[2]
CHART = REPO / "deploy" / "helm" / "opa"
OPA_IMAGE = "openpolicyagent/opa:1.23.2-static"
CONSOLE_PORT = 18080
OPA_PORTS = {"before": 18281, "after": 18282, "wrong-key": 18283}


def keypair() -> tuple[bytes, bytes]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    public = key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
    return private, public


def run(*args: str, **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(args, check=True, text=True, capture_output=True, **kwargs)


def http(url: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return response.status, json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as error:
        return error.code, {}
    except OSError:
        return 0, {}


def wait(what: str, check, seconds: float = 40) -> None:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if check():
            return
        time.sleep(1)
    raise SystemExit(f"timed out waiting for {what}")


def start_opa(name: str, workdir: Path, files: list[str], extra: list[str]) -> None:
    """docker create + cp + start: no bind mount, so it also works where /tmp is not shared with the Docker VM."""
    subprocess.run(["docker", "rm", "-f", f"opa-e2e-{name}"], capture_output=True)
    run("docker", "create", "--name", f"opa-e2e-{name}", "-p", f"{OPA_PORTS[name]}:8181",
        "--add-host", "host.docker.internal:host-gateway", OPA_IMAGE,
        "run", "--server", "--addr=0.0.0.0:8181", "--log-level=info",
        "--authentication=token", "--authorization=basic", *extra, *[f"/w/{f}" for f in files])
    run("docker", "cp", f"{workdir}/.", f"opa-e2e-{name}:/w")
    run("docker", "start", f"opa-e2e-{name}")


def resource(q: dict) -> dict:
    """The resource of a golden question, as Unity Catalog sends it (same mapping as tests/golden_test.rego)."""
    if q.get("metastore"):
        return {"id": "m", "type": "METASTORE", "name": "metastore", "parents": []}
    if q.get("external_location"):
        return {"id": "e", "type": "EXTERNAL_LOCATION", "name": q["external_location"], "parents": []}
    catalog = {"id": "c", "type": "CATALOG", "name": q["catalog"]}
    if "table" in q:
        return {"id": "t", "type": "TABLE", "name": q["table"],
                "parents": [{"id": "s", "type": "SCHEMA", "name": q["schema"]}, catalog]}
    if "schema" in q:
        return {"id": "s", "type": "SCHEMA", "name": q["schema"], "parents": [catalog]}
    return {**catalog, "parents": []}


def ask(port: int, q: dict) -> bool | None:
    body = {"input": {"principal": {"id": "u", "email": q["principal"]}, "privilege": q["privilege"], "resource": resource(q)}}
    status, answer = http(f"http://127.0.0.1:{port}/v1/data/aml/uc/decision", body)
    return answer.get("result", {}).get("allow") if status == 200 else None


def prepare(tmp: Path, seed: dict, public: bytes, token: str) -> None:
    """One folder per OPA, copied into its container."""
    for name in OPA_PORTS:
        work = tmp / name
        work.mkdir()
        for rego in ("uc.rego", "authz.rego"):
            (work / rego).write_text((CHART / "files" / rego).read_text())
    (tmp / "before" / "data.json").write_text(json.dumps(seed))
    known = json.loads((CHART / "tests" / "golden_identities.json").read_text())
    (tmp / "before" / "identities.json").write_text(json.dumps({"users": known["users"], "groups": known["groups"]}))
    for name, key in (("after", public), ("wrong-key", keypair()[1])):
        # what the chart's bootstrap.json holds: the parts of data.json that stay in Git
        (tmp / name / "boot.json").write_text(json.dumps({k: seed[k] for k in ("bootstrap_admin", "console_lookup", "fixed_denies")}))
        (tmp / name / "bundle.yaml").write_text((CHART / "files" / "bundle.yaml").read_text())
        (tmp / name / "public_key.pem").write_bytes(key)
        (tmp / name / "token").write_text(token)


def check(seed: dict, golden: list[dict]) -> list[str]:
    failures = []
    time.sleep(12)  # more than one polling period: the wrong-key OPA has tried and refused the bundle by now
    if http(f"http://127.0.0.1:{OPA_PORTS['wrong-key']}/health?bundles=true")[0] == 200:
        failures.append("OPA with the wrong public key activated the bundle")
    logs = subprocess.run(["docker", "logs", "opa-e2e-wrong-key"], capture_output=True, text=True)
    if "verification error" not in logs.stdout + logs.stderr:
        failures.append("OPA with the wrong public key did not report a signature error")
    for q in golden:
        for name in ("before", "after"):
            got = ask(OPA_PORTS[name], q)
            if got != q["allow"]:
                failures.append(f"{name}: {q['principal']} {q['privilege']} -> {got}, expected {q['allow']} ({q['why']})")
    # Without bundle data the wrong-key OPA must refuse what the bundle grants: it fails closed.
    sample = next(q for q in golden if q["allow"] and q["principal"] != seed["bootstrap_admin"])
    if ask(OPA_PORTS["wrong-key"], sample) is not False:
        failures.append("OPA with the wrong public key granted a right without bundle data")
    return failures


def decision_logged(q: dict, asked_at: float) -> list[str]:
    """The refused golden question `q`, asked of "after", must be in the console's database within 15 s (doc 14 s14)."""
    import psycopg  # the console's own driver; PG* variables name the throwaway database

    row = None
    deadline = asked_at + 15
    while time.time() < deadline and row is None:
        with psycopg.connect() as conn:
            row = conn.execute("SELECT privilege, resource_name, revision, allowed FROM decision_log"
                               " WHERE principal = %s AND privilege = %s AND NOT allowed AND at >= to_timestamp(%s)"
                               " ORDER BY at DESC LIMIT 1", (q["principal"], q["privilege"], asked_at - 1)).fetchone()
        if row is None:
            time.sleep(1)
    if row is None:
        return [f"the refused question of {q['principal']} ({q['why']}) is not in decision_log after 15 s"]
    print(f"decision logged after {time.time() - asked_at:.1f} s: {q['principal']} {row[0]} {row[1]} {row[2]} denied")
    failures = [] if row[2].startswith("v1") else [f"decision logged without the bundle revision: {row}"]
    metrics = urllib.request.urlopen(f"http://127.0.0.1:{CONSOLE_PORT}/metrics", timeout=5).read().decode()
    if "access_console_opa_status_timestamp_seconds 0.0" in metrics:
        failures.append("OPA's status report did not reach the console")
    return failures


def main() -> int:
    seed = json.loads((CHART / "files" / "data.json").read_text())
    golden = json.loads((CHART / "tests" / "golden.json").read_text())["golden_questions"]
    tmp = Path(tempfile.mkdtemp(prefix="opa-e2e-"))
    private, public = keypair()
    token = secrets.token_hex(16)
    (tmp / "private_key.pem").write_bytes(private)
    (tmp / "token").write_text(token)
    prepare(tmp, seed, public, token)

    env = {**os.environ, "ACCESS_CONSOLE_SIGNING_KEY_FILE": str(tmp / "private_key.pem"),
           "ACCESS_CONSOLE_OPA_TOKEN_FILE": str(tmp / "token"), "ACCESS_CONSOLE_PORT": str(CONSOLE_PORT),
           "ACCESS_CONSOLE_SEED_FILE": str(CHART / "files" / "data.json"),
           # A Keycloak that does not answer: the sync keeps the last snapshot, which this test writes (doc 14 s7, s16.7).
           "ACCESS_CONSOLE_KEYCLOAK_URL": "http://127.0.0.1:9", "ACCESS_CONSOLE_KEYCLOAK_SECRET_FILE": str(tmp / "token"),
           "ACCESS_CONSOLE_SYNC_SECONDS": "5"}
    # The snapshot is written before the console starts, so its sync (which cannot reach Keycloak) never writes one first.
    from aml_access_console.store import PostgresStore
    known = json.loads((CHART / "tests" / "golden_identities.json").read_text())
    PostgresStore().migrate()
    PostgresStore().add_snapshot({}, [], {}, {"users": known["users"], "groups": known["groups"]})
    console = subprocess.Popen(["aml-access-console", "serve"], env=env)
    bundle_args = [
        "--config-file=/w/bundle.yaml", "--set-file=keys.console.key=/w/public_key.pem",
        f"--set=services.console.url=http://host.docker.internal:{CONSOLE_PORT}",
        "--set=services.console.credentials.bearer.token_path=/w/token",
        "--set=persistence_directory=/tmp/opa",
    ]
    try:
        wait("the console to import the seed", lambda: http(f"http://127.0.0.1:{CONSOLE_PORT}/readyz")[0] == 200)
        wait("the bundle to serve the snapshot", lambda: ".m" in http(f"http://127.0.0.1:{CONSOLE_PORT}/readyz")[1]
             .get("revision", ""))
        print(run("aml-access-console", "live", env=env).stdout.strip())
        start_opa("before", tmp / "before", ["uc.rego", "authz.rego", "data.json", "identities.json"], [])
        start_opa("after", tmp / "after", ["uc.rego", "authz.rego", "boot.json"], bundle_args)
        start_opa("wrong-key", tmp / "wrong-key", ["uc.rego", "authz.rego", "boot.json"], bundle_args)
        wait("OPA before", lambda: http(f"http://127.0.0.1:{OPA_PORTS['before']}/health")[0] == 200)
        wait("OPA after to activate the bundle",
             lambda: http(f"http://127.0.0.1:{OPA_PORTS['after']}/health?bundles=true")[0] == 200)
        failures = check(seed, golden)
        refused = next(q for q in golden if not q["allow"] and not q.get("metastore"))
        asked_at = time.time()
        if ask(OPA_PORTS["after"], refused) is not False:
            failures.append(f"after: {refused['principal']} was not refused ({refused['why']})")
        failures += decision_logged(refused, asked_at)
    finally:
        console.terminate()
        for name in OPA_PORTS:
            subprocess.run(["docker", "rm", "-f", f"opa-e2e-{name}"], capture_output=True)

    if failures:
        print("FAILED:\n  " + "\n  ".join(failures))
        return 1
    print(f"OK: {len(golden)} golden questions, same answers from data.json and from the console's bundle; "
          "a bundle that the key did not sign is refused; a refused question reached decision_log within 15 s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
