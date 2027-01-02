"""End-to-end check of MLflow: mlflow_e2e.py <image>. A real Keycloak with the realm of the cluster, Postgres and MinIO, and the image started with the environment that the
chart renders, under the names of the cluster.

  1. the chart's provisioner makes the client `mlflow` and puts its audience into the tokens of svc-mlops
  2. apply_rights.py makes the rights, and the second time nothing; who leaves the file loses them
  3. svc-mlops, with its own token: an experiment, a run, a file in MinIO through MLflow, a model version, and the alias `champion`
  4. analyst1, validator1, auditor1 sign in through Keycloak's form: each may do what document 06 says and no more; G12 of document 07: none of them moves `champion`
  5. after a new start nobody has an access token or a right of their own; signing out ends the session at Keycloak too
  6. the way of a model to its validator (document 07): a job stores the file, the DAG's code makes the version and submits it with the login `model_developer` that the
     provisioner made; the second time nothing; a file that was changed is refused; that login validates nothing, and `model_mlops` activates nothing that is not validated
  7. the validator concludes with the code of the page (access-console): the console reads MLflow with its own token, which may only read, keeps the conclusion in
     aml-evidence, where it may read it and not remove it, and concludes as `model_validator`
  8. the code of the DAG model_promote, as `model_mlops`: it refuses what nobody validated and a file that was changed, changes nothing with `activate` off, and then makes
     the version ACTIVE and the champion in MLflow; the second time nothing, and an alias that was not moved yet is moved
  9. svc-detect loads the champion with the code of the scoring job, and may not start a run, replace the file or move the alias
 10. investigator1 (no group of MLflow), a token of another machine and no token at all are refused

Needs docker, helm, psycopg2, psycopg and minio. Run from the root of the repository. Everything it starts has a name that begins with mlf-e2e, and is removed at the end.
"""
import base64
import hashlib
import html
import http.client
import importlib.util
import io
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import yaml

REPO = Path(__file__).resolve().parents[4]
HELM = REPO / "deploy/helm"
NET, KC_PORT, ML_PORT, PG_PORT, S3_PORT = "mlf-e2e", 18481, 15001, 15433, 15900
KC_HOST, ML_HOST = "keycloak.platform.localhost", "mlflow.aml.localhost"
KEYCLOAK = "quay.io/keycloak/keycloak:26.8.2"
API = "/api/2.0/mlflow/"
failures = []


def sh(*command, check=True, given=None):
    done = subprocess.run(command, capture_output=True, text=True, input=given)
    if check and done.returncode:
        raise SystemExit(f"{' '.join(command[:4])} ...: {done.stderr[-800:]}")
    return done.stdout.strip()


def start(name, image, *args, env=None, alias=None, command=(), ports=None):
    sh("docker", "run", "-d", "--name", f"mlf-e2e-{name}", "--network", NET, *(["--network-alias", alias] if alias else []),
       *[part for here, there in (ports or {}).items() for part in ("-p", f"127.0.0.1:{here}:{there}")],
       *[part for k, v in (env or {}).items() for part in ("-e", f"{k}={v}")], *args, image, *command)


def wait(what, test, seconds=180):
    end = time.time() + seconds
    while time.time() < end:
        try:
            if test():
                return
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(2)
    raise SystemExit(f"{what} did not happen in {seconds} s")


def expect(what, got, wanted):
    """`wanted`: True for done, False for refused (401 or 403), never anything else."""
    good = got < 300 if wanted else got in (401, 403)
    print(f"{'ok ' if good else 'BAD'} {what}: {got}")
    if not good:
        failures.append(what)


class Browser:
    """Follows redirects between the two public names, which are ports of this machine here, and keeps the cookies."""
    PORTS = {KC_HOST: KC_PORT, ML_HOST: ML_PORT}

    def __init__(self, token=None, basic=None):
        self.cookies = {KC_HOST: {}, ML_HOST: {}}
        self.sign = f"Bearer {token}" if token else "Basic " + base64.b64encode(basic.encode()).decode() if basic else None

    def ask(self, method, url, body=None, form=None, follow=True):
        self.way = []
        for _ in range(12):
            self.way.append(url.split("?")[0].removeprefix("https://"))
            at = urllib.parse.urlsplit(url)
            headers = {"Host": at.netloc, "X-Forwarded-Proto": "https", "Accept": "*/*"}
            if self.cookies[at.netloc]:
                headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in self.cookies[at.netloc].items())
            if self.sign:
                headers["Authorization"] = self.sign
            data = None
            if form is not None:
                data, headers["Content-Type"] = urllib.parse.urlencode(form), "application/x-www-form-urlencoded"
            elif isinstance(body, bytes):
                data = body
            elif body is not None:
                data, headers["Content-Type"] = json.dumps(body), "application/json"
            line = http.client.HTTPConnection("127.0.0.1", self.PORTS[at.netloc], timeout=60)
            line.request(method, (at.path or "/") + (f"?{at.query}" if at.query else ""), data, headers)
            answer = line.getresponse()
            text = answer.read().decode(errors="replace")
            for cookie in answer.headers.get_all("Set-Cookie") or []:
                name, _, value = cookie.split(";")[0].partition("=")
                self.cookies[at.netloc][name] = value
            if not follow or answer.status not in (301, 302, 303, 307):
                return answer.status, text, url
            url, method, body, form = urllib.parse.urljoin(url, answer.headers["Location"]), "GET", None, None
        raise SystemExit("too many redirects")

    def api(self, method, path, body=None):
        code, text, _ = self.ask(method, f"https://{ML_HOST}{path}", body, follow=False)
        try:
            return code, json.loads(text)
        except ValueError:
            return code, text[:200]

    def sign_in(self, user, password):
        _, page, _ = self.ask("GET", f"https://{ML_HOST}/login")
        form = re.search(r'action="([^"]+)"', page)
        if not form:
            raise SystemExit(f"no sign-in form for {user}: {page[:300]}")
        return self.ask("POST", html.unescape(form.group(1)), form={"username": user, "password": password, "credentialId": ""})


def container_env(container, given):
    """The environment of the chart. `given`: (Secret, key) -> value; $(NAME) is replaced as Kubernetes does."""
    env = {}
    for entry in container["env"]:
        ref = entry.get("valueFrom", {}).get("secretKeyRef")
        env[entry["name"]] = given[ref["name"], ref["key"]] if ref else re.sub(r"\$\((\w+)\)", lambda m: env[m.group(1)], entry["value"])
    return env


def env_hosts(server):
    return next(e["value"] for e in server["env"] if e["name"] == "MLFLOW_SERVER_ALLOWED_HOSTS")


def to_the_validator(client_secret, given, detect):
    """The code of the job and of the DAG, against the real servers."""
    import psycopg2

    for folder in ("processing/src", "dags"):
        sys.path.insert(0, str(REPO / folder))
    from aml_common import model_promote, model_submit
    spec = importlib.util.spec_from_file_location("mlflow_runs", REPO / "processing/src/aml_processing/mlflow_runs.py")          # alone: its package needs Spark
    mlflow_runs = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mlflow_runs)

    sh("docker", "cp", f"{HELM}/postgres/files/.", "mlf-e2e-postgres:/tmp/provision")
    files = {"names": "model_developer\nmodel_mlops\nmodel_validator\n"}
    for entry in yaml.safe_load((REPO / "deploy/values/postgres/values.yaml").read_text())["provision"]:
        if entry["name"] in files["names"].split():
            given["model-gov-db", entry["name"]] = secrets.token_hex(12)
            files.update({f"{entry['name']}.{k}": v for k, v in {"password": given["model-gov-db", entry["name"]], "limit": str(entry["connectionLimit"]), "database": "no",
                                                                 "member_of": ",".join(entry["memberOf"]), "timeout": entry["statementTimeout"]}.items()})
    for name, text in files.items():
        sh("docker", "exec", "mlf-e2e-postgres", "sh", "-c", 'mkdir -p /tmp/work && printf "%s" "$1" > "/tmp/work/$0"', name, text)
    sh("docker", "exec", "-e", "WORK=/tmp/work", "-e", "PGUSER=postgres", "mlf-e2e-postgres", "sh", "/tmp/provision/provision.sh")

    os.environ.update({"UC_OAUTH_TOKEN_URL": f"http://127.0.0.1:{KC_PORT}/realms/aml/protocol/openid-connect/token", "UC_OAUTH_CLIENT_ID": "svc-mlops", "UC_OAUTH_CLIENT_SECRET": client_secret,
                       "MLFLOW_URI": f"http://127.0.0.1:{ML_PORT}", "MODEL_GOV_HOST": "127.0.0.1", "PGPORT": str(PG_PORT), "MODEL_GOV_USER": "model_developer",
                       "MODEL_GOV_PASSWORD": given["model-gov-db", "model_developer"]})

    def refused(what, login, role, sql, words):
        """Postgres says no, and for the reason that is meant."""
        connection = psycopg2.connect(host="127.0.0.1", port=PG_PORT, dbname="aml_ops", user=login, password=given["model-gov-db", login])
        said = "it was done"
        try:
            with connection, connection.cursor() as cursor:
                cursor.execute(f"SET ROLE {role}; SET app.user_id = 'somebody'; {sql}")
        except psycopg2.Error as error:
            said = str(error).splitlines()[0]
        connection.close()
        expect(f"{what}: {said}", 403 if words in said else 500, False)

    job, airflow_run = mlflow_runs.Mlflow(os.environ["MLFLOW_URI"]), "manual__2027-01-03T10:00:00+00:00"
    tree = b"tree\nfeature_names=amount\n"
    sha = hashlib.sha256(tree).hexdigest()

    def train(text=tree):
        run, folder = job.start(job.experiment(model_submit.EXPERIMENT), airflow_run, {"airflow_run_id": airflow_run, "model_sha256": hashlib.sha256(text).hexdigest()})
        job.say(run, {"rounds": 400}, {"average_precision_learnt_days": 0.5})
        job.store(folder, "model/model.txt", text)
        job.store(folder, "model/manifest.json", json.dumps({"model_sha256": hashlib.sha256(text).hexdigest(), "learnt_from": {"rows": 1, "sha256": "x"}}).encode())
        job.end(run, True)
        return run, folder

    def state():
        with psycopg2.connect(host="127.0.0.1", port=PG_PORT, dbname="aml_ops", user="model_mlops", password=given["model-gov-db", "model_mlops"]) as connection, connection.cursor() as cursor:
            cursor.execute("SET ROLE role_mlops; SELECT status FROM model_gov.model_version WHERE version = 1")
            return cursor.fetchone()[0]

    def submit(wants):
        return model_submit.main(airflow_run, wants, "analyst1", "admin1")

    run, judged = train()

    def equal(what, got, wanted):
        expect(f"{what}: {got}", 200 if got == wanted else 500, True)

    equal("with submit off", submit(False), {"submitted": False, "model_sha256": sha, "same_as": []})
    first = submit(True)
    equal("submitted", {k: first[k] for k in ("version", "status", "model_sha256")}, {"version": 1, "status": "SUBMITTED", "model_sha256": sha})
    equal("the second time", submit(True), first)
    equal("trained again by a validator", submit(False)["same_as"], [1])
    kept = job.call("GET", f"{API}model-versions/get?name=transfer_model&version={first['mlflow_version']}")["model_version"]
    tags = {t["key"]: t["value"] for t in kept["tags"]}
    equal("the version in MLflow says where its approval is", (tags["model_gov_version"], tags["triggered_by"], kept["run_id"]), ("1", "admin1", run))
    _, folder = train()
    equal("the whole DAG again", submit(True), {"submitted": False, "model_sha256": sha, "same_as": [1]})
    change = "SELECT model_gov.transition('transfer_model', 1, '{}', p_sha => '{}', p_report => 'r')"
    refused("model_developer validates", "model_developer", "role_validator", change.format("VALIDATED", sha), "permission denied to set role")
    refused("model_developer activates", "model_developer", "role_mlops", change.format("ACTIVE", sha), "permission denied to set role")
    refused("model_mlops validates", "model_mlops", "role_validator", change.format("VALIDATED", sha), "permission denied to set role")
    refused("model_mlops activates what nobody validated", "model_mlops", "role_mlops", change.format("ACTIVE", sha), "transition SUBMITTED -> ACTIVE not allowed")

    def promote(wants):
        with mock.patch.dict(os.environ, {"MODEL_GOV_USER": "model_mlops", "MODEL_GOV_PASSWORD": given["model-gov-db", "model_mlops"]}):
            return model_promote.main(1, wants, "admin1")

    def not_promoted(what, words):
        try:
            promote(True)
            equal(what, "activated", "refused")
        except model_promote.PromoteError as error:
            equal(what, "refused" if words in str(error) else str(error), "refused")
        equal(f"{what}: champion stays", champion(), "1")

    def champion():
        return job.call("GET", f"{API}registered-models/alias?name=transfer_model&alias=champion")["model_version"]["version"]          # "1" is the one that main() made

    not_promoted("a version that nobody validated", "is SUBMITTED")
    conclude(given, run, sha, equal)
    other = b"another tree\n"
    for text in (other, tree):          # the file, its manifest and the tag of the run agree with each other, and not with what was judged
        job.store(judged, "model/model.txt", text)
        job.store(judged, "model/manifest.json", json.dumps({"model_sha256": hashlib.sha256(text).hexdigest(), "learnt_from": {"rows": 1, "sha256": "x"}}).encode())
        job.call("POST", API + "runs/set-tag", {"run_id": run, "key": "model_sha256", "value": hashlib.sha256(text).hexdigest()})
        if text == other:
            not_promoted("a version whose file was changed after it was judged", "not the file that was validated")
    here = {"version": 1, "mlflow_version": first["mlflow_version"], "steps_down": None, "champion_before": "1", "model_sha256": sha}
    equal("with activate off", (promote(False), champion()), ({"activated": False, **here}, "1"))
    equal("activated", (promote(True), champion()), ({"activated": True, **here}, first["mlflow_version"]))
    kept = job.call("GET", f"{API}model-versions/get?name=transfer_model&version={first['mlflow_version']}")["model_version"]
    equal("MLflow says who did", {t["key"]: t["value"] for t in kept["tags"]}["activated_by"], "admin1")
    equal("the second time", promote(True)["champion_before"], first["mlflow_version"])
    job.call("POST", API + "registered-models/alias", {"name": "transfer_model", "alias": "champion", "version": "1"})          # as it is when a try ends before the alias
    equal("a try that ended before the alias", (promote(True)["champion_before"], champion()), ("1", first["mlflow_version"]))
    equal("model_gov says", state(), "ACTIVE")

    found = mlflow_runs.Mlflow(os.environ["MLFLOW_URI"], lambda: detect.sign.removeprefix("Bearer ")).champion("transfer_model")
    equal("svc-detect loads the champion", (found.version, found.text, found.manifest["model_sha256"]), ("1", tree, sha))
    expect("svc-detect starts a run", detect.api("POST", API + "runs/create", {"experiment_id": kept["source"].split("/")[1], "start_time": 1})[0], False)
    expect("svc-detect replaces the file of the champion", detect.api("PUT", f"/api/2.0/mlflow-artifacts/artifacts/{judged}/model/model.txt", other)[0], False)
    expect("svc-detect moves champion", detect.api("POST", API + "registered-models/alias", {"name": "transfer_model", "alias": "champion", "version": "1"})[0], False)
    job.store(folder, "model/model.txt", b"another tree\n")
    try:
        submit(True)
        equal("a file that was changed", "submitted", "refused")
    except model_submit.SubmitError as error:
        equal("a file that was changed", "refused" if "not the file that was trained" in str(error) else str(error), "refused")


def conclude(given, run, sha, equal):
    """The code behind the page Model approval of the access console."""
    sys.path.insert(0, str(REPO / "access-console/src"))
    from aml_access_console import audit_export, models

    def token(name="access-console", secret=given["access-console-keycloak", "client-secret"]):
        form = {"grant_type": "client_credentials", "client_id": name, "client_secret": secret}
        with urllib.request.urlopen(os.environ["UC_OAUTH_TOKEN_URL"], urllib.parse.urlencode(form).encode(), timeout=15) as answer:
            return json.load(answer)["access_token"]

    logins = tempfile.TemporaryDirectory()                     # goes away with this function

    def gov(login="model_validator"):
        file = Path(logins.name) / login                       # a file, as the chart mounts it
        file.write_text(given["model-gov-db", login])
        return models.Approvals(host="127.0.0.1", port=PG_PORT, dbname="aml_ops", user=login, password_file=str(file))

    def stopped(what, act, words):
        try:
            act()
            equal(what, "it was done", "stopped")
        except models.ApprovalError as error:
            equal(what, "stopped" if words in str(error) else str(error), "stopped")

    reader = Browser(token())
    expect("the console starts a run", reader.api("POST", API + "runs/create", {"experiment_id": "1", "start_time": 1})[0], False)
    expect("the console sets champion", reader.api("POST", API + "registered-models/alias", {"name": "transfer_model", "alias": "champion", "version": "1"})[0], False)
    submissions = models.Submissions(os.environ["MLFLOW_URI"], token)
    stopped("a run without a report", lambda: submissions.get(run), "MLflow answered 500")          # what it says of a file that is not there
    job_folder = json.loads(urllib.request.urlopen(urllib.request.Request(f"{os.environ['MLFLOW_URI']}{API}runs/get?run_id={run}", headers={"Authorization": f"Bearer {token()}"})).read())
    place = job_folder["run"]["info"]["artifact_uri"].removeprefix("mlflow-artifacts:").lstrip("/")
    spec = importlib.util.spec_from_file_location("mlflow_runs", REPO / "processing/src/aml_processing/mlflow_runs.py")
    mlflow_runs = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mlflow_runs)
    mlflow_runs.Mlflow(os.environ["MLFLOW_URI"]).store(place, "report.md", "# It did not pass: 78,2 % của các vụ\n".encode())
    seen = submissions.get(run)
    equal("the page takes the hash of the file itself", (seen.model_sha256, "78,2 % của các vụ" in seen.report), (sha, True))

    writer = audit_export.MinioWriter(f"http://127.0.0.1:{S3_PORT}", "aml-evidence", "access-console", given["minio-users", "access-console"], answer_within=10)
    conclusion = {"model": "transfer_model", "version": 1, "decision": "VALIDATED", "reason": "vì chạy thử", "validator": "validator1", "artifact_sha256": sha}
    evidence = models.Evidence(writer)
    address = evidence.put(conclusion)
    equal("the page reads the conclusion again", evidence.get(address), conclusion)
    kept = sh("docker", "exec", "mlf-e2e-minio", "mc", "--config-dir", "/tmp/mc", "cat", address.replace("s3://", "l/"))
    equal("the conclusion is in aml-evidence", json.loads(kept), conclusion)
    path = address.removeprefix("s3://aml-evidence/")
    for what, act in (("the console reads elsewhere in the bucket", lambda: writer.client.get_object("aml-evidence", "x")), ("the console removes it", lambda: writer.client.remove_object("aml-evidence", path)),
                      ("the console writes elsewhere in the bucket", lambda: writer.client.put_object("aml-evidence", "x", io.BytesIO(b"x"), 1))):
        try:
            act()
            expect(what, 200, False)
        except Exception as error:  # noqa: BLE001
            expect(f"{what}: {getattr(error, 'code', error)}", 403 if getattr(error, "code", "") == "AccessDenied" else 500, False)

    equal("what waits for a validator", [(v["version"], v["status"], v["developer"]) for v in gov().versions()], [(1, "SUBMITTED", "analyst1")])
    stopped("the developer concludes", lambda: gov().conclude("analyst1", "transfer_model", 1, "VALIDATED", address), "not allowed")
    stopped("the validator activates", lambda: gov().conclude("validator1", "transfer_model", 1, "ACTIVE", address), "not allowed")
    stopped("without a login", lambda: models.Approvals(host="127.0.0.1", password_file="/nowhere").versions(), "no login")
    stopped("with the login of the developers", lambda: gov("model_developer").versions(), "did not answer (InsufficientPrivilege)")
    gov().conclude("validator1", "transfer_model", 1, "VALIDATED", address)
    [after] = gov().versions()
    equal("concluded", (after["status"], after["validator"], after["report_uri"], after["artifact_sha256"]), ("VALIDATED", "validator1", address, sha))
    stopped("a second conclusion", lambda: gov().conclude("validator1", "transfer_model", 1, "REJECTED", address), "not allowed")


def main(image):
    docs = [d for d in yaml.safe_load_all(sh("helm", "template", "mlflow", str(HELM / "mlflow"), "-n", "aml", "-f", str(REPO / "deploy/values/mlflow/values.yaml"))) if d]
    pod = next(d for d in docs if d["kind"] == "Deployment")["spec"]["template"]["spec"]
    rights = next(d for d in docs if d["kind"] == "ConfigMap")["data"]["rights.json"]
    rights = json.loads(rights)
    given = {("mlflow-db", "mlflow"): secrets.token_hex(12), ("mlflow-db", "mlflow_auth"): secrets.token_hex(12), ("mlflow-oidc", "client-secret"): secrets.token_hex(16),
             ("mlflow-session", "secret-key"): secrets.token_hex(16), ("minio-users", "mlflow-server"): secrets.token_hex(12),
             ("minio-users", "access-console"): secrets.token_hex(12), ("access-console-keycloak", "client-secret"): secrets.token_hex(16)}
    sh("docker", "network", "create", NET)

    realm = (HELM / "keycloak/files/aml-realm.json").read_text()
    people = {name: secrets.token_hex(12) for name in set(re.findall(r"\$\{([A-Z0-9_]+)\}", realm))}
    admin = secrets.token_hex(12)
    sh("docker", "create", "--name", "mlf-e2e-keycloak", "--network", NET, "--network-alias", "keycloak.platform.svc.cluster.local", "-p", f"127.0.0.1:{KC_PORT}:8080",
       *[part for k, v in {**people, "KC_BOOTSTRAP_ADMIN_USERNAME": "admin", "KC_BOOTSTRAP_ADMIN_PASSWORD": admin, "KC_HOSTNAME": f"https://{KC_HOST}",
                           "KC_HOSTNAME_BACKCHANNEL_DYNAMIC": "true", "KC_PROXY_HEADERS": "xforwarded", "KC_HTTP_ENABLED": "true"}.items() for part in ("-e", f"{k}={v}")],
       KEYCLOAK, "start-dev", "--import-realm")
    folder = Path(tempfile.mkdtemp())
    folder.chmod(0o755)
    (folder / "aml-realm.json").write_text(realm)
    sh("docker", "cp", f"{folder}/.", "mlf-e2e-keycloak:/opt/keycloak/data/import")           # the folder is not in the image
    sh("docker", "start", "mlf-e2e-keycloak")
    start("postgres", "postgres:17-alpine", "-p", f"127.0.0.1:{PG_PORT}:5432", env={"POSTGRES_PASSWORD": "ci"}, alias="postgres.platform.svc.cluster.local")
    chart = yaml.safe_load((REPO / "deploy/values/minio/values.yaml").read_text())
    root = secrets.token_hex(12)
    start("minio", f"{chart['image']['repository']}:{chart['image']['tag']}", env={"MINIO_ROOT_USER": "root", "MINIO_ROOT_PASSWORD": root},
          alias="minio.aml.svc.cluster.local", command=("server", "/tmp/data"), ports={S3_PORT: 9000})

    wait("Postgres", lambda: "accepting" in sh("docker", "exec", "mlf-e2e-postgres", "pg_isready", "-h", "127.0.0.1", "-U", "postgres", check=False))
    for name in ("mlflow", "mlflow_auth"):
        for sql in (f"CREATE ROLE {name} LOGIN PASSWORD '{given['mlflow-db', name]}'", f"CREATE DATABASE {name} OWNER {name}"):
            sh("docker", "exec", "mlf-e2e-postgres", "psql", "-U", "postgres", "-qc", sql)
    mc = ("docker", "exec", "mlf-e2e-minio", "mc", "--config-dir", "/tmp/mc")
    wait("MinIO", lambda: not subprocess.run([*mc, "alias", "set", "l", "http://127.0.0.1:9000", "root", root], capture_output=True).returncode)
    sh(*mc, "mb", "l/aml-mlflow", "l/aml-evidence")
    for user in ("mlflow-server", "access-console"):          # the rights that they have in the cluster
        statements = next(p for p in chart["policies"] if p["name"] == user)["statements"]
        policy = {"Version": "2012-10-17", "Statement": [{"Effect": s.get("effect", "Allow"), "Action": s["actions"], "Resource": s["resources"]} for s in statements]}
        sh("docker", "exec", "mlf-e2e-minio", "sh", "-c", "printf '%s' \"$0\" > /tmp/policy.json", json.dumps(policy))
        sh(*mc, "admin", "user", "add", "l", user, given["minio-users", user])
        sh(*mc, "admin", "policy", "create", "l", user, "/tmp/policy.json")
        sh(*mc, "admin", "policy", "attach", "l", user, "--user", user)

    base = f"http://127.0.0.1:{KC_PORT}"
    wait("Keycloak", lambda: urllib.request.urlopen(f"{base}/realms/aml/.well-known/openid-configuration", timeout=5).status == 200, 240)
    spec = importlib.util.spec_from_file_location("provision_clients", HELM / "keycloak/files/provision_clients.py")
    keycloak = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(keycloak)
    kc = keycloak.Http(base)
    keycloak.admin_login(kc, "admin", admin, 60)
    for client in yaml.safe_load((REPO / "deploy/values/keycloak/values.yaml").read_text())["provisionClients"]:
        if client["clientId"] in ("mlflow", "access-console"):
            secret = given[client["secret"]["secret"], "client-secret"]
            keycloak.ensure_mappers(kc, "aml", keycloak.ensure_client(kc, client, secret), client["protocolMappers"])
        elif client["clientId"] in ("svc-mlops", "svc-detect"):
            keycloak.ensure_mappers(kc, "aml", keycloak.existing_client(kc, "aml", client["clientId"]), client["protocolMappers"])

    def machine(name):
        form = {"grant_type": "client_credentials", "client_id": name, "client_secret": people[f"CLIENT_{name.upper().replace('-', '_')}"]}
        with urllib.request.urlopen(f"{base}/realms/aml/protocol/openid-connect/token", urllib.parse.urlencode(form).encode(), timeout=15) as answer:
            return Browser(json.load(answer)["access_token"])

    locked = ("--read-only", "--tmpfs", "/tmp:uid=10001,gid=10001", "--user", "10001:10001", "--cap-drop", "ALL", "--security-opt", "no-new-privileges")
    init = pod["initContainers"][0]

    def give(rights):
        # the file of the ConfigMap comes through standard input: a folder of this machine cannot be mounted everywhere
        return sh("docker", "run", "--rm", "-i", "-e", "RIGHTS=/dev/stdin", "--name", "mlf-e2e-rights", "--network", NET, *locked, "--memory", init["resources"]["limits"]["memory"].replace("Mi", "m"),
                  *[p for k, v in container_env(init, given).items() for p in ("-e", f"{k}={v}")], image, *init["command"], given=json.dumps(rights))

    less = {"groups": {**rights["groups"], "grp_validator": {"experiments": "MANAGE", "models": "MANAGE"}}, "machines": {}}
    del less["groups"]["grp_auditor"]
    for what, file, lines in (("the rights are made", rights, ["machine service-account-svc-mlops made"]), ("the second time nothing", rights, ["nothing to change"]),
                              ("another file", less, ["grp_auditor: models nothing", "grp_validator: models MANAGE", "service-account-svc-mlops: models nothing"]),
                              ("and back", rights, ["grp_auditor: models READ", "grp_validator: models READ", "service-account-svc-mlops: models EDIT"])):
        said = give(file)
        expect(f"{what}: {lines}", 200 if all(line in said for line in lines) else 500, True)
    server = pod["containers"][0]
    start("mlflow", image, *locked, "--memory", server["resources"]["limits"]["memory"].replace("Gi", "g"), "-p", f"127.0.0.1:{ML_PORT}:5000", env={**container_env(server, given), "TRUSTED_PROXIES": "0.0.0.0/0", "MLFLOW_SERVER_ALLOWED_HOSTS": f"{env_hosts(server)},127.0.0.1:{ML_PORT}"})
    # the proxy is this script, at an address of docker, and the code of the jobs comes by the port
    wait("MLflow", lambda: Browser().api("GET", "/health")[0] == 200)

    ops = machine("svc-mlops")
    code, made = ops.api("POST", API + "experiments/create", {"name": "svc-mlops/transfer_model"})
    expect("svc-mlops makes an experiment", code, True)
    experiment = made["experiment_id"]
    code, made = ops.api("POST", API + "runs/create", {"experiment_id": experiment, "start_time": 1})
    expect("svc-mlops starts a run", code, True)
    run = made["run"]["info"]["run_id"]
    file = f"/api/2.0/mlflow-artifacts/artifacts/{experiment}/{run}/artifacts/model/model.txt"
    expect("svc-mlops stores a file", ops.api("PUT", file, b"tree\n")[0], True)
    stored = sh(*mc, "find", "l/aml-mlflow", "--name", "model.txt", check=False)
    expect("the file is in MinIO", 200 if stored.endswith("model.txt") else 500, True)
    version = {"name": "transfer_model", "source": f"mlflow-artifacts:/{experiment}/{run}/artifacts/model", "run_id": run}
    alias = {"name": "transfer_model", "alias": "champion", "version": "1"}
    expect("svc-mlops makes the model", ops.api("POST", API + "registered-models/create", {"name": "transfer_model"})[0], True)
    expect("svc-mlops registers version 1", ops.api("POST", API + "model-versions/create", version)[0], True)
    expect("svc-mlops sets champion", ops.api("POST", API + "registered-models/alias", alias)[0], True)

    signed_in = {}
    for user, may_run in (("analyst1", True), ("validator1", False), ("auditor1", False)):
        person = signed_in[user] = Browser()
        person.sign_in(user, people[f"PW_{user.upper()}"])
        code, me = person.api("GET", API + "users/current")
        expect(f"{user} signed in, not as an administrator", 200 if code == 200 and me["username"] == user and not me["is_admin"] else 500, True)
        expect(f"{user} sees the model", person.api("GET", API + "registered-models/get?name=transfer_model")[0], True)
        expect(f"{user} loads the file", person.api("GET", file)[0], True)
        expect(f"{user} makes an experiment", person.api("POST", API + "experiments/create", {"name": f"trial of {user}"})[0], may_run)
        expect(f"{user} makes one under the name of svc-mlops", person.api("POST", API + "experiments/create", {"name": f"svc-mlops/{user}"})[0], False)
        expect(f"{user} starts a run of svc-mlops", person.api("POST", API + "runs/create", {"experiment_id": experiment, "start_time": 1})[0], False)
        expect(f"{user} replaces the file of the champion", person.api("PUT", file, b"another tree\n")[0], False)
        expect(f"{user} moves champion (G12)", person.api("POST", API + "registered-models/alias", alias)[0], False)
        expect(f"{user} takes champion away", person.api("DELETE", API + "registered-models/alias", {"name": "transfer_model", "alias": "champion"})[0], False)
        expect(f"{user} registers a version", person.api("POST", API + "model-versions/create", version)[0], False)
        expect(f"{user} makes a model of their own", person.api("POST", API + "registered-models/create", {"name": f"of_{user}"})[0], False)
        expect(f"{user} gives themselves a right", person.api("POST", f"{API}permissions/users/{user}/registered-models/transfer_model", {"permission": "MANAGE"})[0], False)

    code, answer = signed_in["auditor1"].api("POST", "/api/3.0/mlflow/gateway/secrets/create", {"secret_name": "s", "secret_value": {"api_key": "x"}, "provider": "openai"})
    expect(f"auditor1 stores a key in the AI gateway, which is off ({code})", 403 if code >= 400 else code, False)

    analyst = signed_in["analyst1"]
    code, made = analyst.api("POST", API + "users/current/tokens", {"name": "laptop", "expiration": (datetime.now(timezone.utc) + timedelta(days=300)).isoformat()})
    token = made.get("token") if isinstance(made, dict) else None
    expect("analyst1 gets an access token", code if token else 500, True)
    by_token = Browser(basic=f"analyst1:{token}")
    expect("and uses it", by_token.api("GET", API + "registered-models/get?name=transfer_model")[0], True)
    said = give(rights)
    expect("a new start takes it back, and the right of svc-mlops on the model that it made", 200 if "analyst1: 1 access tokens taken back" in said and "on the model transfer_model" in said else 500, True)
    sh("docker", "restart", "mlf-e2e-mlflow")
    wait("MLflow", lambda: Browser().api("GET", "/health")[0] == 200)
    expect("the token is refused", by_token.api("GET", API + "registered-models/get?name=transfer_model")[0], False)
    expect("svc-mlops still sets champion", ops.api("POST", API + "registered-models/alias", alias)[0], True)
    expect("svc-mlops gives somebody a right", ops.api("POST", f"{API}permissions/users/analyst1/registered-models/transfer_model", {"permission": "MANAGE"})[0], False)

    # a new sign-in first: after a start the plugin learns where Keycloak signs out only from the first one
    analyst = Browser()
    analyst.sign_in("analyst1", people["PW_ANALYST1"])
    _, page, url = analyst.ask("GET", f"https://{ML_HOST}/logout")
    expect(f"analyst1 signs out and comes back to MLflow ({url.split('?')[0]})", 200 if url.startswith(f"https://{ML_HOST}/") and "Invalid redirect" not in page else 500, True)
    expect(f"by way of Keycloak: {analyst.way}", 200 if any("/logout" in step and step.startswith(KC_HOST) for step in analyst.way) else 500, True)
    _, page, _ = analyst.ask("GET", f"https://{ML_HOST}/login")
    expect(f"Keycloak asks for the password again: {analyst.way}", 200 if 'name="password"' in page else 500, True)

    to_the_validator(people["CLIENT_SVC_MLOPS"], given, machine("svc-detect"))

    outside = Browser()
    outside.sign_in("investigator1", people["PW_INVESTIGATOR1"])
    search = API + "experiments/search?max_results=5"
    expect("investigator1 is in no group of MLflow", outside.api("GET", search)[0], False)
    expect("the token of another machine", machine("svc-eval").api("GET", search)[0], False)
    expect("no token", Browser().api("GET", search)[0], False)
    print("memory:", sh("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", "mlf-e2e-mlflow"))


if __name__ == "__main__":
    def clean():
        names = sh("docker", "ps", "-aq", "--filter", "name=^mlf-e2e-", check=False).split()
        if names:
            sh("docker", "rm", "-f", *names, check=False)
        sh("docker", "network", "rm", NET, check=False)
    clean()
    try:
        main(sys.argv[1])
    except BaseException:
        failures.append("it stopped")
        raise
    finally:
        if failures:
            done = subprocess.run(["docker", "logs", "--tail", "60", "mlf-e2e-mlflow"], capture_output=True, text=True)
            print(done.stdout + done.stderr)
        clean()
    print(f"{len(failures)} failures: {failures}" if failures else "all good")
    sys.exit(1 if failures else 0)
