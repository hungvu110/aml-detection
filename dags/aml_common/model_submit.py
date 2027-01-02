"""Takes the model that a training run put into MLflow, makes a version of it, and submits that version for the approval of document 07 (DAG model_train_submit).

What is submitted is the hash of the file as MLflow gives it back now, not what the training said. Running it again changes nothing: a run of MLflow is submitted once.
"""
import hashlib
import json
import logging
import os
import urllib.error
import urllib.parse
import urllib.request

API, FILES = "/api/2.0/mlflow/", "/api/2.0/mlflow-artifacts/artifacts/"
MODEL, EXPERIMENT = "transfer_model", "svc-mlops/transfer_model"
log = logging.getLogger("airflow.task")


class SubmitError(RuntimeError):
    """Nothing was submitted; the message says why (never a secret)."""


def token() -> str:
    form = {"grant_type": "client_credentials", "client_id": os.environ["UC_OAUTH_CLIENT_ID"], "client_secret": os.environ["UC_OAUTH_CLIENT_SECRET"]}
    with urllib.request.urlopen(os.environ["UC_OAUTH_TOKEN_URL"], urllib.parse.urlencode(form).encode(), timeout=30) as answer:
        return json.load(answer)["access_token"]


class Mlflow:
    def __init__(self, address: str, bearer: str):
        self.address, self.bearer = address.rstrip("/"), bearer

    def call(self, method: str, path: str, body: dict | None = None) -> bytes:
        request = urllib.request.Request(self.address + path, None if body is None else json.dumps(body).encode(), method=method,
                                         headers={"Authorization": f"Bearer {self.bearer}", "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=60) as answer:
                return answer.read()
        except urllib.error.HTTPError as error:
            raise SubmitError(f"MLflow, {method} {path.split('?')[0]}: {error.code} {error.read().decode(errors='replace')[:300]}") from None

    def api(self, method: str, name: str, body: dict | None = None) -> dict:
        return json.loads(self.call(method, API + name, body) or b"{}")


def _tags(run: dict) -> dict[str, str]:
    return {t["key"]: t["value"] for t in run["data"].get("tags", [])}


def trained(mlflow: Mlflow, airflow_run_id: str) -> dict:
    """The run of MLflow that this run of the DAG made. A training that failed and was tried again made more than one: the last that ended well counts."""
    if "'" in airflow_run_id:
        raise SubmitError("the id of the run has a quote in it")
    place = urllib.parse.urlencode({"experiment_name": EXPERIMENT})
    experiment = mlflow.api("GET", f"experiments/get-by-name?{place}")["experiment"]["experiment_id"]
    found = mlflow.api("POST", "runs/search", {"experiment_ids": [experiment], "filter": f"tags.airflow_run_id = '{airflow_run_id}'", "order_by": ["attributes.start_time DESC"], "max_results": 20})
    for run in found.get("runs", []):
        if run["info"]["status"] == "FINISHED" and _tags(run).get("airflow_run_id") == airflow_run_id:
            return run
    raise SubmitError(f"MLflow has no finished run of {airflow_run_id}")


def checked_hash(mlflow: Mlflow, run: dict) -> tuple[str, dict]:
    """(the hash of the file as it is in MLflow now, the manifest). They and the tag of the run must agree."""
    folder = run["info"]["artifact_uri"].removeprefix("mlflow-artifacts:").lstrip("/")
    text, manifest = (mlflow.call("GET", FILES + urllib.parse.quote(f"{folder}/model/{name}")) for name in ("model.txt", "manifest.json"))
    manifest, found = json.loads(manifest), hashlib.sha256(text).hexdigest()
    if not found == manifest["model_sha256"] == _tags(run).get("model_sha256"):
        raise SubmitError(f"the file in MLflow has the hash {found}, and the training wrote {manifest['model_sha256']}: it is not the file that was trained")
    return found, manifest


def version_of(mlflow: Mlflow, run: dict, sha: str) -> str:
    """The version of the registered model that is this run, made when it is not there."""
    run_id = run["info"]["run_id"]
    try:
        mlflow.api("GET", f"registered-models/get?name={MODEL}")
    except SubmitError as error:
        if ": 404 " not in str(error):
            raise
        mlflow.api("POST", "registered-models/create", {"name": MODEL})
    filter_ = urllib.parse.urlencode({"filter": f"name = '{MODEL}' and run_id = '{run_id}'"})
    if have := mlflow.api("GET", f"model-versions/search?{filter_}").get("model_versions"):
        return have[0]["version"]
    made = mlflow.api("POST", "model-versions/create", {"name": MODEL, "source": run["info"]["artifact_uri"] + "/model", "run_id": run_id, "tags": [{"key": "model_sha256", "value": sha}]})
    return made["model_version"]["version"]


def submit(connection, developer: str, run_id: str, sha: str) -> tuple[int, str, bool]:
    """(version in model_gov, its status, whether it is new). One transaction: a draft without its submission would stay behind."""
    with connection, connection.cursor() as cursor:
        cursor.execute("SET LOCAL ROLE role_developer")
        cursor.execute("SELECT set_config('app.user_id', %s, true)", (developer,))
        cursor.execute("SELECT version, status, artifact_sha256 FROM model_gov.model_version WHERE mlflow_run_id = %s", (run_id,))
        if row := cursor.fetchone():
            if row[2] != sha:
                raise SubmitError(f"version {row[0]} was submitted from this run with another hash: its file was changed")
            return row[0], row[1], False
        cursor.execute("SELECT model_gov.draft(%s)", (MODEL,))
        version = cursor.fetchone()[0]
        cursor.execute("SELECT model_gov.transition(p_model => %s, p_version => %s, p_to => 'SUBMITTED', p_sha => %s, p_run => %s)", (MODEL, version, sha, run_id))
        return version, "SUBMITTED", True


def same_as(connection, sha: str) -> list[tuple[int, str]]:
    """The versions that have this very file: what a validator sees who trained it again."""
    with connection, connection.cursor() as cursor:
        cursor.execute("SET LOCAL ROLE role_developer")
        cursor.execute("SELECT version, status FROM model_gov.model_version WHERE model_id = %s AND artifact_sha256 = %s ORDER BY version", (MODEL, sha))
        return cursor.fetchall()


def connect():
    import psycopg2

    return psycopg2.connect(host=os.environ["MODEL_GOV_HOST"], dbname="aml_ops", user=os.environ["MODEL_GOV_USER"], password=os.environ["MODEL_GOV_PASSWORD"], connect_timeout=20)


def main(airflow_run_id: str, wants_submit: bool, developer: str) -> dict:
    mlflow = Mlflow(os.environ["MLFLOW_URI"], token())
    run = trained(mlflow, airflow_run_id)
    sha, manifest = checked_hash(mlflow, run)
    log.info("trained: run %s of MLflow, model %s, from %s rows with the hash %s", run["info"]["run_id"], sha, manifest["learnt_from"]["rows"], manifest["learnt_from"]["sha256"])
    connection = connect()
    try:
        if not wants_submit:
            same = same_as(connection, sha)
            log.info("not submitted, as asked. The same file as: %s", ", ".join(f"version {v} ({s})" for v, s in same) or "no version")
            return {"submitted": False, "model_sha256": sha, "same_as": [v for v, _ in same]}
        in_mlflow = version_of(mlflow, run, sha)
        version, status, is_new = submit(connection, developer, run["info"]["run_id"], sha)
    finally:
        connection.close()
    mlflow.api("POST", "model-versions/set-tag", {"name": MODEL, "version": in_mlflow, "key": "model_gov_version", "value": str(version)})
    log.info("%s: version %s of %s (%s in MLflow), status %s, by %s", "submitted" if is_new else "submitted before", version, MODEL, in_mlflow, status, developer)
    return {"submitted": True, "version": version, "status": status, "mlflow_version": in_mlflow, "model_sha256": sha}
