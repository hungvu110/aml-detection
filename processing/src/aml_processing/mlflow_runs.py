"""The few calls of MLflow that the jobs make: for a training a run in an experiment, its numbers and its files, and for the scoring the champion. Standard library only, so that the image of the jobs does not need
MLflow, and with the token of the job's own Keycloak client, whose audience has `mlflow` in it (deploy/values/mlflow/README.md).
"""
import hashlib
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import NamedTuple

API, FILES = "/api/2.0/mlflow/", "/api/2.0/mlflow-artifacts/artifacts/"


class MlflowError(RuntimeError):
    """MLflow refused, or answered something else than expected. Never holds a token."""


def own_token() -> str:
    """Of the identity that runs the job: the same variables that the connector of Unity Catalog uses."""
    form = {"grant_type": "client_credentials", "client_id": os.environ["UC_OAUTH_CLIENT_ID"], "client_secret": os.environ["UC_OAUTH_CLIENT_SECRET"]}
    with urllib.request.urlopen(os.environ["UC_OAUTH_TOKEN_URL"], urllib.parse.urlencode(form).encode(), timeout=30) as answer:
        return json.load(answer)["access_token"]


class Champion(NamedTuple):
    version: str                            # in model_gov, where it was approved; MLflow counts its own
    text: bytes                             # the model, as LightGBM writes it
    manifest: dict


class Mlflow:
    def __init__(self, address: str, token=own_token):
        self.address, self.token = address.rstrip("/"), token

    def ask(self, method: str, path: str, body: dict | bytes | None = None) -> bytes:
        data = body if body is None or isinstance(body, bytes) else json.dumps(body).encode()
        # a new token for each call: a training takes longer than a token lives
        headers = {"Authorization": f"Bearer {self.token()}", "Content-Type": "application/octet-stream" if isinstance(body, bytes) else "application/json"}
        try:
            with urllib.request.urlopen(urllib.request.Request(self.address + path, data, headers, method=method), timeout=120) as answer:
                return answer.read()
        except urllib.error.HTTPError as error:
            raise MlflowError(f"{method} {path.split('?')[0]}: {error.code} {error.read().decode(errors='replace')[:300]}") from None

    def call(self, method: str, path: str, body: dict | bytes | None = None) -> dict:
        return json.loads(self.ask(method, path, body) or b"{}")

    def champion(self, model: str) -> Champion:
        """The version that the DAG model_promote made the champion, when its file is the one that was registered: the hash is a tag of the version."""
        said = self.call("GET", f"{API}registered-models/alias?{urllib.parse.urlencode({'name': model, 'alias': 'champion'})}")["model_version"]
        tags = {t["key"]: t["value"] for t in said.get("tags", [])}
        if not said["source"].startswith("mlflow-artifacts:/") or "model_gov_version" not in tags:
            raise MlflowError(f"the champion of {model} is version {said['version']}, which did not come by the way of document 07")
        folder = said["source"].removeprefix("mlflow-artifacts:").lstrip("/")
        text, manifest = (self.ask("GET", FILES + urllib.parse.quote(f"{folder}/{name}")) for name in ("model.txt", "manifest.json"))
        manifest, found = json.loads(manifest), hashlib.sha256(text).hexdigest()
        if not found == manifest["model_sha256"] == tags.get("model_sha256"):
            raise MlflowError(f"the file of the champion has the hash {found}, and version {said['version']} was registered with {tags.get('model_sha256')}: it is not the file that was approved")
        return Champion(tags["model_gov_version"], text, manifest)

    def experiment(self, name: str) -> str:
        """The id of the experiment, made when it is not there."""
        try:
            return self.call("GET", f"{API}experiments/get-by-name?{urllib.parse.urlencode({'experiment_name': name})}")["experiment"]["experiment_id"]
        except MlflowError as error:
            if ": 404 " not in str(error):
                raise
        return self.call("POST", API + "experiments/create", {"name": name})["experiment_id"]

    def start(self, experiment_id: str, name: str, tags: dict[str, str]) -> tuple[str, str]:
        """(the id of the run, the folder of its files in the proxy)."""
        info = self.call("POST", API + "runs/create", {"experiment_id": experiment_id, "run_name": name, "start_time": int(time.time() * 1000),
                                                       "tags": [{"key": k, "value": v} for k, v in tags.items()]})["run"]["info"]
        place = info["artifact_uri"]
        if not place.startswith("mlflow-artifacts:/"):
            raise MlflowError(f"the files of the run would go to {place.split(':')[0]}, and not through MLflow")
        return info["run_id"], place.removeprefix("mlflow-artifacts:").lstrip("/")

    def say(self, run_id: str, params: dict[str, object], metrics: dict[str, float]) -> None:
        now = int(time.time() * 1000)
        self.call("POST", API + "runs/log-batch", {"run_id": run_id, "params": [{"key": k, "value": str(v)} for k, v in params.items()],
                                                   "metrics": [{"key": k, "value": v, "timestamp": now, "step": 0} for k, v in metrics.items()]})

    def store(self, folder: str, name: str, content: bytes) -> None:
        self.call("PUT", FILES + urllib.parse.quote(f"{folder}/{name}"), content)

    def end(self, run_id: str, went_well: bool) -> None:
        self.call("POST", API + "runs/update", {"run_id": run_id, "status": "FINISHED" if went_well else "FAILED", "end_time": int(time.time() * 1000)})
