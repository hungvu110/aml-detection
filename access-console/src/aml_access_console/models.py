"""What the page Model approval needs (web/models.py, document 07): the versions of `model_gov`, what was submitted with them in MLflow, and the place of the conclusion.

Approvals   Postgres, database aml_ops, as the login `model_validator`: it may take the role role_validator and no other. The function model_gov.transition decides what is
            allowed (never the developer, only what was submitted, never without a report); the console only says who the person is, from their sign-in with Keycloak.
Submissions MLflow, read as the service account of the console's own client (READ, deploy/helm/mlflow/values.yaml): the developer's report, and the file, of which only the
            hash is kept.
Evidence    MinIO, bucket aml-evidence: the conclusion with its reason and the report that was judged, as a JSON file, with the console's own user, which may put and read files
            under this prefix and not delete them. The bucket keeps every version of a file. Only the file that model_gov names is a conclusion: one that model_gov does not
            know was an attempt that Postgres refused.

The console also serves OPA its policy, from the same few threads. So whatever asks MLflow or MinIO here has a time by which it ends, and few do it at once (`busy`).
"""

from __future__ import annotations

import hashlib
import http.client
import io
import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

MAX_TEXT = 64 * 1024           # a report is a few kilobytes
TIMEOUT, ALL_WITHIN = 10, 30   # seconds for one answer of MLflow, and for everything that one page needs of it
AT_ONCE = 2


class ApprovalError(Exception):
    """Nothing was concluded; the message is for the page (never a secret)."""


@dataclass(frozen=True)
class Submission:
    """What MLflow has now for the run that was submitted."""
    model_sha256: str
    report: str

    @property
    def report_sha256(self) -> str:
        return hashlib.sha256(self.report.encode()).hexdigest()


class Approvals:
    def __init__(self, password_file: str, **connection) -> None:
        self._password_file, self._connection = Path(password_file), connection

    def _password(self) -> str:
        """Read each time: the key can be made, or made again, while the console runs."""
        try:
            password = self._password_file.read_text().strip()
        except OSError:
            password = ""
        if not password:
            raise ApprovalError("the console has no login for model_gov yet (Secret model-gov-db, key model_validator)")
        return password

    def _ask(self, person: str, sql: str, values: tuple = ()) -> list[dict]:
        import psycopg
        from psycopg.rows import dict_row

        password = self._password()
        try:
            with psycopg.connect(**self._connection, password=password, connect_timeout=5, row_factory=dict_row) as connection:
                connection.execute("SET LOCAL ROLE role_validator")
                connection.execute("SELECT set_config('app.user_id', %s, true)", (person,))
                return connection.execute(sql, values).fetchall()
        except psycopg.errors.RaiseException as refused:          # what the function itself says: who may do what
            raise ApprovalError(f"model_gov refused: {refused.diag.message_primary}") from None
        except psycopg.Error as error:
            raise ApprovalError(f"model_gov did not answer ({type(error).__name__})") from None

    def versions(self) -> list[dict]:
        """The newest first; what waits for a validator before the rest."""
        return self._ask("", "SELECT model_id, version, status, developer, validator, artifact_sha256, mlflow_run_id, report_uri, validated_at FROM model_gov.model_version "
                             "WHERE status <> 'DRAFT' ORDER BY status <> 'SUBMITTED', model_id, version DESC LIMIT 100")

    def conclude(self, person: str, model: str, version: int, decision: str, report_uri: str) -> None:
        self._ask(person, "SELECT model_gov.transition(p_model => %s, p_version => %s, p_to => %s, p_report => %s)::text", (model, version, decision, report_uri))


class Submissions:
    def __init__(self, address: str, token: Callable[[], str]) -> None:
        self._address, self._token = address.rstrip("/"), token

    def _open(self, path: str):
        request = urllib.request.Request(self._address + path, headers={"Authorization": f"Bearer {self._token()}"})
        return urllib.request.urlopen(request, timeout=TIMEOUT)  # noqa: S310 - the address is ours, from the chart

    def _text(self, path: str) -> str:
        with self._open(path) as answer:
            body = answer.read(MAX_TEXT + 1)
        if len(body) > MAX_TEXT:
            raise ApprovalError("a report of this size is not shown")
        return body.decode()

    def get(self, run_id: str) -> Submission:
        try:
            found = json.loads(self._text("/api/2.0/mlflow/runs/get?" + urllib.parse.urlencode({"run_id": run_id})))
            place = found["run"]["info"]["artifact_uri"]
            if not place.startswith("mlflow-artifacts:/"):
                raise ApprovalError("the files of this run are not kept by MLflow")
            folder = "/api/2.0/mlflow-artifacts/artifacts/" + urllib.parse.quote(place.removeprefix("mlflow-artifacts:").lstrip("/"))
            found_hash, end = hashlib.sha256(), time.monotonic() + ALL_WITHIN
            with self._open(folder + "/model/model.txt") as answer:
                while part := answer.read(64 * 1024):          # the file can be larger than the memory of the console
                    found_hash.update(part)
                    if time.monotonic() > end:
                        raise ApprovalError("MLflow is too slow to read the file now")
            return Submission(found_hash.hexdigest(), self._text(folder + "/report.md"))
        except urllib.error.HTTPError as error:
            raise ApprovalError(f"MLflow answered {error.code} for the run {run_id}") from None
        except (OSError, http.client.HTTPException, KeyError, ValueError) as error:
            raise ApprovalError(f"MLflow could not be read ({type(error).__name__})") from None


class Evidence:
    """`writer`: audit_export.MinioWriter for the bucket of the evidence."""

    def __init__(self, writer, prefix: str = "model-validation") -> None:
        self._writer, self._prefix = writer, prefix.strip("/")

    def put(self, conclusion: dict) -> str:
        """Its address. The name has the hash of the content, so two conclusions never overwrite each other."""
        body = json.dumps(conclusion, indent=1, sort_keys=True, ensure_ascii=False).encode()
        path = f"{self._prefix}/{conclusion['model']}/v{conclusion['version']}/{hashlib.sha256(body).hexdigest()[:16]}.json"
        try:
            self._writer.client.put_object(self._writer.bucket, path, io.BytesIO(body), len(body), content_type="application/json")
        except Exception as error:  # noqa: BLE001 - whatever MinIO says: without evidence there is no conclusion
            raise ApprovalError(f"the conclusion could not be kept in {self._writer.bucket} ({type(error).__name__}), so nothing was concluded") from None
        return f"s3://{self._writer.bucket}/{path}"

    def get(self, address: str) -> dict:
        """The conclusion at this address, which came from model_gov."""
        start = f"s3://{self._writer.bucket}/"
        if not address.startswith(f"{start}{self._prefix}/"):
            raise ApprovalError("the conclusion is not where this page keeps them")
        try:
            answer = self._writer.client.get_object(self._writer.bucket, address.removeprefix(start))
            try:
                return json.loads(answer.read(4 * MAX_TEXT))
            finally:
                answer.close()
                answer.release_conn()
        except Exception as error:  # noqa: BLE001 - the page then shows the address only
            raise ApprovalError(f"the conclusion could not be read ({type(error).__name__})") from None


@dataclass
class ModelApproval:
    approvals: Approvals
    submissions: Submissions
    evidence: Evidence
    busy: threading.Semaphore = field(default_factory=lambda: threading.Semaphore(AT_ONCE))

    @contextmanager
    def one_of_few(self):
        if not self.busy.acquire(blocking=False):
            raise ApprovalError("others are reading this page now: try again in a moment")
        try:
            yield
        finally:
            self.busy.release()
