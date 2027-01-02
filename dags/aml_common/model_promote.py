"""Activates a version of the transfer model that its validator approved (document 07, step 4; DAG model_promote).

Postgres decides: `model_gov.transition` lets only a VALIDATED version become ACTIVE, or one that was ACTIVE before come back. What Postgres cannot see is the file, so this
takes the hash of the file as MLflow gives it back now, and compares it with the one that was submitted. The alias `champion` is moved last: it may be late, never early.
"""
import logging
import os
import urllib.parse
from typing import NamedTuple

from aml_common.model_submit import MODEL, Mlflow, checked_hash, connect, token

ALIAS, ACTOR = "champion", "svc-mlops"
MAY_BE_ACTIVE = ("VALIDATED", "RETIRED", "ACTIVE")          # RETIRED comes only after ACTIVE, so it was validated too (a rollback). ACTIVE: a try that ended before the alias
log = logging.getLogger("airflow.task")


class PromoteError(RuntimeError):
    """Nothing was activated; the message says why (never a secret)."""


class Approval(NamedTuple):
    version: int
    status: str
    developer: str
    validator: str | None
    artifact_sha256: str | None
    mlflow_run_id: str | None
    report_uri: str | None


def approvals(connection, version: int) -> list[Approval]:
    """The version that is asked for, and the one that is ACTIVE."""
    with connection, connection.cursor() as cursor:
        cursor.execute("SET LOCAL ROLE role_mlops")
        cursor.execute(f"SELECT {', '.join(Approval._fields)} FROM model_gov.model_version WHERE model_id = %s AND (version = %s OR status = 'ACTIVE')", (MODEL, version))
        return [Approval(*row) for row in cursor.fetchall()]


def activate(connection, version: int, sha: str) -> None:
    """The one that was ACTIVE becomes RETIRED in the same transaction."""
    with connection, connection.cursor() as cursor:
        cursor.execute("SET LOCAL ROLE role_mlops")
        cursor.execute("SELECT set_config('app.user_id', %s, true)", (ACTOR,))
        cursor.execute("SELECT model_gov.transition(p_model => %s, p_version => %s, p_to => 'ACTIVE', p_sha => %s)", (MODEL, version, sha))


def checked_version(mlflow: Mlflow, approval: Approval) -> str:
    """The version in MLflow that is the run that was judged, when its file still is the one that was judged."""
    run = mlflow.api("GET", f"runs/get?run_id={approval.mlflow_run_id}")["run"]
    found, _ = checked_hash(mlflow, run)
    if found != approval.artifact_sha256:
        raise PromoteError(f"the file in MLflow has the hash {found}, and version {approval.version} was submitted with {approval.artifact_sha256}: it is not the file that was validated")
    filter_ = urllib.parse.urlencode({"filter": f"name = '{MODEL}' and run_id = '{approval.mlflow_run_id}'"})
    for version in mlflow.api("GET", f"model-versions/search?{filter_}").get("model_versions", []):
        if version["source"] == run["info"]["artifact_uri"] + "/model":          # who loads the model by its alias gets the files of this folder
            return version["version"]
    raise PromoteError(f"MLflow has no version of {MODEL} with the files of run {approval.mlflow_run_id}")


def champion(mlflow: Mlflow) -> str | None:
    aliases = mlflow.api("GET", f"registered-models/get?name={MODEL}")["registered_model"].get("aliases", [])
    return next((a["version"] for a in aliases if a["alias"] == ALIAS), None)


def main(version: int, wants_activate: bool, triggered_by: str = "unknown") -> dict:
    connection = connect()
    try:
        found = {a.version: a for a in approvals(connection, version)}
        if version not in found:
            raise PromoteError(f"model_gov has no version {version} of {MODEL}")
        asked = found[version]
        if asked.status not in MAY_BE_ACTIVE:
            raise PromoteError(f"version {version} is {asked.status}: only a version that its validator approved can be active")
        mlflow = Mlflow(os.environ["MLFLOW_URI"], token())
        in_mlflow, before = checked_version(mlflow, asked), champion(mlflow)
        steps_down = next((v for v, a in found.items() if a.status == "ACTIVE" and v != version), None)
        log.info("version %s of %s (%s in MLflow), of %s, %s, judged by %s (%s). Its file is still the one that was judged: %s",
                 version, MODEL, in_mlflow, asked.developer, asked.status, asked.validator, asked.report_uri, asked.artifact_sha256)
        said = {"activated": wants_activate, "version": version, "mlflow_version": in_mlflow, "steps_down": steps_down, "champion_before": before, "model_sha256": asked.artifact_sha256}
        if not wants_activate:
            log.info("not activated, as asked. Active now: %s. %s in MLflow: %s", next((v for v, a in found.items() if a.status == "ACTIVE"), "no version"), ALIAS, before or "no version")
            return said
        if asked.status != "ACTIVE":
            activate(connection, version, asked.artifact_sha256)
            log.info("version %s is ACTIVE%s", version, f", and version {steps_down} is RETIRED" if steps_down else "")
    finally:
        connection.close()
    if before == in_mlflow:
        log.info("%s was version %s in MLflow already", ALIAS, in_mlflow)
        return said
    mlflow.api("POST", "model-versions/set-tag", {"name": MODEL, "version": in_mlflow, "key": "activated_by", "value": triggered_by})
    mlflow.api("POST", "registered-models/alias", {"name": MODEL, "alias": ALIAS, "version": in_mlflow})
    log.info("%s is version %s in MLflow now (before: %s), started by %s", ALIAS, in_mlflow, before or "no version", triggered_by)
    return said
