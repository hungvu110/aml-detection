"""Document 07, step 4: activates a version of the transfer model that its validator approved, and makes it the `champion` in MLflow. By hand.

One task as svc-mlops, with the login `model_mlops`, which can activate and not validate. It takes the hash of the file in MLflow again and stops when it is not the file that was
judged. With `activate` off, the default, it checks the same and changes nothing. A version that stepped down comes back in the same way (step 6).
So do not clear an old run that had `activate` on: it would bring back its version, and the one that is active would step down.

Document 08 first had it start by itself when a version is VALIDATED. It does not: the approval says that a version may run, and a person says when.
"""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param
from kubernetes.client import models as k8s

from aml_common import model_promote
from aml_common.spark_app import TOKEN_URL

IDENTITY, LOGIN = "svc-mlops", "model_mlops"


def _plain(name: str, value: str) -> k8s.V1EnvVar:
    return k8s.V1EnvVar(name=name, value=value)


def _secret(name: str, secret: str, key: str) -> k8s.V1EnvVar:
    return k8s.V1EnvVar(name=name, value_from=k8s.V1EnvVarSource(secret_key_ref=k8s.V1SecretKeySelector(name=secret, key=key)))


def promote(params: dict, dag_run, **_) -> dict:
    return model_promote.main(params["version"], params["activate"], getattr(dag_run, "triggering_user_name", None) or "unknown")


with DAG(
    dag_id="model_promote",
    description="Doc 07: activate a validated version of the transfer model, and make it the champion in MLflow",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "version": Param(type="integer", minimum=1, description="The version in model_gov, as the page Model approval shows it (not the number in MLflow)"),
        "activate": Param(False, type="boolean", description="Off: check the approval and the file only. On: activate it; the version that is active now steps down"),
    },
    tags=["uc6", "ml", "ibm", "governance", IDENTITY],
):
    PythonOperator(
        task_id="promote", python_callable=promote, execution_timeout=timedelta(minutes=10), retries=2, retry_delay=timedelta(minutes=1),
        executor_config={"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base", env=[
            _plain("UC_OAUTH_TOKEN_URL", TOKEN_URL), _plain("UC_OAUTH_CLIENT_ID", IDENTITY), _secret("UC_OAUTH_CLIENT_SECRET", "uc-clients", IDENTITY),
            _plain("MLFLOW_URI", "http://mlflow.aml.svc.cluster.local:5000"), _plain("MODEL_GOV_HOST", "postgres.platform.svc.cluster.local"), _plain("MODEL_GOV_USER", LOGIN),
            _secret("MODEL_GOV_PASSWORD", "model-gov-db", LOGIN)])]))},
    )
