"""Creates the tables of the data contracts in Unity Catalog (doc 08 s8.2), as the identity svc-schema.

The definitions come from dags/aml_common/generated/tables.json, which governance/ddl.py writes from contracts/ and CI checks.
The identity may create tables and nothing else: no SELECT or MODIFY in the catalog, and in MinIO only the first commit of a log.
"""
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from kubernetes.client import models as k8s

from aml_common import uc_apply
from aml_common.spark_app import MINIO_ENDPOINT, TOKEN_URL, UC_URI

IDENTITY = "svc-schema"


def _plain(name: str, value: str) -> k8s.V1EnvVar:
    return k8s.V1EnvVar(name=name, value=value)


def _secret(name: str, secret: str) -> k8s.V1EnvVar:
    # the admission policy lets this pod read only the key that has the name of its own ServiceAccount
    return k8s.V1EnvVar(name=name, value_from=k8s.V1EnvVarSource(secret_key_ref=k8s.V1SecretKeySelector(name=secret, key=IDENTITY)))


TASK_POD = {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base", env=[
    _plain("UC_URI", UC_URI), _plain("UC_OAUTH_TOKEN_URL", TOKEN_URL), _plain("UC_OAUTH_CLIENT_ID", IDENTITY),
    _plain("AWS_ENDPOINT_URL", MINIO_ENDPOINT), _plain("AWS_ACCESS_KEY_ID", IDENTITY),
    _secret("UC_OAUTH_CLIENT_SECRET", "uc-clients"), _secret("AWS_SECRET_ACCESS_KEY", "minio-users"),
])]))}

with DAG(
    dag_id="schema_apply",
    description="Create the tables of the data contracts in Unity Catalog",
    schedule="@daily",  # idempotent: an existing table that matches its contract is left alone
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["governance", IDENTITY],
):
    PythonOperator(task_id="apply", python_callable=uc_apply.main, executor_config=TASK_POD)
