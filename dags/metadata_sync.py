"""Brings DataHub up to date with the tables, their contracts, the glossary, the lineage and the last quality results (doc 08 s8.7).

Runs as svc-metadata, which sees names and columns in Unity Catalog and reads one table, `dq_result`. A Python task, no Spark. No job of the
pipeline waits for it: if it fails, DataHub shows what it knew before. What it does is in aml_common/metadata_sync.py.
"""
import time
from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from kubernetes.client import models as k8s

from aml_common import metadata_sync
from aml_common.spark_app import MINIO_ENDPOINT, TOKEN_URL, UC_URI

IDENTITY = "svc-metadata"
DATAHUB_GMS_URI = "http://datahub-datahub-gms.aml.svc.cluster.local:8080"


def _plain(name: str, value: str) -> k8s.V1EnvVar:
    return k8s.V1EnvVar(name=name, value=value)


def _secret(name: str, secret: str, key: str = IDENTITY) -> k8s.V1EnvVar:
    # the admission policy lets this pod read from uc-clients and minio-users only the key that has the name of its own ServiceAccount
    return k8s.V1EnvVar(name=name, value_from=k8s.V1EnvVarSource(secret_key_ref=k8s.V1SecretKeySelector(name=secret, key=key)))


TASK_POD = {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base", env=[
    _plain("UC_URI", UC_URI), _plain("UC_OAUTH_TOKEN_URL", TOKEN_URL), _plain("UC_OAUTH_CLIENT_ID", IDENTITY),
    _plain("AWS_ENDPOINT_URL", MINIO_ENDPOINT), _plain("AWS_ACCESS_KEY_ID", IDENTITY), _plain("DATAHUB_GMS_URI", DATAHUB_GMS_URI),
    _secret("UC_OAUTH_CLIENT_SECRET", "uc-clients"), _secret("AWS_SECRET_ACCESS_KEY", "minio-users"),
    _secret("DATAHUB_SYSTEM_SECRET", "datahub-auth-secrets", "system_client_secret"),
])]))}


def run() -> dict[str, int]:
    return metadata_sync.main(int(time.time() * 1000))


with DAG(
    dag_id="metadata_sync",
    description="Bring DataHub up to date with Unity Catalog, the contracts and the quality results",
    schedule="@daily",  # idempotent: the same catalogue whatever the number of runs
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["governance", IDENTITY],
):
    PythonOperator(task_id="sync", python_callable=run, executor_config=TASK_POD, execution_timeout=timedelta(minutes=15))
