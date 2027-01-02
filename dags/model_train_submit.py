"""UC6, step 3, and document 07: trains the model that `final` of reference/transfer_model.yaml fixed, puts it into MLflow, and submits it to its validator. By hand.

Two tasks as svc-mlops. The Spark job trains (`processing/src/aml_processing/transfer_release.py`) and stores the file with its report; it reads no label after the last
day that the model learns from. The second task reads the file back, takes its hash, and with `submit` on makes the version in MLflow and in `model_gov` (Postgres), status
SUBMITTED. It cannot validate: its login has no right to. With `submit` off, the default, it only says which version has this very file: that is how it is trained again for a validator. Only an administrator of Airflow can run it, for an analyst or a validator.
"""
from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param
from kubernetes.client import models as k8s

from aml_common import model_submit
from aml_common.bronze_dag import NAMESPACE
from aml_common.rules_dag import MANY_PARTS_CONF
from aml_common.spark_app import TOKEN_URL, spark_application

IDENTITY, LOGIN = "svc-mlops", "model_developer"
MLFLOW = "http://mlflow.aml.svc.cluster.local:5000"


def _plain(name: str, value: str) -> k8s.V1EnvVar:
    return k8s.V1EnvVar(name=name, value=value)


def _secret(name: str, secret: str, key: str) -> k8s.V1EnvVar:
    return k8s.V1EnvVar(name=name, value_from=k8s.V1EnvVarSource(secret_key_ref=k8s.V1SecretKeySelector(name=secret, key=key)))


def _pod(env: list | None = None) -> dict:
    return {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base", env=env)]))}


def submit(run_id: str, params: dict, dag_run, **_) -> dict:
    return model_submit.main(run_id, params["submit"], params["developer"], getattr(dag_run, "triggering_user_name", None) or "unknown")


with DAG(
    dag_id="model_train_submit",
    description="UC6 and doc 07: train the fixed transfer model of IBM, store it in MLflow, and submit it to its validator",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "submit": Param(False, type="boolean", description="Off: train and compare the hash only. On: submit it to the validator"),
        "developer": Param(None, type=["null", "string"], pattern=r"^[a-z][a-z0-9._-]{1,62}$", description="With submit on: whose model it is (user name of Keycloak). This person cannot validate it"),
    },
    tags=["uc6", "ml", "ibm", "governance", IDENTITY],
):
    train = SparkKubernetesOperator(
        task_id="train",
        namespace=NAMESPACE,
        template_spec=spark_application(
            name="model-train-submit-{{ dag_run.run_after | ds_nodash }}", identity=IDENTITY, main_file="local:///opt/aml/train_transfer_model.py",
            arguments=["release", "--run-id", "{{ run_id }}", "--mlflow", MLFLOW], catalogs=("aml_ibm", "aml_labels"),
            # the model is trained in Python, beside the JVM of the driver: its memory is the overhead and not the heap
            spark_conf={**MANY_PARTS_CONF, "spark.driver.memoryOverhead": "3g"}, driver_memory="2g", executor_cores=2, executor_memory="3g",
        ),
        random_name_suffix=False, get_logs=True, pool="spark", executor_config=_pod(),
    )
    hand_over = PythonOperator(
        task_id="submit", python_callable=submit, execution_timeout=timedelta(minutes=10), retries=2, retry_delay=timedelta(minutes=1),
        executor_config=_pod([
            _plain("UC_OAUTH_TOKEN_URL", TOKEN_URL), _plain("UC_OAUTH_CLIENT_ID", IDENTITY), _secret("UC_OAUTH_CLIENT_SECRET", "uc-clients", IDENTITY),
            _plain("MLFLOW_URI", MLFLOW), _plain("MODEL_GOV_HOST", "postgres.platform.svc.cluster.local"), _plain("MODEL_GOV_USER", LOGIN),
            _secret("MODEL_GOV_PASSWORD", "model-gov-db", LOGIN)]),
    )
    train >> hand_over
