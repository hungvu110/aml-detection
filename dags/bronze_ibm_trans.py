"""Landing to bronze for the IBM transactions, one DAG for each variant (doc 08 s2.3, s3.1; docs/eng/10-handoff-spark-ingestion-en.md).

Day D:  wait for the manifest of D in aml-landing  ->  Spark job `landing_to_bronze.py` (identity svc-pipeline)  ->  partition
(ingest_date = D, variant = V) of `aml_ibm.bronze.trans` replaced. Re-running a day never duplicates rows.

The DAGs are paused when they first appear. Unpause a variant only when its landing days exist: `catchup` then runs every day from the
first one to the last, in order, one at a time (`max_active_runs=1`, and the pool `spark` has one slot).
"""
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG
from kubernetes.client import models as k8s

from aml_common import landing
from aml_common.spark_app import MINIO_ENDPOINT, spark_application

IDENTITY = "svc-pipeline"
NAMESPACE = "aml"


def _plain(name: str, value: str) -> k8s.V1EnvVar:
    return k8s.V1EnvVar(name=name, value=value)


def _pod(env: list[k8s.V1EnvVar] | None = None) -> dict:
    # The task pod runs as the ServiceAccount of the identity (doc 08 s3.2); the admission policy lets it read only the key of that name.
    return {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base", env=env)]))}


SENSOR_POD = _pod([
    _plain("AWS_ENDPOINT_URL", MINIO_ENDPOINT), _plain("AWS_ACCESS_KEY_ID", IDENTITY),
    k8s.V1EnvVar(name="AWS_SECRET_ACCESS_KEY", value_from=k8s.V1EnvVarSource(secret_key_ref=k8s.V1SecretKeySelector(name="minio-users", key=IDENTITY))),
])
SPARK_POD = _pod()


def build_dag(variant: str, first_day: str, last_day: str) -> DAG:
    suffix = landing.dag_suffix(variant)
    dag_id = f"bronze_ibm_trans_{suffix}"
    with DAG(
        dag_id=dag_id,
        description=f"IBM transactions, variant {variant}: landing to bronze, one day at a time",
        schedule="@daily",
        start_date=datetime.fromisoformat(first_day),
        end_date=datetime.fromisoformat(last_day),
        catchup=True,
        max_active_runs=1,
        tags=["bronze", "ibm", IDENTITY],
    ) as dag:
        wait = PythonSensor(
            task_id="wait_manifest",
            python_callable=landing.manifest_ready,
            op_kwargs={"prefix": landing.day_prefix("ibm", "trans", "{{ ds }}", variant)},
            mode="reschedule",   # frees the slot between two looks
            poke_interval=60,
            timeout=6 * 3600,
            executor_config=SENSOR_POD,
        )
        load = SparkKubernetesOperator(
            task_id="load",
            namespace=NAMESPACE,
            # <dag>-<task>-<ds_nodash> (doc 08 s3.6); Kubernetes names have no underscores
            template_spec=spark_application(
                name=f"{dag_id.replace('_', '-')}-load-{{{{ ds_nodash }}}}",
                identity=IDENTITY,
                main_file="local:///opt/aml/landing_to_bronze.py",
                arguments=["ibm", "trans", "{{ ds }}", "--variant", variant, "--run-id", "{{ run_id }}"],
                catalogs=("aml_ibm",),
                driver_memory="2g", executors=2, executor_cores=2, executor_memory="3g",
            ),
            random_name_suffix=False,
            get_logs=True,
            pool="spark",  # 1 slot: no two Spark jobs at once on a laptop (doc 08 s3.2)
            executor_config=SPARK_POD,
        )
        wait >> load
    return dag


for _variant, (_first, _last) in landing.IBM_VARIANTS.items():
    globals()[f"bronze_ibm_trans_{landing.dag_suffix(_variant)}"] = build_dag(_variant, _first, _last)
