"""One DAG that loads one landing dataset into its bronze table, a day at a time (doc 08 s2.3, s3.1).

Day D:  wait for the manifest of D in aml-landing  ->  Spark job `landing_to_bronze.py` (identity svc-pipeline)  ->  the partition of D of the
bronze table replaced. Re-running a day never duplicates rows. Used by `bronze_ibm_trans.py` and `bronze_amlgentex_tx_log.py`; imports Airflow.

The DAGs are paused when they first appear. Unpause one only when its landing days exist: `catchup` then runs every day from the first one to
the last, in order, one at a time (`max_active_runs=1`, and the pool `spark` has one slot).
"""
from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.exceptions import AirflowSkipException
from airflow.sdk import DAG
from kubernetes.client import models as k8s

from aml_common import landing
from aml_common.spark_app import MINIO_ENDPOINT, spark_application

IDENTITY = "svc-pipeline"
NAMESPACE = "aml"
# For every DAG that loads day after day. The first thing a task pod does is fetch the code from GitHub, and a short loss of the network ended a day for good.
RETRY = {"retries": 2, "retry_delay": timedelta(minutes=2)}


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


def wait_for_day(source: str, dataset: str, ds: str, variant: str | None = None) -> bool:
    """The sensor: true when the manifest of day `ds` is there; a day with no data (see landing.day_ready) ends the run as skipped."""
    try:
        return landing.day_ready(source, dataset, ds, variant)
    except landing.DayNotDropped as gap:
        raise AirflowSkipException(str(gap)) from gap


def build_bronze_dag(*, dag_id: str, description: str, source: str, dataset: str, catalog: str, first_day: str, last_day: str,
                     variant: str | None = None, tags: list[str] | None = None) -> DAG:
    with DAG(
        dag_id=dag_id,
        description=description,
        schedule="@daily",
        start_date=datetime.fromisoformat(first_day),
        end_date=datetime.fromisoformat(last_day),
        catchup=True,
        max_active_runs=1,
        default_args=RETRY,
        tags=tags or ["bronze", source, IDENTITY],
    ) as dag:
        wait = PythonSensor(
            task_id="wait_manifest",
            python_callable=wait_for_day,
            op_kwargs={"source": source, "dataset": dataset, "ds": "{{ ds }}", "variant": variant},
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
                arguments=[source, dataset, "{{ ds }}", *(["--variant", variant] if variant else []), "--run-id", landing.daily_run_id(variant)],
                catalogs=(catalog, "aml_analysis"),  # the table, and the quality results of the gate
                driver_memory="2g", executor_cores=2, executor_memory="3g",
            ),
            random_name_suffix=False,
            get_logs=True,
            pool="spark",  # 1 slot: no two Spark jobs at once on a laptop (doc 08 s3.2)
            executor_config=SPARK_POD,
        )
        wait >> load
    return dag


def build_static_dag(*, dag_id: str, description: str, loads: list[tuple], catalogs: dict[str, str], tags: list[str] | None = None) -> DAG:
    """One DAG that loads static sets, one Spark job each, run by hand (no schedule): `loads` are (source, dataset, business_date, variant).

    The file of a static set is already in landing, so there is no sensor. The names come from `run_after`, not from `ds_nodash`: a run
    triggered by hand has no logical date in Airflow 3. The pool `spark` makes the jobs run one at a time.
    """
    with DAG(dag_id=dag_id, description=description, schedule=None, start_date=datetime(2026, 1, 1), catchup=False, max_active_runs=1,
             tags=tags or ["bronze", "static", IDENTITY]) as dag:
        for source, dataset, business_date, variant in loads:
            task_id = landing.static_task_id(source, dataset, variant)
            SparkKubernetesOperator(
                task_id=task_id,
                namespace=NAMESPACE,
                template_spec=spark_application(
                    name=landing.static_job_name(source, dataset, variant) + "-{{ dag_run.run_after | ds_nodash }}",
                    identity=IDENTITY,
                    main_file="local:///opt/aml/landing_to_bronze.py",
                    arguments=[source, dataset, business_date, *(["--variant", variant] if variant else []), "--run-id", landing.static_run_id(task_id)],
                    catalogs=(catalogs[source], "aml_analysis"),
                    driver_memory="2g", executor_cores=2, executor_memory="3g",
                ),
                random_name_suffix=False,
                get_logs=True,
                pool="spark",
                executor_config=SPARK_POD,
            )
    return dag
