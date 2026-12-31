"""DAGs of the daily features (doc 03 `features`, doc 08 s3.1), phase A: `account_daily_agg` and the state `account_counterparty`. Imports Airflow.

`build_features_daily_dag` makes the DAG of one source: for each day D one Spark job reads the silver `transaction` and `account_edge_daily` of D and
the pairs seen before D, and replaces day D of `account_daily_agg` (business_date) and of `account_counterparty` (first_date). It waits (a sensor that frees its worker) until the daily
silver DAG of the source (`silver_daily_<source>`, which writes `account_edge_daily`) has finished day D. The days run in order, one at a time,
because a pair is new on day D only if no earlier day saw it. The job runs without the catalog `aml_labels` (doc 08 principle 3: no path for labels into
features).
"""
from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import DAG

from aml_common.bronze_dag import IDENTITY, NAMESPACE, RETRY, SPARK_POD
from aml_common.silver_dag import daily_task_id
from aml_common.spark_app import FEW_FILES_CONF, spark_application


def features_task_id(source: str) -> str:
    return f"features_daily_{source}"


def features_job_name(source: str) -> str:
    """The name of the SparkApplication without its date: `features-daily-ibm`."""
    return f"features-daily-{source}"


def features_arguments(source: str) -> list[str]:
    return [source, "{{ ds }}", "--run-id", "{{ run_id }}"]


def features_catalogs(source: str) -> tuple[str, ...]:
    """Silver and features of the source, and the quality results of the gate. Never `aml_labels`."""
    return (f"aml_{source}", "aml_analysis")


def build_features_daily_dag(*, dag_id: str, description: str, source: str, first_day: str, last_day: str, tags: list[str] | None = None,
                             driver_memory: str = "2g", executor_memory: str = "3g") -> DAG:
    """The same days as the daily silver DAG of the source, one at a time, paused when it first appears."""
    with DAG(dag_id=dag_id, description=description, schedule="@daily", start_date=datetime.fromisoformat(first_day), end_date=datetime.fromisoformat(last_day),
             catchup=True, max_active_runs=1, default_args=RETRY, tags=tags or ["features", source, IDENTITY]) as dag:
        wait = ExternalTaskSensor(
            task_id="wait_for_daily",
            external_dag_id=f"silver_daily_{source}",
            external_task_id=daily_task_id(source),
            mode="reschedule", poke_interval=300, timeout=int(timedelta(days=7).total_seconds()),
        )
        job = SparkKubernetesOperator(
            task_id=features_task_id(source),
            depends_on_past=True,   # a failed day stops the days after it, which would take its pairs for new; clear it and they go on
            namespace=NAMESPACE,
            template_spec=spark_application(
                name=features_job_name(source) + "-{{ ds_nodash }}",
                identity=IDENTITY,
                main_file="local:///opt/aml/silver_to_features.py",
                arguments=features_arguments(source),
                catalogs=features_catalogs(source),
                spark_conf=FEW_FILES_CONF,
                driver_memory=driver_memory, executor_cores=2, executor_memory=executor_memory,
            ),
            random_name_suffix=False,
            get_logs=True,
            pool="spark",
            executor_config=SPARK_POD,
        )
        wait >> job
    return dag
