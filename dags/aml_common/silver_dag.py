"""DAGs of the bronze to silver jobs (doc 03, doc 08 s3.1). Imports Airflow.

`build_silver_static_dag` makes the DAG of the silver tables that come from the static bronze sets (`account`, `account_ext`, `bank`): one Spark
job for each source, run by hand (no schedule), one at a time (the pool `spark` has one slot). Re-running replaces the tables with the same rows.
"""
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG

from aml_common.bronze_dag import IDENTITY, NAMESPACE, SPARK_POD
from aml_common.spark_app import spark_application


def static_task_id(source: str) -> str:
    return f"silver_static_{source}"


def static_job_name(source: str) -> str:
    """The name of the SparkApplication without its date: `silver-static-ibm`."""
    return f"silver-static-{source}"


def static_arguments(source: str, business_date: str, task_id: str) -> list[str]:
    """The run id is the DAG run and the task: the quality results are replaced by table, day and run id."""
    return [source, business_date, "--run-id", "{{ run_id }}:" + task_id]


def build_silver_static_dag(*, dag_id: str, description: str, sources: list[str], tags: list[str] | None = None) -> DAG:
    with DAG(dag_id=dag_id, description=description, schedule=None, start_date=datetime(2026, 1, 1), catchup=False, max_active_runs=1,
             tags=tags or ["silver", "static", IDENTITY]) as dag:
        for source in sources:
            task_id = static_task_id(source)
            SparkKubernetesOperator(
                task_id=task_id,
                namespace=NAMESPACE,
                template_spec=spark_application(
                    name=static_job_name(source) + "-{{ dag_run.run_after | ds_nodash }}",
                    identity=IDENTITY,
                    main_file="local:///opt/aml/bronze_to_silver_static.py",
                    arguments=static_arguments(source, "{{ dag_run.run_after | ds }}", task_id),
                    catalogs=(f"aml_{source}", "aml_analysis"),  # the bronze and silver tables, and the quality results of the gate
                    driver_memory="2g", executors=2, executor_cores=2, executor_memory="3g",
                ),
                random_name_suffix=False,
                get_logs=True,
                pool="spark",
                executor_config=SPARK_POD,
            )
    return dag
