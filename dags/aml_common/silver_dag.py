"""DAGs of the bronze to silver jobs (doc 03, doc 08 s3.1). Imports Airflow.

`build_silver_static_dag` makes the DAG of the silver tables that come from the static bronze sets (`account`, `account_ext`, `bank`): one Spark
job for each source, run by hand (no schedule), one at a time (the pool `spark` has one slot). Re-running replaces the tables with the same rows.

`build_labels_static_dag` is the same for the label tables of the static sets (`screening_truth`, `normal_pattern`, `laundering_pattern`): it runs after the
silver static DAG, because the labels are checked against `silver.account`.

`build_silver_transaction_dag` makes the DAG of one source's transactions: for each day D one Spark job replaces day D of `transaction`,
`transaction_ext` and `txn_label`. As the bronze DAGs, it runs `catchup` over the days one at a time, and it is paused when it first appears.

`build_daily_account_dag` makes the DAG of the two daily account tables of one source (`account_edge_daily`, `account_label_daily`): for each day D one
Spark job replaces day D of both, reading the silver `transaction` and `txn_label` of that day. It waits (a sensor that frees its worker) until the
transaction DAG of the source has finished day D, so it can run over the same days at the same time.
"""
from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import DAG

from aml_common.bronze_dag import IDENTITY, NAMESPACE, RETRY, SPARK_POD
from aml_common.spark_app import FEW_FILES_CONF, spark_application


def static_task_id(source: str) -> str:
    return f"silver_static_{source}"


def static_job_name(source: str) -> str:
    """The name of the SparkApplication without its date: `silver-static-ibm`."""
    return f"silver-static-{source}"


def static_arguments(source: str, business_date: str, task_id: str) -> list[str]:
    """The run id is the DAG run and the task: the quality results are replaced by table, day and run id."""
    return [source, business_date, "--run-id", "{{ run_id }}:" + task_id]


def labels_task_id(source: str) -> str:
    return f"labels_static_{source}"


def labels_job_name(source: str) -> str:
    """The name of the SparkApplication without its date: `labels-static-ibm`."""
    return f"labels-static-{source}"


def build_silver_static_dag(*, dag_id: str, description: str, sources: list[str], tags: list[str] | None = None, task_id_of=static_task_id,
                            job_name_of=static_job_name, main_file: str = "local:///opt/aml/bronze_to_silver_static.py",
                            labels: bool = False) -> DAG:
    """One Spark job for each source. `labels` is for the job of the label tables, which also writes in `aml_labels`."""
    with DAG(dag_id=dag_id, description=description, schedule=None, start_date=datetime(2026, 1, 1), catchup=False, max_active_runs=1,
             tags=tags or ["silver", "static", IDENTITY]) as dag:
        for source in sources:
            task_id = task_id_of(source)
            SparkKubernetesOperator(
                task_id=task_id,
                namespace=NAMESPACE,
                template_spec=spark_application(
                    name=job_name_of(source) + "-{{ dag_run.run_after | ds_nodash }}",
                    identity=IDENTITY,
                    main_file=main_file,
                    arguments=static_arguments(source, "{{ dag_run.run_after | ds }}", task_id),
                    # the bronze and silver tables, the labels when the job writes them, and the quality results of the gate
                    catalogs=(f"aml_{source}", *(["aml_labels"] if labels else []), "aml_analysis"),
                    driver_memory="2g", executor_cores=2, executor_memory="3g",
                ),
                random_name_suffix=False,
                get_logs=True,
                pool="spark",
                executor_config=SPARK_POD,
            )
    return dag


def transaction_task_id(source: str) -> str:
    return f"silver_transaction_{source}"


def transaction_job_name(source: str) -> str:
    """The name of the SparkApplication without its date: `silver-transaction-ibm`."""
    return f"silver-transaction-{source}"


def transaction_arguments(source: str, variants: list[str] | None = None) -> list[str]:
    """The day is `ds`; the run id is the DAG run, which is different for every run (the quality results are replaced by table, day and run id)."""
    return [source, "{{ ds }}", "--run-id", "{{ run_id }}", *(["--variants", ",".join(variants)] if variants else [])]


def build_silver_transaction_dag(*, dag_id: str, description: str, source: str, first_day: str, last_day: str, variants: list[str] | None = None,
                                 tags: list[str] | None = None, driver_memory: str = "2g", executor_memory: str = "3g") -> DAG:
    """`variants` (IBM only) are all the variants that the tables hold: a run replaces the whole day, so it must name every one of them.
    The memory of the driver and of the executors can be raised for a source whose days are large."""
    with DAG(dag_id=dag_id, description=description, schedule="@daily", start_date=datetime.fromisoformat(first_day), end_date=datetime.fromisoformat(last_day),
             catchup=True, max_active_runs=1, default_args=RETRY, tags=tags or ["silver", source, IDENTITY]) as dag:
        SparkKubernetesOperator(
            task_id=transaction_task_id(source),
            namespace=NAMESPACE,
            template_spec=spark_application(
                name=transaction_job_name(source) + "-{{ ds_nodash }}",
                identity=IDENTITY,
                main_file="local:///opt/aml/bronze_to_silver_transaction.py",
                arguments=transaction_arguments(source, variants),
                catalogs=(f"aml_{source}", "aml_labels", "aml_analysis"),  # bronze and silver, the labels, and the quality results of the gate
                spark_conf=FEW_FILES_CONF,
                driver_memory=driver_memory, executor_cores=2, executor_memory=executor_memory,
            ),
            random_name_suffix=False,
            get_logs=True,
            pool="spark",
            executor_config=SPARK_POD,
        )
    return dag


def daily_task_id(source: str) -> str:
    return f"silver_daily_{source}"


def daily_job_name(source: str) -> str:
    """The name of the SparkApplication without its date: `silver-daily-ibm`."""
    return f"silver-daily-{source}"


def daily_arguments(source: str) -> list[str]:
    return [source, "{{ ds }}", "--run-id", "{{ run_id }}"]


def build_daily_account_dag(*, dag_id: str, description: str, source: str, first_day: str, last_day: str, tags: list[str] | None = None,
                            driver_memory: str = "2g", executor_memory: str = "3g") -> DAG:
    """The same days as the transaction DAG of the source (`silver_transaction_<source>`), one at a time, paused when it first appears."""
    with DAG(dag_id=dag_id, description=description, schedule="@daily", start_date=datetime.fromisoformat(first_day), end_date=datetime.fromisoformat(last_day),
             catchup=True, max_active_runs=1, default_args=RETRY, tags=tags or ["silver", "labels", source, IDENTITY]) as dag:
        wait = ExternalTaskSensor(
            task_id="wait_for_transaction",
            external_dag_id=f"silver_transaction_{source}",
            external_task_id=transaction_task_id(source),
            mode="reschedule", poke_interval=300, timeout=int(timedelta(days=7).total_seconds()),
        )
        job = SparkKubernetesOperator(
            task_id=daily_task_id(source),
            namespace=NAMESPACE,
            template_spec=spark_application(
                name=daily_job_name(source) + "-{{ ds_nodash }}",
                identity=IDENTITY,
                main_file="local:///opt/aml/silver_to_daily.py",
                arguments=daily_arguments(source),
                catalogs=(f"aml_{source}", "aml_labels", "aml_analysis"),  # silver, the labels, and the quality results of the gate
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
