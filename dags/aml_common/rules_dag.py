"""DAG of the risk tiers of UC1, the rules of UC3 and the graph patterns of UC4 (doc 02, doc 08 s3.1). Imports Airflow.

`build_rules_dag` makes the DAG of one source: for each month one Spark job scores the customers (`gold.customer_risk_daily`), because rule R5 lowers its
thresholds for those of high risk. R5 looks at the day before, so the first day of a month needs the last of the month before: months run in their order. Then
one job runs the rules on the month and replaces its alerts in `gold.alert_raw`. It
waits (a sensor that frees its worker) until the features DAG of the source has finished every day of the month, because rule R3 needs the pairs of
accounts first seen on each. A day of the features that failed is repaired by running it **and the days after it** again: they took its pairs for new. A month and not a day, because the history is loaded once: 12 jobs instead of 365. It runs as svc-detect, without
the catalog `aml_labels`: the detection never sees a label (doc 06 s4.2).

After the rules a second job looks for the graph patterns of the same month (`gold.graph_pattern_hit`, and its alerts). One after the other, not beside each
other as document 02 first said: both write `alert_raw`, and two drivers that write one Delta table on S3 at the same time can lose a commit.
"""
from calendar import monthrange
from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import DAG
from kubernetes.client import models as k8s

from aml_common.bronze_dag import NAMESPACE
from aml_common.features_dag import features_task_id
from aml_common.spark_app import FEW_FILES_CONF, spark_application

IDENTITY = "svc-detect"
TASK_POD = {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base")]))}


def job_name(task_id: str, source: str) -> str:
    """The name of the SparkApplication without its month: `detect-rules-amlgentex`."""
    return f"{task_id.replace('_', '-')}-{source}"


def job_arguments(source: str) -> list[str]:
    """The month is that of `ds`, the first day of the month."""
    return [source, "{{ ds[:7] }}", "--run-id", "{{ run_id }}"]


def rules_catalogs(source: str) -> tuple[str, ...]:
    """Silver, features and gold of the source. Never `aml_labels`."""
    return (f"aml_{source}",)


def days_of_month(logical_date, **_):
    """The features runs that the month waits for: all its days, or a failed day in the middle would go unseen."""
    return [logical_date.replace(day=day) for day in range(1, monthrange(logical_date.year, logical_date.month)[1] + 1)]


def _job(task_id: str, source: str) -> SparkKubernetesOperator:
    """The task `x` runs the file `x.py` of the image."""
    return SparkKubernetesOperator(
        task_id=task_id,
        namespace=NAMESPACE,
        template_spec=spark_application(
            name=job_name(task_id, source) + "-{{ ds_nodash[:6] }}",
            identity=IDENTITY,
            main_file=f"local:///opt/aml/{task_id}.py",
            arguments=job_arguments(source),
            catalogs=rules_catalogs(source),
            spark_conf=FEW_FILES_CONF,
            driver_memory="2g", executor_cores=2, executor_memory="3g",
        ),
        random_name_suffix=False,
        get_logs=True,
        pool="spark",
        executor_config=TASK_POD,
    )


def build_rules_dag(*, dag_id: str, description: str, source: str, first_day: str, last_day: str) -> DAG:
    """One month at a time, paused when it first appears. The first day must be the first of a month."""
    with DAG(dag_id=dag_id, description=description, schedule="@monthly", start_date=datetime.fromisoformat(first_day), end_date=datetime.fromisoformat(last_day),
             catchup=True, max_active_runs=1, tags=["gold", "uc1", "uc3", "uc4", source, IDENTITY]) as dag:
        wait = ExternalTaskSensor(
            task_id="wait_for_features",
            external_dag_id=f"features_daily_{source}",
            external_task_id=features_task_id(source),
            execution_date_fn=days_of_month,
            mode="reschedule", poke_interval=300, timeout=int(timedelta(days=7).total_seconds()),
        )
        wait >> _job("score_customers", source) >> _job("detect_rules", source) >> _job("detect_graph", source)
    return dag
