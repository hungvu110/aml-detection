"""UC2: the names of the accounts against the sanctions and PEP list (doc 02). By hand: the accounts do not change here, and a new list is a new run.

load_watchlist (svc-pipeline) puts the snapshot that is in landing in `aml_shared.reference.watchlist_entity`; then one screening for each source (svc-screen,
which may read the names) writes `gold.screening_hit`. Parameter `business_date`: the day of landing that holds the snapshot, and the day of the hits.
The thresholds: `reference/screening.yaml`.
"""
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG, Param
from kubernetes.client import models as k8s

from aml_common.bronze_dag import NAMESPACE
from aml_common.spark_app import spark_application

SOURCES = ("amlgentex", "ibm")
DAY = "{{ params.business_date }}"


def _pod(identity: str) -> dict:
    return {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=identity, containers=[k8s.V1Container(name="base")]))}


def _job(task_id: str, identity: str, main_file: str, arguments: list[str], catalogs: tuple[str, ...]) -> SparkKubernetesOperator:
    return SparkKubernetesOperator(
        task_id=task_id,
        namespace=NAMESPACE,
        template_spec=spark_application(
            name=task_id.replace("_", "-") + "-{{ dag_run.run_after | ds_nodash }}", identity=identity, main_file=f"local:///opt/aml/{main_file}",
            arguments=[*arguments, "--run-id", "{{ run_id }}"], catalogs=catalogs, driver_memory="2g", executor_cores=2, executor_memory="3g",
        ),
        random_name_suffix=False, get_logs=True, pool="spark", executor_config=_pod(identity),
    )


with DAG(
    dag_id="screening",
    description="UC2: customer names against the sanctions and PEP list",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"business_date": Param("2025-01-01", type="string", format="date", description="Day of landing that holds the snapshot, and day of the hits")},
    tags=["gold", "uc2", "svc-pipeline", "svc-screen"],
):
    load = _job("load_watchlist", "svc-pipeline", "load_watchlist.py", [DAY], ("aml_shared", "aml_analysis"))
    for source in SOURCES:
        # never aml_labels, which has the answers (screening_truth)
        load >> _job(f"screen_{source}", "svc-screen", "screen_names.py", [source, DAY], (f"aml_{source}", "aml_shared"))
