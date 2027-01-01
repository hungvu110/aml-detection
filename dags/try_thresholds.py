"""UC6: other thresholds for the rules of UC3 and the patterns of UC4, tried against the labels (doc 02). By hand, twice:

  mode try       every set of parameters of `reference/threshold_grid.yaml`, on the days before the holdout
  mode confirm   the version in use and the suggested set of each rule, on the last 8 weeks. The job refuses to do this a second time

`try_thresholds_ibm` does the same for the rules of IBM, with `reference/threshold_grid_ibm.yaml`: two months instead of ten, and a part of the accounts.

The totals go to `gold.threshold_experiment`. No alert is written and no threshold changes: that is a pull request on `reference/`. Runs as svc-eval.
"""
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG, Param
from kubernetes.client import models as k8s

from aml_common.bronze_dag import NAMESPACE
from aml_common.rules_dag import MANY_PARTS_CONF
from aml_common.spark_app import FEW_FILES_CONF, spark_application

IDENTITY = "svc-eval"
TASK_POD = {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base")]))}

MODE = Param("try", type="string", enum=["try", "confirm"], description="try: all sets, before the holdout. confirm: the suggested ones on the holdout, once")


def _job(task_id: str, source: str, spark_conf: dict[str, str], driver_memory: str) -> SparkKubernetesOperator:
    return SparkKubernetesOperator(
        task_id=task_id,
        namespace=NAMESPACE,
        template_spec=spark_application(
            name=task_id.replace("_", "-") + "-{{ dag_run.run_after | ds_nodash }}", identity=IDENTITY, main_file="local:///opt/aml/try_thresholds.py",
            arguments=["{{ params.mode }}", source, "--run-id", "{{ run_id }}"], catalogs=(f"aml_{source}", "aml_labels"), spark_conf=spark_conf,
            driver_memory=driver_memory, executor_cores=2, executor_memory="3g",
        ),
        random_name_suffix=False, get_logs=True, pool="spark", executor_config=TASK_POD,
    )


with DAG(
    dag_id="try_thresholds",
    description="UC6: other thresholds for the rules, against the labels",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"mode": MODE},
    tags=["gold", "uc6", IDENTITY],
):
    _job("try_thresholds", "amlgentex", FEW_FILES_CONF, "2g")


with DAG(
    dag_id="try_thresholds_ibm",
    description="UC6: other thresholds for the rules on IBM, against the labels, for the most cases under a limit of alerts",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"mode": MODE},
    tags=["gold", "uc6", "ibm", IDENTITY],
):
    _job("try_thresholds_ibm", "ibm", MANY_PARTS_CONF, "3g")
