"""UC6: other thresholds for the rules of UC3 and the patterns of UC4, tried against the labels (doc 02). By hand, twice:

  mode try       every set of parameters of `reference/threshold_grid.yaml`, on the days before the holdout
  mode confirm   the version in use and the suggested set of each rule, on the last 8 weeks. The job refuses to do this a second time

The totals go to `gold.threshold_experiment`. No alert is written and no threshold changes: that is a pull request on `reference/`. Runs as svc-eval.
"""
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG, Param
from kubernetes.client import models as k8s

from aml_common.bronze_dag import NAMESPACE
from aml_common.spark_app import FEW_FILES_CONF, spark_application

IDENTITY = "svc-eval"
TASK_POD = {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base")]))}

with DAG(
    dag_id="try_thresholds",
    description="UC6: other thresholds for the rules, against the labels",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"mode": Param("try", type="string", enum=["try", "confirm"], description="try: all sets, before the holdout. confirm: the suggested ones on the holdout, once")},
    tags=["gold", "uc6", IDENTITY],
):
    SparkKubernetesOperator(
        task_id="try_thresholds",
        namespace=NAMESPACE,
        template_spec=spark_application(
            name="try-thresholds-{{ dag_run.run_after | ds_nodash }}", identity=IDENTITY, main_file="local:///opt/aml/try_thresholds.py",
            arguments=["{{ params.mode }}", "amlgentex", "--run-id", "{{ run_id }}"], catalogs=("aml_amlgentex", "aml_labels"), spark_conf=FEW_FILES_CONF,
            driver_memory="2g", executor_cores=2, executor_memory="3g",
        ),
        random_name_suffix=False, get_logs=True, pool="spark", executor_config=TASK_POD,
    )
