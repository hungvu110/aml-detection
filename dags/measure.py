"""UC6: how many of the alerts of UC2, UC3 and UC4 were right, against the labels (doc 02). By hand, after the detection has run again.

`measure_rules` writes `gold.rule_performance`, `gold.typology_coverage` and `gold.fp_by_normal_pattern` for each month of the range and for the whole;
`measure_screening_<source>` writes `gold.screening_performance`. The DAG `measure_rules_ibm` does the same for the rules on IBM, each data set alone: it has other
days, and takes longer. They run as svc-eval, the identity that may read `aml_labels` and may write nothing that the
detection reads. They change no threshold.
"""
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG, Param
from kubernetes.client import models as k8s

from aml_common import landing
from aml_common.bronze_dag import NAMESPACE
from aml_common.rules_dag import MANY_PARTS_CONF
from aml_common.spark_app import FEW_FILES_CONF, spark_application

IDENTITY = "svc-eval"
TASK_POD = {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base")]))}
FIRST, LAST = landing.AMLGENTEX_TX_LOG_DAYS


def _job(task_id: str, source: str, arguments: list[str], spark_conf: dict[str, str] = FEW_FILES_CONF, driver_memory: str = "2g") -> SparkKubernetesOperator:
    return SparkKubernetesOperator(
        task_id=task_id,
        namespace=NAMESPACE,
        template_spec=spark_application(
            name=task_id.replace("_", "-") + "-{{ dag_run.run_after | ds_nodash }}", identity=IDENTITY, main_file="local:///opt/aml/measure.py",
            arguments=[*arguments, "--run-id", "{{ run_id }}"], catalogs=(f"aml_{source}", "aml_labels"), spark_conf=spark_conf,
            driver_memory=driver_memory, executor_cores=2, executor_memory="3g",
        ),
        random_name_suffix=False, get_logs=True, pool="spark", executor_config=TASK_POD,
    )


with DAG(
    dag_id="measure",
    description="UC6: the alerts against the labels, precision and recall",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "first_day": Param(FIRST, type="string", format="date", description="First day of the alerts to measure"),
        "last_day": Param(LAST, type="string", format="date", description="Last day of the alerts to measure"),
        "screening_day": Param("2025-01-01", type="string", format="date", description="Day of the screening to measure"),
    },
    tags=["gold", "uc6", IDENTITY],
):
    _job("measure_rules_amlgentex", "amlgentex", ["rules", "amlgentex", "{{ params.first_day }}", "{{ params.last_day }}"])
    for source in ("amlgentex", "ibm"):
        _job(f"measure_screening_{source}", source, ["screening", source, "{{ params.screening_day }}"])


with DAG(
    dag_id="measure_rules_ibm",
    description="UC6: the alerts of the rules on IBM against the labels, each data set alone",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "first_day": Param(landing.IBM_VARIANTS["HI-Large"][0], type="string", format="date", description="First day of the alerts to measure"),
        "last_day": Param(landing.IBM_LAST_FULL_DAY, type="string", format="date", description="Last day of the alerts to measure. The rules must have run on every day"),
    },
    tags=["gold", "uc6", "ibm", IDENTITY],
):
    # three data sets, each with a comparison of its own: with 2g the driver was killed at the quality gate, over the 2.8 GiB of its pod (1 Jan 2027)
    _job("measure_rules_ibm", "ibm", ["rules", "ibm", "{{ params.first_day }}", "{{ params.last_day }}"], MANY_PARTS_CONF, driver_memory="3g")
