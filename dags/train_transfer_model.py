"""UC6, step 2: trains the model that scores the ACH transfers of IBM, and says in its log what it is worth beside the rules. By hand.

One Spark job (`processing/src/aml_processing/transfer_model_job.py`): it learns from 29 August to 15 September and is judged on 16 to 30 September, by the cases it
was kept from. It writes no table and no model, and in mode `try` reads no label after September. Mode `confirm` looks at 1 October to 5 November with what `final` in
`reference/transfer_model.yaml` fixed before, once: the job refuses when the file has the day of a look. Runs as svc-mlops, which reads the features and the labels and nothing else.
"""
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG, Param
from kubernetes.client import models as k8s

from aml_common.bronze_dag import NAMESPACE
from aml_common.rules_dag import MANY_PARTS_CONF
from aml_common.spark_app import spark_application

IDENTITY = "svc-mlops"
TASK_POD = {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base")]))}
# the model is trained in Python, beside the JVM of the driver: its memory is the overhead and not the heap
TRAIN_CONF = {**MANY_PARTS_CONF, "spark.driver.memoryOverhead": "3g"}

with DAG(
    dag_id="train_transfer_model",
    description="UC6: the model that scores the ACH transfers of IBM, trained and judged beside the rules",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"mode": Param("try", type="string", enum=["try", "confirm"], description="try: on 16 to 30 September. confirm: what was fixed, on the holdout, once")},
    tags=["uc6", "ml", "ibm", IDENTITY],
):
    SparkKubernetesOperator(
        task_id="train_transfer_model",
        namespace=NAMESPACE,
        template_spec=spark_application(
            name="train-transfer-model-{{ dag_run.run_after | ds_nodash }}", identity=IDENTITY, main_file="local:///opt/aml/train_transfer_model.py",
            arguments=["{{ params.mode }}", "--run-id", "{{ run_id }}"], catalogs=("aml_ibm", "aml_labels"), spark_conf=TRAIN_CONF,
            driver_memory="2g", executor_cores=2, executor_memory="3g",
        ),
        random_name_suffix=False, get_logs=True, pool="spark", executor_config=TASK_POD,
    )
