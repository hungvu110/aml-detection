"""The transfer model on trial beside the rules (documents 07 and 08): one day of ACH transfers of IBM at a time, by the version that is `champion` in MLflow.

One Spark job a day (`processing/src/aml_processing/transfer_scoring.py`) writes alerts of the detector ML to `gold.alert_raw`, and all of them are `is_shadow`: nobody
works on them. It runs as svc-detect without the catalog `aml_labels`, and may only read in MLflow. Paused when it first appears.

Seven days to begin with. They say whether it runs every day, how many alerts it makes and how many the rules make too. They do not say how good it is: 1 October to
5 November was its holdout, and that is used up. It shares the pool `spark` of one slot with the rules, so the two never write `alert_raw` at the same time.
"""
from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import DAG

from aml_common.bronze_dag import NAMESPACE
from aml_common.rules_dag import IDENTITY, MANY_PARTS_CONF, TASK_POD, rules_catalogs
from aml_common.spark_app import MLFLOW_URI, spark_application


def month_of(logical_date, **_):
    """The run of features_ach_ibm that makes the day."""
    return [logical_date.replace(day=1)]


with DAG(
    dag_id="score_transfers_ibm",
    description="IBM: the transfer model on trial beside the rules, one day at a time; its alerts are marked and nobody works on them",
    schedule="@daily",
    start_date=datetime(2022, 10, 30),
    end_date=datetime(2022, 11, 5),
    catchup=True,
    max_active_runs=1,
    tags=["gold", "uc6", "ml", "ibm", IDENTITY],
):
    wait = ExternalTaskSensor(
        task_id="wait_for_features", external_dag_id="features_ach_ibm", external_task_id="features_ach_ibm", execution_date_fn=month_of,
        mode="reschedule", poke_interval=300, timeout=int(timedelta(days=7).total_seconds()),
    )
    score = SparkKubernetesOperator(
        task_id="score_transfers",
        namespace=NAMESPACE,
        template_spec=spark_application(
            name="score-transfers-ibm-{{ ds_nodash }}", identity=IDENTITY, main_file="local:///opt/aml/score_transfers.py",
            arguments=["{{ ds }}", "--run-id", "{{ run_id }}", "--mlflow", MLFLOW_URI], catalogs=rules_catalogs("ibm"),
            # the day is scored in Python, beside the JVM of the driver
            spark_conf={**MANY_PARTS_CONF, "spark.driver.memoryOverhead": "2g"}, driver_memory="2g", executor_cores=2, executor_memory="3g",
        ),
        random_name_suffix=False, get_logs=True, pool="spark", executor_config=TASK_POD,
    )
    wait >> score
