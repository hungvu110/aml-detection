"""The features of each ACH transfer of IBM, one month at a time (UC6, step 1 of the model that scores transfers). Paused when it first appears.

For each month one Spark job (`processing/src/aml_processing/transfer_features_job.py`) reads the silver transactions of the month and of the 28 days before it, and the
pairs of `features.account_counterparty`, and replaces the days of the month in `features.ach_transfer_daily`. By the month and not by the day, because the history is
loaded once. It waits until `features_daily_ibm` has finished every day of the month, which makes the pairs. It runs as svc-pipeline without the catalog `aml_labels`.
"""
from calendar import monthrange
from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import DAG

from aml_common import landing
from aml_common.bronze_dag import IDENTITY, NAMESPACE, RETRY, SPARK_POD
from aml_common.features_dag import features_catalogs, features_task_id
from aml_common.rules_dag import MANY_PARTS_CONF
from aml_common.spark_app import spark_application

FIRST, LAST = landing.IBM_VARIANTS["HI-Large"][0], "2022-11-01"      # the month of landing.IBM_LAST_FULL_DAY: after it IBM only finishes what began


def days_of_month(logical_date, **_):
    return [logical_date.replace(day=day) for day in range(1, monthrange(logical_date.year, logical_date.month)[1] + 1)]


with DAG(
    dag_id="features_ach_ibm",
    description="IBM: the features of each ACH transfer, for the model that scores them, one month at a time",
    schedule="@monthly",
    start_date=datetime.fromisoformat(FIRST),
    end_date=datetime.fromisoformat(LAST),
    catchup=True,
    max_active_runs=1,
    default_args=RETRY,
    tags=["features", "uc6", "ibm", IDENTITY],
):
    wait = ExternalTaskSensor(
        task_id="wait_for_features", external_dag_id="features_daily_ibm", external_task_id=features_task_id("ibm"), execution_date_fn=days_of_month,
        mode="reschedule", poke_interval=300, timeout=int(timedelta(days=7).total_seconds()),
    )
    job = SparkKubernetesOperator(
        task_id="features_ach_ibm",
        namespace=NAMESPACE,
        template_spec=spark_application(
            name="features-ach-ibm-{{ ds_nodash[:6] }}", identity=IDENTITY, main_file="local:///opt/aml/silver_to_transfer_features.py",
            arguments=["{{ ds[:7] }}", "--run-id", "{{ run_id }}"], catalogs=features_catalogs("ibm"), spark_conf=MANY_PARTS_CONF,
            driver_memory="2g", executor_cores=2, executor_memory="3g",
        ),
        random_name_suffix=False, get_logs=True, pool="spark", executor_config=SPARK_POD,
    )
    wait >> job
