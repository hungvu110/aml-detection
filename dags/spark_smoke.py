"""Smoke DAG, run by hand: SparkPi through SparkKubernetesOperator, then a job that reads Unity Catalog as its identity.

It proves the path Airflow -> Spark Operator -> driver and executors -> event log in the History Server. The real DAGs of doc 08 s3.1
(aml_daily, ...) follow the same shape: each runs as one machine identity, both its Airflow task pod and its Spark pods.
"""
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG
from kubernetes.client import models as k8s

from aml_common.spark_app import spark_application

IDENTITY = "svc-pipeline"
NAMESPACE = "aml"

# The Airflow task pod runs under the ServiceAccount of the identity of the DAG (doc 08 s3.2).
TASK_POD = {"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(service_account_name=IDENTITY, containers=[k8s.V1Container(name="base")]))}

with DAG(
    dag_id="spark_smoke",
    description="SparkPi through SparkKubernetesOperator",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["smoke", IDENTITY],
):
    sparkpi = SparkKubernetesOperator(
        task_id="sparkpi",
        namespace=NAMESPACE,
        # <dag>-<task>-<ds_nodash> (doc 08 s3.6): the History Server search finds the job from its DAG run.
        template_spec=spark_application(
            name="spark-smoke-sparkpi-{{ ds_nodash }}",
            identity=IDENTITY,
            main_class="org.apache.spark.examples.SparkPi",
            main_file="local:///opt/spark/examples/jars/spark-examples_2.12-3.5.2.jar",
            arguments=["100"],
            driver_memory="512m",
            executors=1,
            executor_cores=1,
            executor_memory="512m",
        ),
        random_name_suffix=False,
        get_logs=True,
        pool="spark",  # 1 slot: no two Spark jobs at once on a laptop (doc 08 s3.2)
        executor_config=TASK_POD,
    )
    uc_catalog = SparkKubernetesOperator(
        task_id="uc-catalog",
        namespace=NAMESPACE,
        template_spec=spark_application(
            name="spark-smoke-uc-catalog-{{ ds_nodash }}",
            identity=IDENTITY,
            main_file="local:///opt/aml/uc_smoke.py",
            arguments=["aml_ibm"],
            catalogs=("aml_ibm",),
            driver_memory="1g",
            executors=1,
            executor_cores=1,
            executor_memory="512m",
        ),
        random_name_suffix=False,
        get_logs=True,
        pool="spark",
        executor_config=TASK_POD,
    )
    sparkpi >> uc_catalog
