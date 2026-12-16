"""The weekly DAG (doc 08 s3.1). Today it only maintains the tables (s3.4); UC6 and the OpenSanctions refresh join it when they exist.

One Spark job for each catalog runs OPTIMIZE and VACUUM (`ingestion/src/aml_ingestion/maintain.py`) on the tables of the data contracts, as
svc-pipeline. It shares the pool `spark` (1 slot) with the loads, so maintenance never runs while a table is being written by a DAG.
The DAG is paused when it first appears.
"""
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG

from aml_common import maintenance
from aml_common.bronze_dag import IDENTITY, NAMESPACE, SPARK_POD
from aml_common.spark_app import spark_application

with DAG(
    dag_id="aml_weekly",
    description="Weekly upkeep of the lakehouse tables: OPTIMIZE and VACUUM",
    schedule="@weekly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["maintenance", IDENTITY],
):
    previous = None
    for catalog in maintenance.catalogs():
        source = catalog.removeprefix("aml_")
        task = SparkKubernetesOperator(
            task_id=f"maintain_{source}",
            namespace=NAMESPACE,
            template_spec=spark_application(
                # not ds_nodash: a run triggered by hand has no logical date in Airflow 3, run_after exists for every run
                name=f"aml-weekly-maintain-{source}-{{{{ dag_run.run_after | ds_nodash }}}}",
                identity=IDENTITY,
                main_file="local:///opt/aml/maintain_tables.py",
                arguments=maintenance.tables_of(catalog),
                catalogs=(catalog,),
                driver_memory="2g", executors=2, executor_cores=2, executor_memory="3g",
            ),
            random_name_suffix=False,
            get_logs=True,
            pool="spark",
            executor_config=SPARK_POD,
        )
        if previous:
            previous >> task
        previous = task
