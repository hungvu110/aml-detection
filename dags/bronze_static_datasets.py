"""Landing to bronze for the static sets, run by hand once (doc 08 s2.3; doc 03): `accounts`, `alert_models`, `normal_models`, `customer_name_seed` and
`run_config` of AMLGentex, and `accounts`, `patterns` and `entity_name_seed` of each IBM variant: 14 Spark jobs, one at a time.

Each set is one file that the replayer dropped with the first day of its source. Re-running a job replaces the table (AMLGentex) or the rows of
its variant (IBM), so the DAG can be run again. How it works: `aml_common/bronze_dag.py`.
"""
# Airflow reads only the files that hold both the word "airflow" and the word "dag" (DAG_DISCOVERY_SAFE_MODE). The DAG is built in
# aml_common/bronze_dag.py, so this comment keeps the file in sight: without it Airflow would not find the DAG.
from aml_common import landing
from aml_common.bronze_dag import IDENTITY, build_static_dag

bronze_static_datasets = build_static_dag(
    dag_id="bronze_static_datasets",
    description="The static sets of AMLGentex and IBM: landing to bronze, once",
    loads=landing.STATIC_DATASETS,
    catalogs={"amlgentex": "aml_amlgentex", "ibm": "aml_ibm"},
    tags=["bronze", "static", IDENTITY],
)
