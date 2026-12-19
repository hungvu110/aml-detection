"""Bronze to silver for the static sets, run by hand (doc 03): `account` and `account_ext` of AMLGentex, and `account`, `account_ext` and `bank`
of IBM (the three variants at once). Two Spark jobs, one at a time. How it works: `aml_common/silver_dag.py`.
"""
# Airflow reads only the files that hold both the word "airflow" and the word "dag" (DAG_DISCOVERY_SAFE_MODE). The DAG is built in
# aml_common/silver_dag.py, so this comment keeps the file in sight: without it Airflow would not find the DAG.
from aml_common.silver_dag import build_silver_static_dag

silver_static_datasets = build_silver_static_dag(
    dag_id="silver_static_datasets",
    description="The silver tables of the static sets of AMLGentex and IBM: account, account_ext, bank",
    sources=["amlgentex", "ibm"],
)
