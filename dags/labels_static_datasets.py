"""Bronze to labels for the static sets (doc 03): `screening_truth`, `normal_pattern` (AMLGentex) and `laundering_pattern` of aml_labels.

Run by hand, one job for each source, after `silver_static_datasets` (the labels are checked against `silver.account`). Re-running replaces the
tables with the same rows. How it works: `aml_common/silver_dag.py`.
"""
# Airflow reads only the files that hold both the word "airflow" and the word "dag" (DAG_DISCOVERY_SAFE_MODE). The DAG is built in
# aml_common/silver_dag.py, so this comment keeps the file in sight: without it Airflow would not find it.
from aml_common.silver_dag import build_silver_static_dag, labels_job_name, labels_task_id

labels_static_datasets = build_silver_static_dag(
    dag_id="labels_static_datasets",
    description="Label tables of the static sets: screening_truth, normal_pattern and laundering_pattern, one job for each source",
    sources=["amlgentex", "ibm"],
    task_id_of=labels_task_id, job_name_of=labels_job_name, main_file="local:///opt/aml/bronze_to_labels_static.py", labels=True,
    tags=["labels", "static", "svc-pipeline"],
)
