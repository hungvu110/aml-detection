"""Landing to bronze for the IBM transactions, one DAG for each variant (doc 08 s2.3, s3.1; docs/eng/10-handoff-spark-ingestion-en.md).

`aml_ibm.bronze.trans`: the partition (ingest_date = D, variant = V) of day D is replaced. How the DAG works: `aml_common/bronze_dag.py`.
"""
# Airflow reads only the files that hold both the word "airflow" and the word "dag" (DAG_DISCOVERY_SAFE_MODE). The DAG is built in
# aml_common/bronze_dag.py, so this comment keeps the file in sight: without it Airflow would not find the DAG.
from aml_common import landing
from aml_common.bronze_dag import IDENTITY, build_bronze_dag

for _variant, (_first, _last) in landing.IBM_VARIANTS.items():
    _dag_id = f"bronze_ibm_trans_{landing.dag_suffix(_variant)}"
    globals()[_dag_id] = build_bronze_dag(
        dag_id=_dag_id,
        description=f"IBM transactions, variant {_variant}: landing to bronze, one day at a time",
        source="ibm", dataset="trans", catalog="aml_ibm", variant=_variant, first_day=_first, last_day=_last,
        tags=["bronze", "ibm", IDENTITY],
    )
