"""Landing to bronze for the AMLGentex transactions (doc 08 s2.3, s3.1).

`aml_amlgentex.bronze.tx_log`: the partition ingest_date = D of day D is replaced, for each day of 2025. The files have no date column (the
folder is the day) and keep `shard_id` as a name such as `s00`. How the DAG works: `aml_common/bronze_dag.py`.
"""
# Airflow reads only the files that hold both the word "airflow" and the word "dag" (DAG_DISCOVERY_SAFE_MODE). The DAG is built in
# aml_common/bronze_dag.py, so this comment keeps the file in sight: without it Airflow would not find the DAG.
from aml_common import landing
from aml_common.bronze_dag import IDENTITY, build_bronze_dag

_first, _last = landing.AMLGENTEX_TX_LOG_DAYS
bronze_amlgentex_tx_log = build_bronze_dag(
    dag_id="bronze_amlgentex_tx_log",
    description="AMLGentex transactions (tx_log): landing to bronze, one day at a time",
    source="amlgentex", dataset="tx_log", catalog="aml_amlgentex", first_day=_first, last_day=_last,
    tags=["bronze", "amlgentex", IDENTITY],
)
