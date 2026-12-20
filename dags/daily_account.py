"""Silver to the daily account tables (doc 03): `account_edge_daily` (silver) and `account_label_daily` (aml_labels), one day at a time.

One DAG for each source, over the same days as its transaction DAG, which each day waits for. Re-running a day gives the same tables.
How it works: `aml_common/silver_dag.py`.
"""
# Airflow reads only the files that hold both the word "airflow" and the word "dag" (DAG_DISCOVERY_SAFE_MODE). The DAGs are built in
# aml_common/silver_dag.py, so this comment keeps the file in sight: without it Airflow would not find them.
from aml_common import landing
from aml_common.silver_dag import build_daily_account_dag

_first, _last = landing.AMLGENTEX_TX_LOG_DAYS
silver_daily_amlgentex = build_daily_account_dag(
    dag_id="silver_daily_amlgentex",
    description="AMLGentex daily account tables: edges and labels, one day at a time",
    source="amlgentex", first_day=_first, last_day=_last,
)

_first = min(first for first, _ in landing.IBM_VARIANTS.values())
_last = max(last for _, last in landing.IBM_VARIANTS.values())
silver_daily_ibm = build_daily_account_dag(
    dag_id="silver_daily_ibm",
    description="IBM daily account tables: edges and labels, one day at a time",
    source="ibm", first_day=_first, last_day=_last,
)
