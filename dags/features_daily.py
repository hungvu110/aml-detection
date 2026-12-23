"""Silver to the daily features (doc 03 `features`), phase A: `account_daily_agg` and the first-seen pairs `account_counterparty`, one day at a time.

One DAG for each source, over the same days as its daily silver DAG, which each day waits for. Paused when it first appears.
How it works: `aml_common/features_dag.py`.
"""
# Airflow reads only the files that hold both the word "airflow" and the word "dag" (DAG_DISCOVERY_SAFE_MODE). The DAGs are built in
# aml_common/features_dag.py, so this comment keeps the file in sight: without it Airflow would not find them.
from aml_common import landing
from aml_common.features_dag import build_features_daily_dag

_first, _last = landing.AMLGENTEX_TX_LOG_DAYS
features_daily_amlgentex = build_features_daily_dag(
    dag_id="features_daily_amlgentex",
    description="AMLGentex daily features: account totals and the counterparty state, one day at a time",
    source="amlgentex", first_day=_first, last_day=_last,
)

_first = min(first for first, _ in landing.IBM_VARIANTS.values())
_last = max(last for _, last in landing.IBM_VARIANTS.values())
features_daily_ibm = build_features_daily_dag(
    dag_id="features_daily_ibm",
    description="IBM daily features: account totals and the counterparty state, one day at a time",
    source="ibm", first_day=_first, last_day=_last,
)
