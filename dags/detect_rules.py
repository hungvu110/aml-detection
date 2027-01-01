"""UC1, UC3 and UC4: the risk tiers of the customers, then the rules on the silver transactions, then the graph patterns, alerts to `gold.alert_raw`, one month at a time. For IBM the rules only, one day at a time. Paused when they first appear.

How it works: `aml_common/rules_dag.py`. The thresholds: `reference/risk_scorecard.yaml`, `reference/rules.yaml` and `reference/graph_patterns.yaml`.
"""
# Airflow reads only the files that hold both the word "airflow" and the word "dag" (DAG_DISCOVERY_SAFE_MODE). The DAGs are built in
# aml_common/rules_dag.py, so this comment keeps the file in sight: without it Airflow would not find them.
from aml_common import landing
from aml_common.rules_dag import build_rules_dag

_first, _last = landing.AMLGENTEX_TX_LOG_DAYS
detect_rules_amlgentex = build_rules_dag(
    dag_id="detect_rules_amlgentex",
    description="AMLGentex: the risk tiers of UC1, the rules of UC3 and the graph patterns of UC4, alerts to gold.alert_raw, one month at a time",
    source="amlgentex", first_day=_first, last_day=_last,
)

_first, _ = landing.IBM_VARIANTS["HI-Large"]
detect_rules_ibm = build_rules_dag(
    dag_id="detect_rules_ibm",
    description="IBM: the rules of UC3, alerts to gold.alert_raw, one day at a time",
    source="ibm", first_day=_first, last_day=landing.IBM_LAST_FULL_DAY, monthly=False, jobs=("detect_rules",),
)
