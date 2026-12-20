"""Bronze to silver for the transactions, one day at a time (doc 03): `transaction` and `transaction_ext` of the source, and `txn_label` of `aml_labels`.

AMLGentex: every day of 2025. IBM: the days of the three variants, and every run names all three, because a run replaces the whole day of the
tables (a day that a variant does not have simply holds nothing of it). How it works: `aml_common/silver_dag.py`.
"""
# Airflow reads only the files that hold both the word "airflow" and the word "dag" (DAG_DISCOVERY_SAFE_MODE). The DAGs are built in
# aml_common/silver_dag.py, so this comment keeps the file in sight: without it Airflow would not find them.
from aml_common import landing
from aml_common.silver_dag import build_silver_transaction_dag

_first, _last = landing.AMLGENTEX_TX_LOG_DAYS
silver_transaction_amlgentex = build_silver_transaction_dag(
    dag_id="silver_transaction_amlgentex",
    description="AMLGentex transactions: bronze to silver and labels, one day at a time",
    source="amlgentex", first_day=_first, last_day=_last,
)

_variants = list(landing.IBM_VARIANTS)
_first = min(first for first, _ in landing.IBM_VARIANTS.values())
_last = max(last for _, last in landing.IBM_VARIANTS.values())
silver_transaction_ibm = build_silver_transaction_dag(
    dag_id="silver_transaction_ibm",
    description="IBM transactions (HI-Small, HI-Large, LI-Large): bronze to silver and labels, one day at a time",
    source="ibm", first_day=_first, last_day=_last, variants=_variants,
)
