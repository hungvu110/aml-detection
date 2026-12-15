# dags

Airflow DAGs, read by git-sync from `main` (doc 08 s3.1). Thin: the work is in the components, the shape of a Spark job is in `aml_common/spark_app.py`.

| DAG | What | State |
|---|---|---|
| `schema_apply` | Creates the tables of `contracts/` that do not exist (`svc-schema`), daily | runs |
| `spark_smoke` | SparkPi and a Unity Catalog read, by hand | runs |
| `bronze_ibm_trans_hi_small`, `_hi_large`, `_li_large` | `ibm/trans` landing to `aml_ibm.bronze.trans`, one DAG for each variant: sensor on the manifest of day D, then the Spark job of `ingestion/` | `hi_small` is the first to run; all three are paused until unpaused by hand |

`bronze_ibm_trans_*` use `catchup=True` from the first to the last day the replayer dropped (`aml_common/landing.py`), `max_active_runs=1`,
and the pool `spark` (1 slot), so days load one at a time, in order. Unpause a variant only when its days are in `aml-landing`.

A new DAG copies `bronze_ibm_trans.py`: set the identity, build the job with `spark_application(...)`, use the pool `spark`.
Tests that need no Airflow: `python -m unittest discover -s dags/tests`; CI also checks that every DAG imports in the Airflow image.
