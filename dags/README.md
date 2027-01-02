# dags

Airflow DAGs, read by git-sync from `main` (doc 08 s3.1). Thin: the work is in the components, the shape of a Spark job is in `aml_common/spark_app.py`.

| DAG | What | State |
|---|---|---|
| `schema_apply` | Creates the tables of `contracts/` that do not exist (`svc-schema`), daily | runs |
| `bronze_static_datasets` | The eight static sets of AMLGentex and IBM, 14 Spark jobs one at a time, run by hand once | paused until unpaused by hand |
| `aml_weekly` | `OPTIMIZE` and `VACUUM` of the tables of the contracts, one Spark job for each catalog (`svc-pipeline`), weekly | paused until unpaused by hand |
| `metadata_sync` | Fills DataHub from Unity Catalog, `contracts/`, `governance/` and `dq_result` (`svc-metadata`), daily, no Spark | runs |
| `detect_rules_amlgentex` | UC1, UC3 and UC4: the risk tiers of the customers with `reference/risk_scorecard.yaml` (`gold.customer_risk_daily`), then the rules of `reference/rules.yaml` on one month of silver, then the graph patterns of `reference/graph_patterns.yaml` (`gold.graph_pattern_hit`), alerts to `gold.alert_raw` (`svc-detect`); waits for the features of every day of the month | paused until unpaused by hand |
| `detect_rules_ibm` | UC3: the rules of `reference/rules.yaml` for IBM on one day of silver, alerts to `gold.alert_raw` (`svc-detect`); from 1 Aug to 5 Nov 2022, the days with ordinary traffic; waits for the features of the day | paused until unpaused by hand |
| `screening` | UC2: the sanctions and PEP list to `aml_shared.reference.watchlist_entity` (`svc-pipeline`), then the customer names of each source against it, hits to `gold.screening_hit` (`svc-screen`) | by hand, whenever there is a new list |
| `measure` | UC6: the alerts of UC3 and UC4, and the hits of UC2, against the labels: precision, recall and coverage to four tables of totals in `gold` (`svc-eval`) | by hand, after the detection has run again |
| `measure_rules_ibm` | UC6: the alerts of R1 to R4 on IBM against the labels, each data set alone (`svc-eval`) | by hand, for days on which `detect_rules_ibm` has run |
| `try_thresholds` | UC6: the sets of parameters of `reference/threshold_grid.yaml` for the rules of UC3 and UC4, against the labels, totals to `gold.threshold_experiment` (`svc-eval`). Mode `try`, then `confirm` on the last 8 weeks, which works once | by hand |
| `features_ach_ibm` | Step 1 of the model of UC6: `features.ach_transfer_daily`, what is known of each ACH transfer of IBM at the end of its day (`svc-pipeline`, no label) | each month from August to November 2022, one at a time |
| `train_transfer_model` | Step 2 of the model of UC6: trains it on the ACH transfers of IBM and logs the price of recall with it beside the rules (`svc-mlops`). Writes no table | by hand |
| `model_train_submit` | Step 3 of the model of UC6 (doc 07): trains the fixed version, stores it in MLflow with its report, and with `submit` on hands it to its validator in `model_gov` (`svc-mlops`). Off, the default, it only says which version is the same file | by hand |
| `model_promote` | Doc 07, step 4: checks that a version of the transfer model was validated and that its file in MLflow still is the one that was judged, then makes it `ACTIVE` in `model_gov` and the `champion` in MLflow (`svc-mlops`). With `activate` off, the default, it only checks | by hand, after the validator has concluded |
| `score_transfers_ibm` | The transfer model on trial beside the rules: the `champion` of MLflow scores the ACH transfers of one day of IBM, and its alerts go to `gold.alert_raw` with the detector `ML`, always `is_shadow` (`svc-detect`) | paused until unpaused by hand; 30 October to 5 November 2022 |
| `try_thresholds_ibm` | UC6: the sets of `reference/threshold_grid_ibm.yaml` for the rules on IBM, chosen together for the most cases under a limit of alerts (`svc-eval`). Same two modes | by hand, before a threshold of IBM changes |
| `spark_smoke` | SparkPi and a Unity Catalog read, by hand | runs |
| `bronze_ibm_trans_hi_small`, `_hi_large`, `_li_large` | `ibm/trans` landing to `aml_ibm.bronze.trans`, one DAG for each variant: sensor on the manifest of day D, then the Spark job of `ingestion/` | `hi_small` is the first to run; all three are paused until unpaused by hand |

`bronze_ibm_trans_*` use `catchup=True` from the first to the last day the replayer dropped (`aml_common/landing.py`), `max_active_runs=1`,
and the pool `spark` (1 slot), so days load one at a time, in order. Unpause a variant only when its days are in `aml-landing`.

**A day with no data is skipped, not waited for.** The source has days with no transactions (LI-Large has 164 files of days for 165 dates: 2023-01-10 is missing), and the replayer drops no file for them. The sensor `wait_manifest` skips a day when nothing at all was dropped for it and a later day was (`landing.day_ready`); a day that has files but no manifest is an unfinished drop and is waited for, never skipped, so missing data is not hidden. The last days of a dataset are waited for until they arrive.

A new DAG copies `bronze_ibm_trans.py`: set the identity, build the job with `spark_application(...)`, use the pool `spark`.
Tests that need no Airflow: `python -m unittest discover -s dags/tests`; CI also checks that every DAG imports in the Airflow image.
