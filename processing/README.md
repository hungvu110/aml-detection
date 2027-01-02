# processing

Bronze to silver Spark jobs (doc 03, doc 08 s3). A uv workspace member: `src/aml_processing/`, `tests/`.

| Module | What it does |
| --- | --- |
| `silver_static.py` | Plain DataFrame functions: bronze to `account`, `account_ext`, (AMLGentex) `features.account_profile` and (IBM) `bank`. No table is read or written here |
| `silver_transaction.py` | Plain DataFrame functions: one day of bronze transactions to `transaction`, `transaction_ext` and `txn_label` (labels) |
| `transaction_job.py` | The job `bronze_to_silver_transaction.py <source> <business_date> --run-id <id> [--variants ...]`: one frame with the `txn_id`, three tables, a gate on each, and only then the day of each is replaced |
| `static_job.py` | The job `bronze_to_silver_static.py <source> <business_date> --run-id <id>`: reads the bronze tables, builds the silver tables, opens the quality gate on each, and only when every gate is open replaces the tables |
| `silver_labels.py` | Plain DataFrame functions: the label tables of the static sets, `screening_truth`, `normal_pattern` and `laundering_pattern` (in `aml_labels`, never in silver) |
| `labels_job.py` | The job `bronze_to_labels_static.py <source> <business_date> --run-id <id>`: the flow of `static_job` with the label tables; their keys must exist in `silver.account`. DAG `dags/labels_static_datasets.py`, by hand, after `silver_static_datasets` |
| `silver_daily.py` | Plain DataFrame functions: one day of silver `transaction` and `txn_label` to `account_edge_daily` (silver) and `account_label_daily` (in `aml_labels`) |
| `features_daily.py` | Plain DataFrame functions of the features, phase A: the IN/OUT pairs of `account_edge_daily`, the first-seen pairs `account_counterparty`, `account_daily_agg` |
| `features_job.py` | The job `silver_to_features.py <source> <business_date> --run-id <id>`: reads the day of silver and the pairs seen before (never `aml_labels`), a gate on each table, replaces day D of `account_daily_agg` and of `account_counterparty` (1 file per million rows, at most 4). DAG `dags/features_daily.py` |
| `daily_job.py` | The job `silver_to_daily.py <source> <business_date> --run-id <id>`: reads the day of silver, builds the two tables, a gate on each (their keys must exist in `silver.account`), and only then the day of each is replaced. DAGs `dags/daily_account.py` (`silver_daily_<source>`), one a day, each waits for the transaction DAG of the same day |
| `risk.py`, `risk_job.py` | The job `score_customers.py <source> <month or day> --run-id <id>` of UC1: the points of `reference/risk_scorecard.yaml` from `features.account_profile` and `silver.account_edge_daily`, one row for each customer and day in `gold.customer_risk_daily`. Runs as `svc-detect` before the rules. DAG `dags/detect_rules.py` |
| `rules.py` | Plain DataFrame functions: the rules of UC3 (R1 split cash, R2 pass-through, R3 new counterparties, R4 crypto exchanges, and R5: R2 and R3 with lower thresholds for customers of high risk) and `load_rules`, which reads `reference/rules.yaml` and refuses what it does not understand |
| `rules_job.py` | The job `detect_rules.py <source> <month or day> --run-id <id>`: reads silver `transaction`, `features.account_counterparty` and, for AMLGentex, `gold.customer_risk_daily`, for IBM `silver.bank` (never `aml_labels`), a gate, replaces the alerts of the rules of the period in `gold.alert_raw`. Runs as `svc-detect`. DAG `dags/detect_rules.py` |
| `watchlist.py`, `watchlist_job.py` | The job `load_watchlist.py <business_date> --run-id <id>`: the OpenSanctions file of landing (checked against its manifest) to `aml_shared.reference.watchlist_entity`, one partition for each snapshot |
| `graph.py`, `graph_job.py` | The job `detect_graph.py <source> <month or day> --run-id <id>` of UC4: cycles and scatter-gathers in `silver.account_edge_daily`, to `gold.graph_pattern_hit` and, with the same id, to `gold.alert_raw`. Runs as `svc-detect` after the rules. DAG `dags/detect_rules.py` |
| `screening.py`, `screening_job.py` | The job `screen_names.py <source> <business_date> --run-id <id>` of UC2: every customer name against every name of the list (Jaro-Winkler, `libs/common`), every match and the closest reviews of each account to `gold.screening_hit`. Runs as `svc-screen`; no customer name is written or logged. DAG `dags/screening.py` |
| `measure.py`, `measure_job.py` | The jobs of UC6: `measure.py rules <source> <first day> <last day> --run-id <id>` and `measure.py screening <source> <day> --run-id <id>`. Compare the alerts and the hits with `aml_labels`, and write only totals: `gold.rule_performance`, `typology_coverage`, `fp_by_normal_pattern`, `screening_performance`. For IBM each data set is measured alone. Run as `svc-eval`. DAG `dags/measure.py` |
| `experiment.py`, `experiment_job.py` | The threshold test of UC6: `try_thresholds.py try <source> --run-id <id>`, then `confirm`. Runs each set of `reference/threshold_grid.yaml` with the code of `rules.py` and `graph.py`, compares its alerts with `aml_labels`, and writes one row of totals for each set to `gold.threshold_experiment`. Runs as `svc-eval`. DAG `dags/try_thresholds.py` |
| `transfer_features.py`, `transfer_features_job.py` | `silver_to_transfer_features.py <YYYY-MM> --run-id <id>`: the features of each ACH transfer of IBM, for the model that scores transfers. Runs as `svc-pipeline`. DAG `features_ach_ibm` |
| `transfer_model.py`, `transfer_model_job.py`, `transfer_missed.py` | `train_transfer_model.py try\|confirm --run-id <id>`: trains the model that scores the ACH transfers of IBM and logs what it is worth beside the rules, whether it learns the pattern or the answers, and which cases it misses (`reference/transfer_model.yaml`). Writes no table. Runs as `svc-mlops`. DAG `train_transfer_model` |
| `transfer_release.py`, `mlflow_runs.py` | `train_transfer_model.py release --run-id <id> --mlflow <address>`: trains what `final` fixed, once more and the same byte for byte, and puts the file, its manifest and a report for the validator into MLflow. Runs as `svc-mlops`. DAG `model_train_submit` |
| `transfer_scoring.py` | `score_transfers.py <YYYY-MM-DD> --run-id <id> --mlflow <address>`: scores the ACH transfers of one day of IBM with the `champion` of MLflow, one alert for each sender of the best ones, always on trial. Runs as `svc-detect`. DAG `score_transfers_ibm` |
| `tuning.py`, `tuning_job.py` | The same for IBM: `try_thresholds.py try ibm --run-id <id>`, then `confirm`. Each data set alone, a part of the accounts, and the rules chosen together for the most cases under `max_alerts_per_day`. DAG `try_thresholds_ibm` |

The DAG is `dags/silver_static_datasets.py` (by hand, one Spark job for each source, identity `svc-pipeline`). The tables come from the contracts in
`contracts/silver/`; the job never creates one. The checks of the gate are the rules of those contracts, and every run writes its results to
`aml_analysis.dq.dq_result`.

Decisions that the code carries:

- The key of an IBM account has the variant where AMLGentex has the shard: the three variants share bank ids and account numbers.
- `first_seen_date` and `last_seen_date` start as the day of the account file; the transaction job (not written yet) moves them.
- Silver holds no label: `is_sar` of the AMLGentex accounts and the planted-name columns of the two seed tables are left in bronze. Where a planted
  name exists for an IBM entity, it replaces the name of the file in `account_ext.entity_name`; the type of the entity is read from the file's name.
- `txn_id` is the first 32 characters of the SHA-256 of every column the file gives except the label, plus the number of the line among identical
  lines (HI-Small has nine identical pairs). The label columns only put identical lines in a fixed order.
- A negative AMLGentex account id is a party outside the system (-2 where an income or the opening balance comes from, -1 where money is spent): the
  account key is NULL and the line is `is_external`. The `flow_kind` of the extension table says which. The AMLGentex type `INITALBALANCE` (spelt so in the
  source) is the payment type `OPENING_BALANCE`.
- IBM `From Bank` is text with leading zeros; the key and the bank columns use the number (`010` is `10`), as `bank_id` of the accounts.
- `amount_base` = `amount` (the amount paid) times the rate of its currency in the month of the day (`reference/fx_rate.csv`). AMLGentex has one currency,
  named `US Dollar` as IBM names it.
- Labels never enter `transaction`. IBM `is_laundering` is transitive: a line that the patterns file lists has its case and the typology of the case,
  the others have the typology `UNKNOWN`. A case id is the shard (AMLGentex) or the variant (IBM), a bar and the number.
- The gate also checks that every account key of a transaction exists in `account` (`keys_in_parent`), and that the three tables have the rows of the
  bronze day. A run replaces the day of the three tables, so for IBM it must name every variant the table holds for that day.
- `account.first_seen_date` and `last_seen_date` are not moved by the transactions yet.
