<!--
Exported from Claude Docs. Formulas were converted to $$...$$ so they render in
GitHub, VS Code (Markdown Preview Enhanced), Obsidian and Typora.

To get a PDF or HTML with the formulas and the diagrams:
  pandoc "03-aml-data-model-en.md" -o out.pdf --pdf-engine=xelatex -V mainfont="Arial" --toc
  (if a font is missing, swap Arial for "Segoe UI" or "DejaVu Sans")
  pandoc "03-aml-data-model-en.md" -o out.html --mathjax --standalone --toc
Run the command in the folder that holds both the md file and the images/ folder.
-->

# AML platform — Data model

## Design decisions and conventions

Each data source (AMLGentex, IBM HI-Large) gets its own set of schemas. Within each set the core tables have **exactly the same schema across sources**, and any column that only one source has lives in an **`_ext` extension table**. Shared code reads the core tables only; a job that needs a source-specific column has to join the `_ext` table explicitly.

That explicitness is the point. A rule that needs balances must name `transaction_ext` — a table that does not exist on the IBM side. So running it against IBM fails loudly, instead of quietly returning no alerts and leaving you to wonder whether IBM is simply cleaner.

### Catalog organisation

Unity Catalog has three levels: catalog, schema, table. **The source sits at the catalog level, the layer at the schema level.** Table names then carry no source suffix, the schemas read in the order bronze → silver → gold, and granting access to one whole source takes a single GRANT at catalog level.

| Catalog | What it holds |
| --- | --- |
| `aml_amlgentex` | Everything from the AMLGentex source |
| `aml_ibm` | Everything from the IBM HI-Large source |
| `aml_labels` | The ground truth (labels) for both sources, one schema per source |
| `aml_shared` | Config and reference data that belongs to no single source |
| `aml_analysis` | Cross-source views and comparison results, read-only |

`aml_labels` is separate because label permissions are the most important permission in the system: a label leaking into a feature invalidates every number measured afterwards. With labels inside each source catalog, every new source means remembering one more `REVOKE`, and forgetting once is a leak. Collected into one catalog, a single `REVOKE USE CATALOG ON aml_labels` does it.

Separating it buys one more thing. Because that catalog sits outside the catalog a job has in `USE`, every label read has to name `aml_labels` outright. Reading a diff shows immediately which job touched the ground truth; it cannot hide anywhere.

The two source catalogs have **exactly the same list of schemas**:

| Schema | What it holds | Who may read it |
| --- | --- | --- |
| `bronze` | Raw data, structured as the source files are (label columns still mixed in) | Only the bronze → silver normalisation job |
| `silver` | Normalised core tables plus this source's `_ext` tables, no labels | Every job |
| `features` | Offline feature store: intermediate tables and feature tables | UC3–UC6 |
| `gold` | Risk, screening, alerts, cases, measurement tables | UC5, UC6, serving |
| `ml` | Frozen train / val / test sets, one set per version | The training and evaluation jobs |

`aml_shared` has two schemas: `config` (source_registry, rule_definition, rule_config, feature_registry, ingest_watermark) and `reference` (fx_rate, opensanctions_raw, watchlist_entity). `aml_analysis` has `reporting` (cross-source views), `evaluation` (cross_domain_eval) and `dq` (quality gate results, added on 10 Dec 2026 following document 08).

Fully qualified examples: `aml_amlgentex.silver.transaction`, `aml_ibm.features.account_txn_window_daily`, `aml_labels.amlgentex.txn_label`, `aml_shared.config.rule_config`.

Code never assembles a table name inline. It goes through one helper, `tbl(source, layer, name)`, with the prefix looked up in `aml_shared.config.source_registry`:

```python
def tbl(source: str, layer: str, name: str) -> str:
    prefix = SOURCE_REGISTRY[source].catalog_prefix     # "amlgentex" | "ibm"
    if layer == "labels":                               # labels live in their own catalog
        return f"aml_labels.{prefix}.{name}"
    return f"aml_{prefix}.{layer}.{name}"
```

If the Unity Catalog OSS build you run makes several catalogs awkward, the fallback is a single catalog `aml` with schemas named `<src>_<layer>` (for example `aml.amlgentex_silver`). Everything below stays as it is; only the body of `tbl()` changes.

### Keys

| Key | How it is built | Example |
| --- | --- | --- |
| `account_key` | `<src>\|<partition>\|<bank>\|<account_id>`; the partition is the shard for AMLGentex and the variant for IBM; the bank is the number without leading zeros | `amlgentex\|s17\|bank_b\|4521`, `ibm\|HI-Large\|10\|8000EBD30` |
| `txn_id` | SHA-256 hash (truncated to 32 characters) of the columns that identify a transaction in the source file, because neither source has a transaction id | — |
| `alert_id`, `case_id` | A UUID generated at write time | — |
| Time key | `business_date` (DATE) is the business day, used for partitioning and for every window | `2026-03-04` |

The shard has to be part of `account_key` because each AMLGentex shard numbers its accounts from 0 again. Leave it out and two unrelated accounts collide. For IBM the variant takes the place of the shard: HI-Small, HI-Large and LI-Large are different universes that share bank ids and account numbers, and the three live in one catalog, so a key without the variant would collide (decided 19 Dec 2026).

`shard_id` in the bronze tables of AMLGentex is a **STRING** that holds the name the generator gives the shard (`s00`, `s01`, ...), kept as the file has it (decided 15 Dec 2026: bronze keeps what the source sends). In silver (`transaction`, `account`) `shard_id` is also a **STRING**: the name the source gives the shard, and `'0'` for IBM, which has no shards (decided 19 Dec 2026; the contracts are in `contracts/silver/`).

### Partitioning and data types

- **Partition by `business_date` only.** Do not add `shard_id`: 100 shards × 365 days becomes 36,500 tiny partitions, and reading a 30-day window then opens thousands of files. `shard_id` is an ordinary column, used for Z-ordering within a partition.
- **Money: `DECIMAL(18,4)`.** Spark stores and computes decimals as 64-bit integers while precision stays at or below 18 digits; from 19 digits it switches to BigDecimal, which is slower and uses more memory. Eighteen digits is ample for every amount here.
- **Enumerations** (payment_type, status, risk_tier and so on) are stored as `STRING` with a `CHECK` constraint, not as numeric codes.
- **OPTIMIZE weekly** per partition, targeting files of roughly 128 MB. Each source catalog has its own maintenance schedule, so maintaining IBM never disturbs AMLGentex.

### Control columns, present on every silver, features and gold table

| Column | Type | What it means |
| --- | --- | --- |
| `source_system` | STRING | `AMLGENTEX` or `IBM`; redundant once the sources are split into catalogs, but the union views and the compatibility check still need it |
| `run_id` | STRING | Id of the Airflow run that wrote this row |
| `loaded_at` | TIMESTAMP | When the row was written |
| `schema_version` | STRING | Version of the table definition in code |

Every job writes by partition overwrite (`replaceWhere` on `business_date`), so re-running or catching up a day always produces the same result.

## Relationship diagram

The diagram applies to each source; every table sits in the matching schema of that source's catalog, except `rule_config`, which belongs to `aml_shared.config`.

![Relationships between the main tables](../images/datamodel-01-relationships-en.png)

*Figure: relationships between the main tables*

Filled boxes are source-specific extension tables; the dashed border marks a label table. The arrow to the left of the Silver column is the transaction's `from_account_key` and `to_account_key` pointing at `account`. The arrow from `account_txn_window_daily` to `alert_raw` is UC3 reading features to raise alerts, and the arrow on the right is each alert pointing at the exact rule version that produced it. `alert_features`, `graph_pattern_hit` and the measurement tables are left out to keep the picture readable; their relationships appear in the sections below.

## Lineage: how data moves through the layers

Both source catalogs have identical lineage because they run the same code, so the diagram draws one of them.

![Lineage from source files to gold](../images/datamodel-02-lineage-en.png)

*Figure: lineage from source files to gold*

The dashed path on the right is the only route labels are allowed to take: from `aml_labels` straight down to UC6's measurement tables. No arrow runs from `aml_labels` into `features` or into `alert_raw`.

Three relationships are omitted to keep the picture readable: `customer_risk_daily` lowering the threshold for rule R5 in `alert_raw`; `alert_raw` supplying the alert list to `alert_features`; and the UC2 chain, where `aml_shared.reference.watchlist_entity` plus `silver.account` produce `gold.screening_hit`, which then feeds `alert_raw`.

Each arrow is one Spark job in the daily DAG, running for a given `business_date` and overwriting exactly that day's partition.


## Table catalogue and grain

Grain answers the question "what is one row of this table". Every table below has a single grain; none mixes two levels of detail. The full per-table and per-column descriptions are in the companion Excel file.


### `bronze`

| Table | Grain: one row is | Key | Partition | Source | Use case |
| --- | --- | --- | --- | --- | --- |
| `tx_log` | One raw transaction from the generator | (no natural key) | ingest_date | AMLGentex | - |
| `accounts` | One raw account | ACCOUNT_ID, shard_id | (none) | AMLGentex | - |
| `alert_models` | One account inside one laundering case | modelID, accountID, shard_id | (none) | AMLGentex | - |
| `normal_models` | One account inside one legitimate behaviour pattern | modelID, accountID, shard_id | (none) | AMLGentex | - |
| `customer_name_seed` | One account and the name generated for it | ACCOUNT_ID, shard_id | (none) | AMLGentex | UC2 |
| `run_config` | One generation run (one shard) | shard_id | (none) | AMLGentex | - |
| `trans` | One raw transaction | (no natural key) | ingest_date, variant | IBM | - |
| `patterns` | One transaction inside one laundering case | variant, attempt_id, row number | (none) | IBM | - |
| `accounts` | One raw account | variant, bank_id, account_number | ingest_date | IBM | UC1, UC2 |
| `entity_name_seed` | One IBM entity whose name was replaced by a planted sanctions name | variant, entity_id | (none) | IBM | UC2 |


**What the first load of the static sets changed (17 Dec 2026).** The ten bronze tables are defined by `contracts/bronze/*.odcs.yaml`, and the contract is the only thing people edit. For the eight static sets, the column dictionary of this document was written before the generator existed and differed from the files that it produced; where it did, the files and the contracts are right. The two Excel files and the two SQL files were brought in line with the contracts on 18 Dec 2026 (the ten bronze tables, generated from the contracts; the other layers were not touched). Bronze keeps what the source sends:

- **Types are those of the files.** Ids that are int64 are `BIGINT`, not `INT` (`account_id`, `age`, `model_id`, `phase`, `random_seed`, `total_steps`, `n_accounts`). A date written as text stays `STRING` (`planted_snapshot_date`, and `start_date` of `run_config`). The IBM `bank_id` is `BIGINT`, not `STRING`; the `From Bank` of `trans` is text with leading zeros (`001`), so silver has to normalise the two before it joins them.
- **Other names and extra columns.** `run_config` has `start_date` (not `base_date`) and also `n_accounts` and `amlgentex_commit`. `patterns` has `row_number` (not `line_no`), `pattern_detail` (not `max_param`) and the currency, format and label columns of a transaction. The dictionary showed two different blocks for the IBM `accounts`; the table has `variant`, `bank_name`, `bank_id`, `account_number`, `entity_id`, `entity_name`.
- **Not partitioned.** A static set is one file with one day, so it is not partitioned by `ingest_date` (the dictionary partitioned the IBM `accounts`). Every bronze table still has `source_file`, `run_id`, `loaded_at` and `ingest_date` as ordinary columns.
- The keys were checked on the real files, `HI-Large` and `LI-Large` included: `(variant, bank_id, account_number)` of the IBM `accounts` is unique (2,126,855 and 2,079,627 rows).

### `silver`

| Table | Grain: one row is | Key | Partition | Source | Use case |
| --- | --- | --- | --- | --- | --- |
| `transaction` | One transaction | txn_id | business_date | Both | UC3, UC4 |
| `account` | One account | account_key | (none) | Both | UC1, UC2 |
| `account_edge_daily` | One pair of accounts on one day | business_date, src_account_key, dst_account_key | business_date | Both | UC4 |
| `transaction_ext` | One transaction (1-1 with the transaction table) | txn_id | business_date | AMLGentex | UC3 (rule R2) |
| `account_ext` | One account (1-1 with the account table) | account_key | (none) | AMLGentex | UC1, UC2 |
| `transaction_ext` | One transaction (1-1 with the transaction table) | txn_id | business_date | IBM | UC6 |
| `account_ext` | One account (1-1 with the account table) | account_key | (none) | IBM | UC1, UC2, UC5 |
| `bank` | One bank | variant, bank_id | (none) | IBM | UC3 (rule R4) |


### `aml_labels`

| Table | Grain: one row is | Key | Partition | Source | Use case |
| --- | --- | --- | --- | --- | --- |
| `txn_label` | One transaction and its label | txn_id | business_date | Both | UC5, UC6 |
| `laundering_pattern` | One account inside one laundering case | pattern_id, account_key | (none) | Both | UC4, UC6 |
| `normal_pattern` | One account inside one legitimate behaviour pattern | pattern_id, account_key | (none) | AMLGentex | UC6 |
| `account_label_daily` | One account on one day | account_key, business_date | business_date | Both | UC6 |
| `screening_truth` | One account that had a sanctions-list name planted on it | account_key | (none) | Both | UC2, UC6 |


### `features`

| Table | Grain: one row is | Key | Partition | Source | Use case |
| --- | --- | --- | --- | --- | --- |
| `account_daily_agg` | One account on one day | account_key, business_date | business_date | Both | UC3, UC6 |
| `account_daily_agg_ext` | One account on one day | account_key, business_date | business_date | AMLGentex | UC3 (rule R2) |
| `account_counterparty_daily` | One pair of accounts and one direction of money on one day: not stored, read from `silver.account_edge_daily` (see below) | account_key, cpty_account_key, direction, business_date | (view) | Both | UC3 |
| `account_counterparty` | One pair of accounts and one direction of money: the day it was first seen | account_key, cpty_account_key, direction | first_date | Both | UC3 |
| `account_txn_window_daily` | One account on one day | account_key, business_date | business_date | Both | UC3, UC5, UC6 |
| `account_graph_daily` | One account on one day | account_key, business_date | business_date | Both | UC4, UC5 |
| `account_profile_daily_ext` | One account on one day | account_key, business_date | business_date | AMLGentex | UC1, UC5 |
| `account_profile` | One account (1-1 with the account table) | account_key | (none) | AMLGentex | UC1 |
| `alert_features` | One alert | alert_id | business_date | Both | UC5, UC6 |
| `feature_stats_daily` | One feature on one day | feature_name, business_date | business_date | Both | UC6 |


**Counterparties are read from the edges (decided on 23 Dec 2026).** `account_counterparty_daily` is not stored. The features job reads `silver.account_edge_daily` (one row per pair of accounts per day, with the times of the first and the last transfer that UC4 needs) as an OUT row for the sender and an IN row for the receiver. A stored copy would hold twice the rows of the edges. A transfer to itself and a transfer with an end outside the system count in the money totals of `account_daily_agg` (`n_*`, `amt_*`) but not as a counterparty, so they never make a counterparty "new" for rule R3. `account_counterparty` only records the day each pair was first seen (`first_date`, one partition a day, replaced when the day runs again, never updated): a counterparty is new on day D when the pair has no row before D. A daily MERGE of `last_date` and totals would rewrite most of the table every day, because the pairs of one day sit in every file; those columns come from `account_edge_daily` when they are needed.

### `gold`

| Table | Grain: one row is | Key | Partition | Source | Use case |
| --- | --- | --- | --- | --- | --- |
| `customer_risk_daily` | One account on one day | account_key, business_date | (none, one file a month) | AMLGentex | UC1 |
| `screening_hit` | One match between an account and an entity on a list | hit_id | (none: a few thousand rows for each screening) | Both | UC2 |
| `alert_raw` | One alert: one rule matching one account on one day, or one graph pattern, or one sender that the transfer model of IBM points at on one day | alert_id | (none: a day has a handful of alerts) | Both | UC3, UC4, UC5 |
| `graph_pattern_hit` | One graph pattern, on the day of its last transfer | hit_id | (none: a month has a dozen hits) | AMLGentex, IBM later | UC4 |
| `aml_case` | One investigation case | case_id | opened_date | AMLGentex | UC5 |
| `case_alert` | One alert belonging to one case | case_id, alert_id | (none) | AMLGentex | UC5 |
| `case_decision` | One investigation outcome for one case | case_id | (none) | AMLGentex | UC5, UC6 |
| `rule_performance` | One rule version in one period (a month, or the whole range), at one level: ALERT, TXN or ACCOUNT | rule_id, rule_version, period_start, period_end, level; for IBM also variant | (none) | Both | UC6 |
| `typology_coverage` | One laundering typology in one period; `detected_by` is a map from each rule to its number of cases | period_start, period_end, typology; for IBM also variant | (none) | Both | UC6 |
| `threshold_experiment` | One parameter set of one rule, in one part of the experiment: DEV or HOLDOUT | experiment_id, split, rule_id, param_set_id | (none) | AMLGentex (IBM with its rules) | UC6 |
| `fp_by_normal_pattern` | One rule version and one legitimate behaviour type in one period | rule_id, rule_version, period_start, period_end, normal_pattern_type | (none) | AMLGentex | UC6 |
| `screening_performance` | One way a planted name was altered, on one day of screening | business_date, perturbation_type | (none) | Both | UC6 |
| `model_monitoring` | One model version on one day | model_name, model_version, business_date | business_date | Both | UC6 |


### `ml`

| Table | Grain: one row is | Key | Partition | Source | Use case |
| --- | --- | --- | --- | --- | --- |
| `trainset_manifest` | One training set that was used | trainset_name | (none) | Both | UC6 |
| `trainset_<model>_<version>` | One training example (one account-day, or one alert) | account_key, business_date or alert_id | split | Both | UC6 |


### `aml_shared`

| Table | Grain: one row is | Key | Partition | Source | Use case |
| --- | --- | --- | --- | --- | --- |
| `source_registry` | One data source | source_system | (none) | Shared | All |
| `rule_definition` | One rule (the part that does not vary by source) | rule_id | (none) | Shared | UC3, UC6 |
| `rule_config` | One parameter version of one rule, for one source | rule_id, source_system, version | (none) | Shared | UC3, UC6 |
| `feature_registry` | One feature at one version | feature_name, version | (none) | Shared | UC6 |
| `ingest_watermark` | One incremental extract (one source object into one target table) | source_object, target_table | (none) | Shared | UC5, UC6 |
| `fx_rate` | One currency from one effective date | currency, valid_from | (none) | Shared | UC3 |
| `opensanctions_raw` (not built, 30 Dec 2026: the list is made straight from the file) | One entity in one download | entity_id, snapshot_date | snapshot_date | Shared | UC2 |
| `watchlist_entity` | One normalised entity in one download | entity_id, snapshot_date | snapshot_date | Shared | UC2 |


### `aml_analysis`

| Table | Grain: one row is | Key | Partition | Source | Use case |
| --- | --- | --- | --- | --- | --- |
| `cross_domain_eval` | One model evaluated on one pair of train and test sources | model_name, train_source, test_source, feature_set | (none) | Shared | UC6 |
| `dq_result` | One check on one table in one run | table_name, business_date, run_id, rule_id | (none: every run adds a few rows, so day partitions held thousands of 5 KB files; auto compaction instead, doc 08 s3.4) | Shared | Every job |
| `dq_quarantine_<table>` | One row set aside from one write (only when the contract turns quarantine on) | (none) | business_date | Shared | Every job |
| `v_rule_performance` | Same as the underlying table, plus a source_system column | (view) | (none) | Shared | UC6 |
| `v_typology_coverage` | Same as the underlying table, plus a source_system column | (view) | (none) | Shared | UC6 |
| `v_model_monitoring` | Same as the underlying table, plus a source_system column | (view) | (none) | Shared | UC6 |
| `v_alert_volume_daily` | One source on one day | (view) | (none) | Shared | UC6 |


### Three grains that are easy to confuse

- **`silver.transaction` versus `features.account_daily_agg`.** One row of the first is one transaction; one row of the second is one account on one day. Join them and you double-count: an account with twelve transactions that day appears twelve times.
- **`gold.alert_raw` versus `gold.aml_case`.** An alert is one rule matching one account on one day, or one graph pattern, on the account its money started from. A case is a network of accounts, usually built from several alerts. Precision measured per alert and precision measured per case are different numbers, and `gold.rule_performance` carries a `level` column so the two never overwrite each other.
- **`aml_labels.txn_label` versus `aml_labels.account_label_daily`.** The first is the raw label at transaction level. The second is the same information rolled up to the grain the account-day model actually trains on. Models join the second; measurement at transaction level uses the first.
- **Which days and which pairs have a row.** `account_label_daily` is sparse: an account has a row only on a day when it took part in a labelled transaction, as sender or receiver, so a model treats a missing row as no label. `account_edge_daily` keeps a transfer from an account to itself (IBM Reinvestment) and has no edge for a transfer with an end outside the system. For IBM, `screening_truth` has a row for every account of a planted entity, because the planting is by entity.

## Source file schemas


**AMLGentex — `temporal/tx_log.parquet`**

| Original column | Type | What it is |
| --- | --- | --- |
| `step` | int32 | A day index starting at 0. Add it to base_date to get the business day. |
| `type` | category | TRANSFER, CASH, income, spending, opening balance. |
| `amount` | float64 | The amount. The whole dataset uses a single currency. |
| `nameOrig` | int32 | The sending account id. |
| `nameDest` | int32 | The receiving account id. |
| `bankOrig` | category | The sending bank code. The value source means the money came from outside the system. |
| `bankDest` | category | The receiving bank code. The value sink means the money left the system. |
| `daysInBankOrig` | int32 | How many days the sending account has been open. |
| `daysInBankDest` | int32 | How many days the receiving account has been open. |
| `phoneChangesOrig` | int16 | How many times the sender changed phone number. In a 100-day run this column is always 0, so do not use it as a feature on short runs. |
| `phoneChangesDest` | int16 | How many times the receiver changed phone number. |
| `oldbalanceOrig` | float64 | The sender's balance before the transaction. |
| `newbalanceOrig` | float64 | The sender's balance after the transaction. |
| `oldbalanceDest` | float64 | The receiver's balance before the transaction. |
| `newbalanceDest` | float64 | The receiver's balance after the transaction. |
| `isSAR` | int8 | LABEL. 1 means the transaction belongs to a laundering case. |
| `patternID` | int32 | LABEL. The laundering case id. |
| `modelType` | int16 | LABEL. 1-8 are laundering patterns, 10-15 are legitimate ones. |


**AMLGentex — `spatial/accounts.csv`**

| Original column | Type | What it is |
| --- | --- | --- |
| `ACCOUNT_ID` | int | The account id, numbered from 0 within each shard. |
| `CUSTOMER_ID` | string | The customer id, of the form C_<n>. |
| `INIT_BALANCE` | float | The opening balance. |
| `SALARY` | float | Income. |
| `AGE` | int | The customer's age. |
| `CITY` | string | A synthetic city of the form city_<n>. It is not a country. |
| `IS_SAR` | bool | LABEL. Whether the account took part in any laundering case. |
| `BANK_ID` | string | The bank code. |


**AMLGentex — `spatial/alert_models.csv`**

| Original column | Type | What it is |
| --- | --- | --- |
| `modelID` | int | LABEL. The laundering case id. |
| `type` | string | LABEL. fan_out, fan_in, cycle, bipartite, stack, scatter_gather, gather_scatter. |
| `accountID` | int | An account taking part in the case. |
| `isMain` | bool | Whether this account is the ringleader. |
| `sourceType` | string | The transaction type used by the case, e.g. TRANSFER. |
| `phase` | int | The laundering phase inside the case. |


**AMLGentex — `spatial/normal_models.csv`**

| Original column | Type | What it is |
| --- | --- | --- |
| `modelID` | int | The legitimate pattern id. |
| `type` | string | single, fan_out, fan_in, periodical, mutual, forward... |
| `accountID` | int | A participating account. |
| `isMain` | bool | Whether this account is the main one. |


**IBM HI-Large — `HI-Large_Trans.csv`**

| Original column | Type | What it is |
| --- | --- | --- |
| `Timestamp` | datetime | The transaction time, accurate to the minute. |
| `From Bank` | string | The sending bank. |
| `Account (1)` | string | The sending account. It has the same name as the fourth column, so rename it as the file is read. |
| `To Bank` | string | The receiving bank. |
| `Account (2)` | string | The receiving account. |
| `Amount Received` | float | The amount the receiving side actually received. |
| `Receiving Currency` | string | The receiving currency. |
| `Amount Paid` | float | The amount the sending side paid. |
| `Payment Currency` | string | The sending currency. |
| `Payment Format` | string | ACH, Cheque, Credit Card, Cash, Wire, Reinvestment, Bitcoin. |
| `Is Laundering` | int | LABEL. Transitive: if dirty money is passed onward, the later transaction is also labelled 1. |


**IBM HI-Large — `HI-Large_Patterns.txt`**

| Original column | Type | What it is |
| --- | --- | --- |
| `(header line)` | text | Names the case's pattern type, e.g. FAN-OUT, CYCLE, SCATTER-GATHER. |
| `(the lines after it)` | text | The transactions belonging to the case, in the same format as the Trans file. |

**IBM HI-Large — `HI-Large_accounts.csv`**

| Original column | Type | What it is |
| --- | --- | --- |
| `Bank Name` | string | Bank name, 80,180 distinct values — fewer than the number of Bank IDs, so a name does not identify a bank. By account: 59.9 percent name one of 31 countries (Portugal Bank #500, China Bank #561), 37.8 percent follow a US style (Savings Bank of Seattle, Acme Federal Bank), 2.3 percent are Crytpo Bank — misspelt exactly as the source file writes it. |
| `Bank ID` | int | Numeric bank id, joins From Bank and To Bank in the transaction file. 122,333 distinct values in HI-Large; this, not the name, is the key of a bank. |
| `Account Number` | string | Account number, joins the two Account columns in the transaction file. HI-Large has 2,126,855 rows but only 2,110,228 distinct numbers, so the key has to be the pair (bank_id, account_number). |
| `Entity ID` | string | Id of the entity that owns the account, 670,231 distinct values. Against 2.1 million accounts that is about 3 accounts per entity — this is IBM's customer layer. |
| `Entity Name` | string | Entity name, also 670,231 distinct values, so 1-1 with Entity ID. Of the form <legal type> #<n>, six of them: Partnership, Corporation, Sole Proprietorship, plus the rare Direct, Country and Individual. Not real personal names, so UC2 still needs OpenSanctions names planted in, exactly as on the AMLGentex side. |

Two consequences. First, customer-level aggregation now works on **both** sources, not only AMLGentex: `silver.account.customer_key` is populated either way. Second, `Entity Name` carries no real personal names, so UC2 still needs OpenSanctions names planted in, exactly as on the AMLGentex side — but it can now be run on IBM as well.

Coverage measured on the real files, counted **by account** rather than by distinct name:

| Group | Accounts | Share | `bank_country_source` |
| --- | ---: | ---: | --- |
| Name carries one of 31 countries (`Portugal Bank #500`, `China Bank #561`) | 5,725,440 | 59.9% | `EXPLICIT` |
| US naming style (`Savings Bank of Seattle`, `Acme Federal Bank`, `Bank of Butte`) | 3,620,585 | 37.8% | `INFERRED_US` |
| `Crytpo Bank` | 220,335 | 2.3% | `NONE`, `bank_category = CRYPTO_EXCHANGE` |

The `bank_country_source` column exists because of the second group: assigning `US` to `Savings Bank of Seattle` is **an inference from the naming style**, not declared data. Downstream picks its own confidence level — `EXPLICIT` alone covers 59.9 percent, adding `INFERRED_US` covers 97.7 percent.

Two misspellings in the source data must be matched literally: **`Crytpo`** (not Crypto) and **`Tuscon`** (not Tucson).

One caveat that matters for rule R4: the 31 countries present are almost all major economies — China, Germany, France, Italy, Spain, Canada, Israel, India, Australia, UK, Switzerland, Japan, Russia, Brazil, Mexico, Saudi Arabia, Netherlands, Belgium, Portugal, Greece, Austria, Finland, Ireland, Slovakia, Lithuania, Croatia, Estonia, Latvia, Slovenia, Cyprus, Luxembourg. None sits on the FATF black list. So R4 read as a geography rule will fire almost never, and the `CRYPTO_EXCHANGE` branch is the signal this data actually carries.

## Column dictionary

The full dictionary — 531 columns with type, nullability, key and constraint, description, and the matching raw column in each source — lives in the companion Excel file, sheet **Column dictionary** (every column of all 61 tables). Keeping it in one place means the document and the spreadsheet cannot drift apart.

## Operational stores on Postgres (outside the lakehouse)

Two schemas live on Postgres rather than Delta, because they need transactions, row-level security and four eyes. They are not in the lakehouse ERD file; the full definitions are in their own documents.

| Schema | Tables | Defined in | Link to the lakehouse |
| --- | --- | --- | --- |
| `case_mgmt` | `aml_case` (and related tables) | Document 06, section 7.3 | UC5 pushes new cases in; decisions are copied back to `gold.aml_case`, `case_decision` through `aml_shared.config.ingest_watermark` |
| `model_gov` | `model_version` (and the `v_revalidation_overdue` view) | Document 07, section 4 | `artifact_sha256` and `report_uri` point to MLflow and the `aml-evidence` bucket; `gold.model_monitoring` stays in the lakehouse |

## Constraints and checks

Unity Catalog treats `PRIMARY KEY` and `FOREIGN KEY` as **informational** constraints: they are not enforced, but they appear in the catalog and lineage and ERD tools read them. Enforcement therefore has to come from the pipeline, and the design relies on three things:

1. **`CHECK` constraints on enumerations and amounts.** `amount_base > 0`, `payment_type IN (…)`, `status IN (…)`. Databricks accepts these only through `ALTER TABLE ADD CONSTRAINT`, not inside `CREATE TABLE`, so the DDL file declares them in a second pass.
2. **Partition overwrite, never append, for anything derived.** Re-running a day replaces that day. `graph_pattern_hit` replaces the hits of the period that runs. `screening_hit` replaces the hits of its day, and `alert_raw` replaces the alerts of one detector in the period that runs; the id of an alert follows from its rule, version, account and day, and that of a graph alert is the id of its hit, so it stays the same.
3. **A compatibility check before each run.** A rule declares the tables and columns it requires in `aml_shared.config.rule_definition`; the runner checks that the source actually has them and refuses to start otherwise. This is what stops a balance-based rule from silently producing nothing on IBM.

A caveat on the cross-catalog foreign keys. The five label tables reference `silver.transaction` and `silver.account` in a different catalog. Databricks places no same-catalog restriction on an informational foreign key — the only requirement is that the referenced table has a `PRIMARY KEY` (or, from DBR 18.2, a `UNIQUE` constraint) and that whoever creates the constraint holds `SELECT` on it. So the admin running the DDL needs read access to both catalogs; the jobs do not. Usefully, no foreign key points *into* `aml_labels`, which makes the label catalog a leaf in the relationship graph: dropping it breaks no constraint in the production path.

## Companion files

| File | What it holds | Use it for |
| --- | --- | --- |
| `AML_data_model_EN.xlsx` | 5 sheets: Read me first, Catalog & schema, Tables & grain (61 rows), Column dictionary (531 rows), Source schema (54 rows) | Lookup, sharing, adding descriptions |
| `aml_erd_postgres.sql` | 55 tables as PostgreSQL, with `PRIMARY KEY`, `FOREIGN KEY`, `COMMENT ON TABLE` and `COMMENT ON COLUMN` | Import to generate an ERD |
| `aml_unity_catalog_ddl.sql` | The same 55 tables as Databricks SQL: `USING DELTA`, `PARTITIONED BY`, `COMMENT`, informational PK/FK, `CHECK` via `ALTER TABLE` | Creating the real tables on Unity Catalog |

**To generate an ERD.** In dbdiagram.io choose Import → PostgreSQL and paste `aml_erd_postgres.sql`. In DBeaver, create an empty database, run the file, then open the schema's ERD. The ERD edition flattens one source catalog into the schemas `silver`, `features`, `gold`, `ml`, plus `bronze_amlgentex`, `bronze_ibm`, `labels`, `shared` and `analysis`. `labels` is a flat schema there purely to make the picture drawable; on Unity Catalog the label tables live in their own catalog. The four control columns are omitted from the ERD file for readability but are present in full in the Unity Catalog file.

**To create the real tables.** The DDL file uses a `${src}` placeholder, so substitute it once per source:

```bash
sed 's/${src}/amlgentex/g' aml_unity_catalog_ddl.sql > ddl_amlgentex.sql
sed 's/${src}/ibm/g'       aml_unity_catalog_ddl.sql > ddl_ibm.sql
```

Tables that exist in one source only name their catalog outright, so running the file with `src=ibm` creates no empty tables, and running it twice is safe (`IF NOT EXISTS`).

The 55 table definitions in the model expand into **77 physical tables**, because a table whose schema is shared gets one copy in each source catalog: 33 exist once (bronze, which names its source already; the `_ext` tables; the five gold tables of UC1 and UC5; the `normal_pattern` label; and `aml_shared` plus `aml_analysis`), and the other 22 are created twice. Note this doubles **table objects**, not data: each table holds only its own source's rows, so total storage is still exactly the two sources added together.

One caution: the DDL file is a reference. When you build for real, generate the DDL from the ODCS contracts, so the contract and the schema in the catalog cannot drift apart.

**Where schemas are defined (decided on 10 Dec 2026).** Each table is defined exactly once, in an ODCS v3 contract file in the `aml-app` repo. The Unity Catalog DDL, the `TableSpec` objects the job code uses, the GX suites, the DataHub metadata, the ERD file and the Excel file are all generated from the contracts. A core table shared by both sources has one contract with `customProperties: catalogs: [aml_amlgentex, aml_ibm]`, so both catalogs get identical DDL by construction; each `_ext` table has its own contract per source. ODCS has no field for `kind`, `catalogs`, `extends`, `join_key` or `zorder_by`, so these go in `customProperties`; foreign keys use the `relationships` field added in ODCS v3.1 (its exact syntax not yet checked). Today the SQL and Excel files are still generated from the Python model (`gen_sql.py`); the first implementation step converts that model into `.odcs.yaml` files once, switches the generators to read the contracts, and then deletes `gen_sql.py` so there is only one source.
