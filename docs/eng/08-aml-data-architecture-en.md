# AML: Overall Data Architecture

Document 08. It gathers the decisions made in documents 02–07 into one complete architecture, going from the big picture down to each module, and adds a new module, **data governance and data quality** (DataHub + Great Expectations). New tables, buckets and tools are marked "(new)"; all of them were approved and applied to the other documents on 10 Dec 2026 (section 12).

How to read it: section 1 is the overall picture; sections 2–8 cover the modules one by one; sections 9–10 are the missing pieces I added and the resource budget; sections 11–12 list what is not yet verified and the approved proposals.

## 1. Overview

### 1.1 Problem and constraints

| Constraint | Consequence for the architecture |
|---|---|
| One laptop: 16 cores, 32 GB RAM, about 300 GB SSD | Everything is batch; at most one large Spark job at a time; every service needs resource limits (section 10) |
| No machine running 24/7 | Airflow `catchup=True`: switch the laptop off for a few days, and the missed days run in order when it comes back |
| The data is static files (AMLGentex, IBM, OpenSanctions) | A "replayer" is needed to simulate a source sending files every day (section 2) |
| Open source only, running on Docker Desktop k8s | No managed services; every component runs in a single-node cluster |
| Must port to Databricks Free Edition for demos | Keep the three-level catalog.schema.table model and Delta; depend on nothing specific to UC OSS |
| AML: labels are the most sensitive right; investigators do not use the lakehouse | Labels live in their own catalog; investigators only work through the Case API |

### 1.2 Six architecture principles

1. **One business day is the unit of processing.** Every job takes a `business_date` and overwrites exactly that partition (`replaceWhere`). Re-running a day always gives the same result; this is what makes UC6 backtesting possible.
2. **Source at the catalog level, layer at the schema level** (document 03). Code only refers to tables through `tbl(source, layer, name)`.
3. **No path for labels into features.** Labels are split off from bronze as soon as data is standardised into silver, and live in `aml_labels`; only the measurement and training identities may read them.
4. **Check before publishing.** Every table is checked with GX before its partition is overwritten; on a blocking failure the old data stays (write–audit–publish).
5. **Everything is declared in Git.** The access policy (`policy.yaml`), data contracts, DAGs and infrastructure config all live in two repos, `aml-app` and `aml-gitops`; Argo CD syncs them into the cluster.
6. **Batch is enough.** No online serving, streaming or online store. Model scores are computed in the DAG and stored in gold.

### 1.3 Overall diagram

![overall architecture](../images/arch-01-overview-en.png)

*Figure: overall architecture · data flow in the middle, security on the left, MLOps and governance on the right, platform at the bottom*

### 1.4 Component list

| Module | Components | Role | Status |
|---|---|---|---|
| Ingestion | Replayer (Spark job), Airflow sensor | Simulates a source sending daily files; loads landing → bronze | New (designed here) |
| Storage | MinIO, Delta Lake 3.2.x, Unity Catalog OSS | Object storage, table format, catalog | Decided; UC version in section 3.5 |
| Processing | Spark 3.5.2 on k8s (Kubeflow Spark Operator), Airflow (KubernetesExecutor) | Batch compute, orchestration | Decided; version set in section 3.5 |
| Spark monitoring | Spark History Server (+ oauth2-proxy) | Shows finished Spark jobs from their event logs in MinIO | New (proposed 12 Dec 2026, section 3.6) |
| Serving | Case API + Postgres, Kyuubi, Superset, gold tables | Investigation queue, SQL, dashboards | Superset is a new proposal |
| MLOps | Feast, MLflow, Postgres `model_gov` | Features, training, registry, validation, scoring | Decided (document 07) |
| Security | Keycloak, OPA, Spark extension, MinIO policies, Postgres RLS | Authentication, authorisation | Decided (document 06) |
| Governance + DQ | DataHub, GX Core 1.x, ODCS v3 data contracts, Data Contract CLI | Business catalog, lineage, contracts, quality | New |
| Platform | Docker Desktop k8s, Argo CD, GitHub Actions + GHCR, Sealed Secrets | Deployment | Decided |
| Operations | kube-prometheus-stack, Grafana, backups | Monitoring, recovery | Added (section 9) |

### 1.5 Where the code lives (repo `aml-app`)

One folder per component. Each Python component has its own `pyproject.toml`, `src/`, `tests/` and, if deployed, a `Dockerfile`; all share one `uv.lock` (uv workspace).

| Module | Folder | State |
|---|---|---|
| Source side: generation, planting, replayer (document 09) | `datagen/` (package `aml_datagen`: `sources/`, `naming/`, `landing/`), CLI `aml-gen` | Implemented |
| Shared helpers (name normalisation and scoring) | `libs/common/` (`aml_common`) | Implemented |
| Ingestion: landing → bronze | `ingestion/` | Placeholder |
| Processing: bronze → silver → gold, features | `processing/` | Placeholder |
| Serving: Case API (FastAPI) | `serving/`, own package and Docker image | Health endpoint only |
| MLOps: Feast, training, `model_gov`, scoring | `mlops/` | Placeholder |
| Governance: ODCS → GX converter, quality gate | `governance/` | Placeholder |
| Airflow DAGs (thin wrappers around the components), data contracts | `dags/`, `contracts/` | Placeholder |
| Helm charts, Kubernetes manifests, Argo CD applications | `deploy/helm/`, `deploy/values/`, `deploy/k8s/`, `deploy/argocd/` | Partly done: Argo CD, Traefik, MinIO, serving; the rest as each component is built |

`ingestion/`, `processing/` and `governance/` run inside the one shared Spark image (section 3.2): the image build installs these packages and `aml_common` together, so they stay separate packages with their own tests but ship as one artifact. Whether `deploy/` stays in this repo or moves to the separate `aml-gitops` repo of principle 5 is still open; until then the manifests live here.

## 2. Ingestion from sources

![ingestion](../images/arch-02-ingestion-en.png)

*Figure: ingestion · four sources, three ways in*

### 2.1 Sources and how they come in

| Source | Format | Cadence | Path in | Identity |
|---|---|---|---|---|
| AMLGentex | Parquet (`tx_log`, `accounts`, `alert_models`, `normal_models`) | Generated once, replayed daily | Replayer → `aml-landing` → bronze | `svc-pipeline` |
| IBM AMLworld (HI-Large, LI-Large, HI-Small) | CSV (`trans`, `patterns`, `accounts`) | Available once, replayed daily | Replayer → `aml-landing` → bronze | `svc-pipeline` |
| OpenSanctions | Bulk JSON/CSV | Weekly | Download DAG → `aml-landing` → `aml_shared.reference` | `svc-pipeline` |
| Postgres `case_mgmt` | Operational tables | Daily | Incremental JDBC extract → gold | `svc-case` |

### 2.2 The replayer: the boundary between "source system" and platform

A real bank receives end-of-day files from its core banking system. Here the data for the whole year already exists, so if the bronze job read the source files directly there would be no notion of "data arriving": no way to test sensors, late files, catch-up runs or row-count checks. The replayer takes over that role:

- It is a separate DAG, `source_replayer`, that runs once per calendar day and **stands in for the source system**. It splits the source files by `business_date` (AMLGentex by its simulated day step; IBM by the date of `Timestamp`) and drops them into `aml-landing/<src>/<dataset>/business_date=D/`.
- It adds a `_manifest.json` file: row counts, the sha256 of each file, the schema version and the drop time. The manifest is written **last**, so a manifest means all files are there.
- The processing DAG `aml_daily` does not know the replayer exists; it only waits for the manifest. To test "a late file", pause the replayer for a day.
- Customer names also belong to the source side: a job that runs once, with a fixed seed, generates Faker names for AMLGentex and plants about 500 names from the OpenSanctions snapshot S0 into each source (`customer_name_seed`, `entity_name_seed`). These two tables hold UC2's answer key, so they are dropped into landing with the account master and split into `aml_labels.screening_truth` at the silver step (document 02, UC2).
- `aml-landing` is immutable: nobody overwrites a dropped file. Re-dropping a day writes into a new folder with a drop suffix, and a new manifest points to it.

### 2.3 Landing → bronze

- Read exactly the folder for day D as listed in the manifest, **with the schema declared in the data contract**, never inferring a schema. Unknown or missing columns are blocked by the bronze gate.
- Keep the structure of the source file (document 03), adding `ingest_date`, `run_id`, `source_file`, `loaded_at`.
- Overwrite the `ingest_date = D` partition (`replaceWhere`), never append. Re-running a day does not duplicate rows.
- Bronze gate: row count matches the manifest, hashes match, schema matches, dates in the file fall on D.

### 2.4 Bronze → silver

Designed in document 03: build `txn_id` (sha256) and `account_key`, standardise amounts to `DECIMAL(18,4)`, convert currencies, split core and `_ext` tables. The architectural point worth repeating: **labels are split into `aml_labels` at this very step**, and this is the only job that reads bronze (D3 in document 06).

### 2.5 Postgres → lakehouse (writing investigation decisions back)

- `svc-case` reads rows whose `updated_at` is later than the previous run's watermark and `MERGE`s them into `gold.aml_case` and `gold.case_decision` on `case_id`. The watermark lives in the small table `aml_shared.config.ingest_watermark` (new).
- No CDC (Debezium, Kafka): the volume is a few hundred cases a day, and adding Kafka for this costs more RAM than it is worth.
- The other direction (gold → Postgres: pushing new cases into the queue) is done by UC5 in the daily DAG.

### 2.6 What is not done

Streaming (Kafka, Spark Structured Streaming), CDC, pulling APIs from external systems. To add a real-time flow later, the plug-in point is landing: a consumer writes files into the same folder layout, and nothing downstream changes.

## 3. Data processing

![daily DAG](../images/arch-03-dag-en.png)

*Figure: the daily DAG and the other DAGs · ◆ is a GX gate*

### 3.1 Orchestration

| DAG | Schedule | Work |
|---|---|---|
| `source_replayer` | Daily | Drops day D's files into landing (plays the source) |
| `aml_daily` | Daily, `catchup=True`, `max_active_runs=1` | Bronze → silver → features → UC1–UC5 → sync |
| `aml_weekly` | Weekly | UC6, OpenSanctions download and full re-screening, OPTIMIZE and VACUUM |
| `model_train_submit` | Monthly or manual | Train, automatic gate, submit (document 07) |
| `model_promote` | By hand, after a version is `VALIDATED` | Makes it `ACTIVE` in `model_gov` and sets the `champion` alias (document 07) |
| `score_transfers_ibm` | Daily, from 30 October to 5 November 2022 to begin with | The `champion` scores the ACH transfers of IBM, in shadow: its alerts in `gold.alert_raw` are marked and nobody works on them |
| `access_sync` | (planned, never written) | Was to generate access config and check drift; the AML Access Console (document 14) and the charts in Git do it instead |
| `metadata_sync` | Daily | Pushes tables, owners, classes, lineage, check results and glossary into DataHub (section 8.7) |

`max_active_runs=1` is not only about saving RAM: day D's 30-day window needs partition D−1 to be finished, so days must run in order.

### 3.2 Running Spark

- Each task is a `SparkApplication` that Airflow submits to the Kubeflow Spark Operator, using **one shared image** (Spark 3.5.2) with Delta, the UC connector, S3A, the OPA extension jar, the DataHub lineage plugin and the GX library. The versions of these jars must fit together; this is the most fragile spot in the whole system (section 3.5).
- **Deployed on 13 Dec 2026** (`deploy/values/airflow/README.md`): Airflow 3.2.2 from the official chart with `KubernetesExecutor`, sign-in through Keycloak, DAGs by git-sync from `dags/`. Spark jobs are submitted with **`SparkKubernetesOperator`** and built by one function (`dags/aml_common/spark_app.py`), which adds the event log and the MinIO key of the identity; the admission policy `spark-identity` refuses a job identity that submits a job under another account. Only a smoke DAG (SparkPi) exists; the DAGs of section 3.1 and the shared image are not built.
- Default sizing for the laptop: driver 1 core 2 GB, 1 executor with 2 cores and 3 GB (2 executors until 28 Dec 2026; `EXECUTORS` in `dags/aml_common/spark_app.py` sets it for every job, section 10). An Airflow pool `spark` with 1 slot guarantees that no two large Spark jobs run at once. Small jobs (reading Postgres, metadata) run as plain Python pods, without Spark.
- Every job follows the same shape: read inputs for its window → compute → **GX validate** → `replaceWhere` partition D → record run measures (row counts, duration) in `aml_analysis.dq.dq_result`. The exception is a job that does not run as `svc-pipeline`, such as the rules of UC3: only that identity may write the table, so the checks still block, but their results are in the log of the job and DataHub shows them as never run.
- Job identity: each DAG runs under its own k8s service account, mapped to a machine identity (`svc-pipeline`, `svc-detect`, `svc-screen`, `svc-case`, `svc-eval`, `svc-mlops`); MinIO keys and Keycloak client secrets are bound to that identity. The six accounts exist since 13 Dec 2026 (`deploy/values/job-identities/README.md`); the link between an account and its MinIO key is enforced by a `ValidatingAdmissionPolicy` (`deploy/k8s/admission-policies`): a pod under `svc-X` can use only the key `X`.
- Event logs: every job also writes its Spark event log to the bucket `aml-sparklogs`, which the Spark History Server reads (section 3.6). The setting lives in the one base `SparkApplication` template, so a job cannot forget it.
- Application logs (decided 15 Dec 2026): no job uses Spark's default log4j. `deploy/images/spark/log4j2.properties` is in the image at `/opt/aml/conf/`, and `spark_application` sets `-Dlog4j2.configurationFile` on the driver and every executor, so a job cannot forget it or replace it (`java_options` may add JVM options but not `log4j`). It is not put in `/opt/spark/conf`, which Spark on Kubernetes hides behind its own ConfigMap. Everything is in English, one line per event, with the same fields: `<UTC time, ms> <LEVEL> [job=<SparkApplication name> id=<identity> role=<driver|executor> thread=<thread> task=<Spark task>] <logger>: <message>`, and a stack trace in full after its line. The noisy loggers are at WARN: Delta (the whole table schema on every snapshot) and the Spark scheduler (one line for every task and stage; 360 of 502 lines of a job that loads 11 rows). The timing of every stage and task is in the History Server; to see those lines again, set the level of the logger in `log4j2.properties` to `info`. Our own jobs divide their log into parts: a line of 80 `=` and a heading in capitals (`1/6 JOB`, `2/6 FIND THE MANIFEST`, ... `RESULT: FINISHED` or `RESULT: FAILED`), so the few lines of the job stand out among those of Spark. Our own code logs through the JVM logger (`aml_ingestion.log`), as `message: key=value ...`: dataset, day, variant, run id, drop id, rows and sha256 per file, each gate problem, the partition condition, the duration, and `landing to bronze failed: error_type=... error=...` on an exception.
- Spark Operator: deployed (chart 2.2.1, namespace `spark-operator`, serving only the namespace `aml`, where each driver runs under the ServiceAccount of its identity). A test `SparkApplication` run by it, with a driver and an executor as separate pods and the event log settings of section 3.6, completed in about 25 seconds, and its log appeared in the History Server. Details: `deploy/values/spark-operator/README.md`.

### 3.3 Catch-up and re-runs

- Catch-up: when the laptop comes back on, Airflow runs the missed days by itself, in order.
- Re-running a range of days (logic change, bug fix): `airflow dags backfill` with `--reset-dagruns`. Since every job overwrites its partition, nothing needs cleaning up first.
- UC6 threshold tests: a DAG of its own, `try_thresholds`, runs the rules of UC3 and the patterns of UC4 again over a range of days with other parameters, and writes totals to `gold.threshold_experiment`, never an alert (document 02).

### 3.4 Table maintenance

`OPTIMIZE` per partition with a target file size of about 128 MB, and `VACUUM` keeping 7 days, run in `aml_weekly` per source catalog. Keeping 7 days means time travel only reaches back 7 days; reproducing a training set relies on `trainset_manifest` (the set is built and stored separately), not on time travel.

The jobs that write a day (`bronze_to_silver_transaction.py`, `silver_to_daily.py`) set `spark.sql.shuffle.partitions` to 4 (`FEW_FILES_CONF` in `dags/aml_common/spark_app.py`). Their `base` DataFrame is persisted, which defeats adaptive execution, so the default of 200 partitions wrote about 166 files of 1 MB for each IBM day and 230 files of 8 KB for each AMLGentex day, 280 000 small files by 22 Dec 2026 (measured with a local Spark: 196 files against 4 for the same data). The days written before this change keep their small files until they are compacted, a few days at a time, with the disk in mind.

On 23 Dec 2026 the AMLGentex days still came out as 4 files of 50 KB, one per shuffle partition, so `replace_day` (used by the transaction, daily and features jobs) now sets the file count from the rows too, and sorts the `transaction` rows by account again when it merges partitions (a big IBM day keeps its 4 files and is not sorted twice). The other writers set the file count themselves as well. The static jobs (`static_job.write_table`) write one file for each million rows, at most four (`files_for` in `ingestion/src/aml_ingestion/file_count.py`): IBM `silver.bank` had come out as 200 files of 40 KB. `dq_result` gets a few rows from every run, so `write_dq` writes exactly one file, and the table has no partition and the table property `delta.autoOptimize.autoCompact` (from its contract, `customProperties.tableProperties`): once 50 small files gather, the write that follows merges them. Partitioned by day it held 9 123 files for 62 MiB on 23 Dec 2026, which `OPTIMIZE` could not bring below one file a day. Its Delta log keeps 7 days (`delta.logRetentionDuration`), as `VACUUM` does.

**Codec and order inside a file.** Every job writes Parquet in ZSTD (`spark.sql.parquet.compression.codec` in `dags/aml_common/spark_app.py`), and the two biggest tables keep the rows of one account side by side inside each file: `silver.transaction` by `from_account_key` (`SORT_WITHIN_FILES` in `processing/src/aml_processing/transaction_job.py`), bronze `trans` by `from_account_raw` (`sort_within_files` in `ingestion/src/aml_ingestion/datasets.py`). Each file is sorted on its own, so it costs no shuffle, and the partition columns come first so that the writer does not sort again. Measured on one IBM day (2022-09-15, 3.8 million rows) on 23 Dec 2026, against Snappy in arrival order: `silver.transaction` 284 MiB to 137 MiB, `transaction_ext` 141 to 84, `txn_label` 118 to 67, bronze `trans` 111 to 63. Storing `txn_id` as 16 bytes instead of 32 hex characters would save only 3 to 4 more points and change every table, so it stays a string. Files written before the change keep Snappy until they are rewritten.

`OPTIMIZE` has a budget (`MAX_REWRITE_BYTES`, 2 GiB for one run of the job, shared by its tables, in `ingestion/src/aml_ingestion/maintain.py`), because the rewritten copy stays for the same 7 days as the old one and the disk of the laptop pays twice. A table with one partition column is compacted 5 days at a time (`BATCH_PARTITIONS`), oldest first, and the run stops after the batch that crosses the budget; a day that is already compacted costs nothing, so each weekly run goes on where the last one stopped and the old small files go away over a few weeks. A table that cannot be split is compacted whole only if its small files fit in what is left. A table left for later is not a failure: the log line carries `optimize_rewritten_bytes` and `optimize_deferred`, and the table still gets its `VACUUM`. Reason: on 22 Dec 2026 one weekly run compacted the two big IBM label tables (24 000 small files) in one go and cost about 30 GB.

### 3.5 Version set for Spark 3.5

The version set decided for Spark 3.5, following Delta Lake's official compatibility table.

| Component | Version | Reason |
|---|---|---|
| Spark | **3.5.2** (Scala 2.12, Java 17) | Delta 3.3.x does not run on 3.5.1; 3.5.2 keeps the path to Delta 3.3 open |
| Delta Lake | 3.2.1 | Runs on both 3.5.1 and 3.5.2; Delta 3.3 is built on Spark 3.5.3 |
| UC connector for Spark (`unitycatalog-spark`) | 0.2.0 | According to Delta's table, the UC release paired with Delta 3.2.x |
| hadoop-aws (S3A) | 3.3.4 | Matches the Hadoop that Spark 3.5 is built with |
| Spark Operator | Kubeflow Spark Operator **2.2.1** (deployed 13 Dec 2026) | Apache Spark Kubernetes Operator 1.0 dropped Spark 3.5 support (found earlier). The operator runs `spark-submit` from its own image; 2.2.x is the last line whose image has Spark 3.5 (3.5.5), while 2.3 and later have Spark 4 (checked on the `Dockerfile` of each tag). Move to 2.6 together with the jobs when the platform moves to Spark 4 |
| Kyuubi, GX, Feast, DataHub plugin | Releases supporting Spark 3.5 / PySpark 3.5 | Exact versions not chosen yet; fixed when building the image |

**Version conflict: Spark 3.5 and UC OSS 0.8.** Delta's compatibility table shows that the Delta 3.x line (Spark 3.5) is paired with UC only up to 0.2.1; from UC 0.3 onwards it is Delta 4 and Spark 4. Meanwhile decision D4 in document 06 relies on the UC 0.8 **server**, because the OPA provider only exists from 0.8. So the system runs a 0.2.x connector (on the Spark side) talking to a 0.8 server. The OPA part lives on the server and is not directly affected, but whether the old connector can read, write and receive temporary credentials from the new server **has not been confirmed by anyone**. Three options:

| Option | Gain | Loss |
|---|---|---|
| A. Spark 3.5.2 + connector 0.2.x + UC 0.8 server | Keeps Spark 3.5 and D4 | Unverified risk; if it breaks, switch to B or C |
| B. Spark 3.5.2 + UC 0.2.x server | A version set published as working together | Loses the OPA provider in UC; D4 must change, and catalog rights remain only in the Spark extension and MinIO |
| C. Spark 4.x + Delta 4 and a newer UC | Matches the 0.8 server, closer to Databricks Free Edition | Gives up Spark 3.5 |

**Decided (10 Dec 2026): option A.** The first thing to do when building the image is to run a job that reads and writes one table through UC 0.8, with temporary credentials. If that fails, choose between B and C again. D4 in document 06 stays as it is.

Additional note: Databricks Free Edition is serverless with a recent runtime, which as far as I know is Spark 4 (not re-checked), so PySpark code written for 3.5 should avoid APIs removed in Spark 4 to remain portable.

**Tried on 13 Dec 2026: option A fails as configured.** Spark 3.5.2, Delta 3.2.1, connector 0.2.0 (the jars through `spark.jars.packages`, image `apache/spark:3.5.2-...-python3`, no image built), job identity `svc-pipeline`, server 0.8.0:

| Step | Result |
|---|---|
| Write and read a Delta table on MinIO by path (no UC) | works |
| List schemas through UC, with the rights from OPA | works |
| Read or write a table through UC | **fails**: `NullPointerException ... awsCredentials is null` in `UCSingleCatalog.generateCredentialProps` |

Cause: the connector always asks UC for temporary S3 credentials for a location with the scheme `s3` and uses them without a check; our server hands out the endpoint only, no key (`static-key-vending=endpoint-only`), so that each job keeps using its own MinIO key. The source of 0.2.0 and 0.2.1 is the same here, and the server refuses a location with the scheme `s3a`, which the connector would leave alone. What is left to choose (**not decided**):

| Way | Gain | Loss |
|---|---|---|
| 1. Credential vending with MinIO STS (the storage credential gets a `role_arn`) | Connector unchanged; this is what UC is designed for; short-lived keys scoped to the table | The key behind UC must read and write the data buckets, and for access through UC the barrier becomes UC and OPA instead of the MinIO policy of the job identity (D4, document 06). Untested with MinIO |
| 2. A small patch of the connector: no temporary key in the answer, no key property | The security design stays as it is | We build and keep our own connector jar. Untested |
| 3. Spark 4 with a newer connector (option C above) | Current versions | Gives up Spark 3.5. Not tested whether the newer connector accepts an answer without keys |
| 4. Do not use tables by name: paths in the jobs, UC only as a catalog of metadata | Works today | UC decides nothing about the data that jobs read |

**Way 2 chosen and checked on 13 Dec 2026: option A works with a patched connector.** The image `deploy/images/spark` holds Spark 3.5.2, Delta 3.2.1, `hadoop-aws` 3.3.4 and the connector 0.2.0 with two added lines: an answer without a temporary key sets no key property, so the job uses its own MinIO key. The same steps as above all pass as `svc-pipeline` (read and write through UC included); as `svc-detect`, which has no right on `bronze`, the path is refused by MinIO and the table name by UC (OPA). **Sign-in of a job (13 Dec 2026):** a second change lets the connector get the token itself when none is given: client credentials of the identity at Keycloak, then the UC token exchange. The client secret is in the Secret `uc-clients`, one key per identity, and the admission policy lets a pod read only the key of its own ServiceAccount. The six steps pass with a job built by `spark_application(catalogs=...)` and no token anywhere in its spec.

**Who creates tables (13 Dec 2026).** Jobs do not. A table is defined by its contract (section 8.2); `governance/ddl.py` generates the definitions and the DAG `schema_apply` registers the missing ones as the identity `svc-schema`: an empty Delta log first (a job cannot write by name into a folder without one, checked), then the registration. `svc-schema` may create and see tables, with no `SELECT` or `MODIFY`, and in MinIO may only write the first commit of a log. A table that differs from its contract is reported, never changed. The location follows from catalog, schema and table (bronze: `s3://aml-bronze/<table>/<source>`), so the MinIO policies keep applying. So far two contracts exist: `bronze.tx_log` and `bronze.trans`.

### 3.6 Watching Spark jobs: Spark History Server

*New, proposed on 12 Dec 2026.*

The Spark UI of a job exists only while its driver pod is alive, and the daily jobs end within minutes. The **Spark History Server** (SHS) rebuilds that UI afterwards from the job's **event log**, so a question such as "why did UC3 run out of memory on 14 March" can still be answered days later: stages, tasks, skew, spill, SQL plans, executor memory. It does not replace kube-prometheus-stack (section 9), which shows live numbers and trends; SHS shows what happened inside one finished job.

| Step | What happens |
|---|---|
| 1 | Each driver writes its event log to `s3a://aml-sparklogs/events/` while it runs, with the job's own MinIO key |
| 2 | One History Server pod lists that folder every 60 seconds and builds the UI of each application |
| 3 | `analyst` and `admin` open `https://spark-history.aml.localhost`; a Keycloak login proxy sits in front, because the History Server has no login of its own |
| 4 | The Airflow alert for a failed Spark task carries the link `https://spark-history.aml.localhost/history/<app id>/`, with the app id taken from the `SparkApplication` status |

**Settings in every job** (in the base `SparkApplication` template; the S3A lines are the ones that reach the in-cluster MinIO):

| Setting | Value | Why |
|---|---|---|
| `spark.eventLog.enabled` | `true` | |
| `spark.eventLog.dir` | `s3a://aml-sparklogs/events` | One folder for all jobs, because the History Server reads one folder |
| `spark.eventLog.rolling.enabled`, `spark.eventLog.rolling.maxFileSize` | `true`, `32m` | S3A cannot append to a file, so a log appears in MinIO only when it is closed; rolling closes a piece every 32 MB, so a long job is visible before it ends |
| `spark.eventLog.compress`, `spark.eventLog.compression.codec` | `true`, `zstd` | Smaller files, less MinIO traffic |
| `spark.sql.parquet.compression.codec` | `zstd` | Every Parquet file, Delta tables included. Spark's default Snappy hardly compresses the 32 hex characters of `txn_id`; one IBM day of silver, labels and bronze is 40% smaller in ZSTD (section 3.4) |
| `spark.eventLog.logStageExecutorMetrics` | `true` | Adds executor memory per stage; this is what separates "out of memory" from "skewed data" (runbook, section 9) |
| `spark.hadoop.fs.s3a.endpoint` | `http://minio.aml.svc:9000` | The in-cluster address; the ingress is only for people |
| `spark.hadoop.fs.s3a.path.style.access` | `true` | MinIO has no per-bucket host names |
| `spark.hadoop.fs.s3a.connection.ssl.enabled` | `false` | Plain HTTP inside the cluster |
| `spark.hadoop.fs.s3a.aws.credentials.provider` | `com.amazonaws.auth.EnvironmentVariableCredentialsProvider` | The job's MinIO key comes from environment variables filled from its Secret. **Never put a key in Spark configuration**: the configuration is written into the event log |
| `SparkApplication` name | `<dag>-<task>-<ds_nodash>` | The History Server search box matches the application name, so a job can be found from its DAG run |

**History Server pod** (a Deployment with 1 replica, built from the shared image once it exists, so that its Spark version, 3.5.2, is never older than the jobs that wrote the logs; until then a minimal image from `deploy/images/spark-history` is used: the official Spark 3.5.2 plus `hadoop-aws` 3.3.4):

| Setting | Value | Why |
|---|---|---|
| `spark.history.fs.logDirectory` | `s3a://aml-sparklogs/events` | The folder the jobs write to |
| `spark.history.fs.update.interval` | `60s` | The default of 10 s lists the bucket too often for a laptop |
| `spark.history.store.path` | `/var/lib/spark-history` (an `emptyDir`) | Keeps parsed applications on disk instead of in the heap; it can be rebuilt from the logs, so losing it costs nothing |
| `spark.history.fs.cleaner.enabled` | `false` (the default) | The History Server stays read-only; a MinIO lifecycle rule deletes logs after 3 days (section 4.4) |
| `SPARK_DAEMON_MEMORY` | `512m` | Pod limit 768 Mi |
| `SPARK_LOCAL_IP` | `127.0.0.1` | Makes it listen on the loopback only, so the proxy in the same pod is the only way in |
| S3A settings | as in the job table, with the key of `svc-history` | A read-only identity (document 06) |

The proxy is `oauth2-proxy`, a second container in the same pod (64 Mi request, 128 Mi limit). It signs people in through Keycloak and lets only the groups `grp_analyst` and `grp_admin` through. The Ingress `spark-history.aml.localhost` uses the same wildcard certificate as the other hosts.

**What an event log contains, and the rules that follow.** It holds job metadata: stage and task timings, SQL text and physical plans, file paths and Spark configuration. It holds **no result rows**. It can still hold things worth guarding: a literal typed into a `WHERE` clause is part of the SQL text, and every path shows which tables a job touched. So the logs are classed C2 (document 06, section 3), not C1, and:

- credentials stay out of Spark configuration (see the job table); Spark's default `spark.redaction.regex` is kept as a second line;
- code does not build SQL text from customer names: screening joins DataFrames and never puts a name in a string (test G18);
- only `analyst` and `admin` may open the UI, and only `svc-history` reads the bucket for it (document 06, tests G17 and G19);
- interactive Kyuubi engines do **not** write event logs for now: they carry analysts' own SQL, and switching that on is a separate decision.

**Cost and deployment.** About 0.5 to 1 GB of RAM including the proxy (section 10). It can be stopped at any time without losing anything, because the logs stay in MinIO (`replicaCount: 0` in its values; Argo CD reverts a `kubectl scale`). It is installed like `serving`: a small chart of our own, `deploy/helm/spark-history`, and one Argo CD Application, which also carries the login proxy, the Service and the Ingress. Log volume, from one measured case: 400 tasks gave 812 events, 1.2 MB raw and 54 KB compressed (about 135 bytes per task), so a job with 50 000 tasks should stay near 7 MB and 14 days of daily DAGs well under 1 GB (an estimate from that one case).

**Status and what the first real run changed (12 Dec 2026).** Deployed and tested: the bucket, `svc-history`, the policies, the image, the chart and the Application and, since 13 Dec 2026, Keycloak with PostgreSQL, the `oauth2-proxy` login and the Ingress `https://spark-history.aml.localhost`. Signing in as each of the nine users of document 06 section 2.4 gave the UI to `analyst1`, `analyst2`, `admin1` and `admin2` and a 403 to the other five; a wrong password and an anonymous request got nothing. Not built: the `SparkApplication` template that Airflow fills (the Spark Operator is deployed and a test `SparkApplication` ran with these settings, but no real job runs yet). A real `SparkPi` job, run as `svc-pipeline` and as `svc-detect` with the settings above, wrote its event log, and the History Server listed it as completed within a minute. The run changed four things in the design, and testing the login a fifth:

- The log folder must exist before the History Server starts, and on S3 an empty folder does not exist. The `minio` Application writes a zero-byte `events/.keep` (the server ignores names that start with a dot), and the 14-day rule is limited to `events/eventlog_v2_*`, so the marker never expires.
- S3A sends `HEAD events` (no trailing slash). Without `GetObject` on that exact key MinIO answers 403 instead of 404 and S3A gives up, so the policies name `events` as well as `events/*` (document 06, section 6.2).
- The jobs need `DeleteObject` under `events/`. At the end Spark renames `appstatus_<id>.inprogress`, and on S3 a rename is a copy plus a delete; without the right the job logs AccessDenied and its log stays in progress (document 06, section 6.2).
- A job that calls `appName(...)` in its code overrides `spark.app.name`, and the History Server then shows that name: the test showed "Spark Pi" for both jobs. A job must not set its own name if the `<dag>-<task>-<ds_nodash>` name is to be searchable.
- `aml-sparklogs` must stay **unversioned**. The MinIO chart suspends versioning on every bucket unless told otherwise, and in a suspended bucket a delete leaves a delete marker, so MinIO keeps listing a folder whose logs were all deleted. The History Server lists that phantom folder, fails to open it, and the whole scan fails: no application shows any more. The 14-day lifecycle rule deletes whole folders the same way, so this would have broken the server after two weeks. The bucket is created with `versioning: unchanged` (found on 13 Dec 2026).

### 3.7 Unity Catalog and the authorization module

*Deployed on 13 Dec 2026.* Unity Catalog OSS **0.8.0** (released 10 Dec 2026) runs in the namespace `aml` from the official chart (Docker Hub, OCI), with its metadata in the PostgreSQL database `unitycatalog`, sign-in through Keycloak (realm `aml`, client `unity-catalog`) and rights decided by OPA (document 06 section 3). OPA is our own chart (`deploy/helm/opa`): the Rego package `aml.uc`, a `data.json` with the roles and the grants of document 06 section 4 at the level of a schema, 24 policy tests that CI runs, and a second policy that lets the API of OPA accept only the one question UC asks. The API of UC is at `https://unity-catalog.aml.localhost/api`; the UI of the chart is off (its Keycloak sign-in is a stub), our own UI image replaces it. Details and the traps found are in `deploy/values/unity-catalog/README.md` and `deploy/values/opa/README.md`.

- **Users.** UC must know a user before the user can sign in: the nine people and the eight machine identities are registered by their email (`<name>@aml.local`). A machine identity uses the client credentials of its own `svc-*` client; the service account of that client carries the email.
- **Pods and the public name of Keycloak.** `keycloak.platform.localhost` is the pod itself unless CoreDNS sends `*.aml.localhost` and `*.platform.localhost` to Traefik (`deploy/scripts/patch-coredns.sh`, once per cluster); jobs will need the same to ask Keycloak for a token.
- **Catalogs, storage and UI.** The catalogs of section 4.3 and their schemas exist (the PostSync Job of `deploy/helm/uc-bootstrap`, from its `files/catalog.json`); the buckets `aml-bronze`, `aml-lake`, `aml-labels` and `aml-config` are registered as external locations with the endpoint of MinIO and a key (`svc-uc`) that reads no object, so every job keeps using its own MinIO key. A web UI with Keycloak sign-in runs on the same host (our image, `deploy/images/unity-catalog-ui`).
- **Not done yet.** No table exists, and the test of the 0.2.x Spark connector against this server (section 3.5, option A) waits for the Spark image.

## 4. Storage

![storage](../images/arch-04-storage-en.png)

*Figure: MinIO buckets, Unity Catalog catalogs and the other stores*

### 4.1 Three kinds of store

| Store | Holds | Why |
|---|---|---|
| MinIO + Delta + UC OSS | All analytical data, labels, config, model artifacts, evidence | The lakehouse; same model as Databricks |
| Postgres (one instance, several databases) | Metadata for Airflow, MLflow, Keycloak, UC, the Feast registry; `case_mgmt`; `model_gov` | Operational data that needs transactions, RLS, four eyes |
| DataHub's own stores | A PostgreSQL of its own (metadata and the message queue), OpenSearch (search, lineage) | Required by DataHub; they hold no business data. No Kafka: since version 1.7 DataHub can keep its queue in PostgreSQL. A separate PostgreSQL, because the queue needs the extension `pg_partman` and its load must not touch Keycloak or Airflow (`deploy/helm/datahub-store`, 30 Dec 2026) |

### 4.2 Buckets

| Bucket | Contents | Writers |
|---|---|---|
| `aml-landing` | Raw source files, immutable | The replayer, the OpenSanctions DAG |
| `aml-bronze` | The `bronze` schema of both source catalogs | `svc-pipeline` |
| `aml-lake` | `silver`, `features`, `gold`, `ml`, `aml_analysis` | Per the matrix in document 06 |
| `aml-labels` | `aml_labels.*`, including the 8-week holdout | `svc-pipeline`; readers: measurement, training, validator |
| `aml-config` | `aml_shared.*` | none yet (the planned `access_sync` was never written; its MinIO user was removed on 25 Dec 2026) |
| `aml-audit` | Access logs, object lock | The log sources |
| `aml-mlflow` (new) | MLflow artifacts | `svc-mlops`, `analyst` (dev) |
| `aml-evidence` (new) | Validation reports, versioning on (document 07) | `validator` |
| `aml-sparklogs` (new) | Spark event logs, folder `events/` (section 3.6) | The six job identities (`svc-pipeline`, `svc-detect`, `svc-screen`, `svc-case`, `svc-eval`, `svc-mlops`); read: `svc-history` |

Buckets are split by sensitivity, not by layer: MinIO policies apply at bucket and prefix level, and "hard-blocking labels with a 403" (document 06) is only trustworthy when labels sit in their own bucket. The figure above was drawn before `aml-sparklogs` was added and does not show it.

### 4.3 Catalogs

As in document 03: `aml_amlgentex`, `aml_ibm` (each with `bronze`, `silver`, `features`, `gold`, `ml`), `aml_labels`, `aml_shared` (`config`, `reference`), `aml_analysis` (`reporting`, `evaluation`). Two new schemas are added to `aml_analysis`: `dq` (quality results, section 8) and `audit` (already proposed in document 06).

### 4.4 Data lifecycle

| Data | Kept for | How it is removed |
|---|---|---|
| `aml-landing` | 30 days after bronze loads successfully | MinIO lifecycle rule |
| Bronze | Forever (synthetic data, no real people) | — |
| Old Delta versions | 7 days | `VACUUM` |
| MLflow artifacts | `ACTIVE` and `RETIRED` versions forever; `REJECTED` versions 90 days | A clean-up script driven by `model_gov` |
| Logs (`aml-audit`) | Per object lock | Cannot be deleted within the lock period |
| Spark event logs (`aml-sparklogs`) | 3 days (14 until 23 Dec 2026: about 1.6 GB a day filled the VM disk) | MinIO lifecycle rule |

The data is synthetic, so there is no deletion duty under Law 14/2022; the design still leaves room for it (PII only in the name column of `silver.account_ext`, per D2), so that with real data it is clear where deletion must happen.

## 5. Serving

![serving](../images/arch-05-serving-en.png)

*Figure: four serving paths from gold*

| Path | Users | How it works | Access control |
|---|---|---|---|
| Case API (FastAPI) + Postgres `case_mgmt` | `investigator`, `mlro` | UC5 pushes new cases to Postgres; investigators read and write through the API; decisions flow back to gold (section 2.5) | RLS + the `transition` function (document 06) |
| Kyuubi → Spark | `analyst`, `auditor` | Interactive SQL on the lakehouse | OPA + Spark extension: column masks, row filters |
| Superset (new proposal) | `mlro`, `auditor` | UC6 dashboards, risk-band distribution, data quality | Keycloak login; queries go through Kyuubi, so the extension still applies |
| Gold tables read directly | Other jobs, Databricks Free Edition | Sample Delta exported for demos | Machine identities |

Two design points:

- **Superset must go through Kyuubi, never read Delta directly.** If Superset held MinIO keys, every OPA mask would be bypassed. Kyuubi runs a Spark engine per user, so Superset's user name must be passed down (impersonation). Whether the Superset–Kyuubi connection can do this is **not verified**; if it cannot, dashboards only use C6 aggregate tables through a shared identity that sees C6 only.
- **No scoring API.** The transfer model of IBM scores in a Spark job each day (section 3.1). M1 scores are computed in UC5 with the `champion` version and stored with the case. KServe is deferred (P3).

## 6. MLOps

![MLOps](../images/arch-06-mlops-en.png)

*Figure: from features to scoring and monitoring*

| Step | Component | Details |
|---|---|---|
| Features | `features.*` Delta tables | Computed by Spark in the daily DAG; Feast does **not** compute features |
| Feature definitions | Feast (registry in Postgres, Spark offline store) | `feast apply` in CI; no feature server, no online store |
| Training set | `get_historical_features` in a Spark job | Point-in-time join with a 1-day lag; writes `ml.trainset_<model>_<version>` and a `trainset_manifest` row |
| Training | Python pod (LightGBM or XGBoost) | Reads the built training set; logs runs, metrics and artifacts to MLflow |
| Automatic gate | A task in `model_train_submit` | Minimum PR-AUC, label-leak check (T13), data tests |
| Validation and activation | Postgres `model_gov` (document 07) | `SUBMITTED` → `VALIDATED` (validator, 8-week holdout) → `ACTIVE` (`champion` alias) |
| Scoring of transfers | DAG `score_transfers_ibm`, identity `svc-detect` | The transfer model of IBM makes alerts of its own, so it runs with the detection and not in UC5: loads the `champion`, compares its file with the hash that was registered, scores every ACH transfer of the day, writes alerts that are always `is_shadow` |
| Scoring of alerts (M1, not yet) | UC5, identity `svc-case` | Loads the model by the `champion` alias, scores alerts, stores the score and model version with the case |
| Monitoring | Daily DAG | Per-feature PSI (from `features.feature_stats_daily`), score distribution, alert rate → `gold.model_monitoring` |
| Cross-domain evaluation | UC6 | M1–M4 → `aml_analysis.evaluation.cross_domain_eval` |

The boundary to keep: MLflow is **where** models and aliases are stored; the **governance state** lives in `model_gov`. If someone sets an alias by hand without going through `model_gov`, test G12 (document 07) must catch it.

## 7. Authentication and authorisation

Fully designed in documents 06 and 07. This section only summarises it and lists what the new modules need.

![access-control architecture](../images/access-01-architecture-en.png)

*Figure: access-control architecture (from document 06)*

| Layer | Component | Decides |
|---|---|---|
| Identity | Keycloak (OIDC) | Users log in; machine identities use client credentials; groups by role |
| Data decisions | OPA | Tables, columns, rows, masks; one source for both UC and the Spark extension |
| Hard barriers | MinIO policies, Postgres RLS | Which buckets a machine identity can touch; who sees which case, four eyes |
| Applications | Airflow, MLflow, Superset, DataHub, Spark History Server (behind a login proxy) | Rights taken from Keycloak groups |
| Source of truth | Planned: `policy.yaml` in Git → DAG `access_sync`. Built: OPA's grants in the AML Access Console (versions, audit), and Keycloak, MinIO and Postgres from the charts in Git (document 14) | The console's drift check is test T17 of document 06 |

What the new modules add to `policy.yaml`:

- **DataHub:** Keycloak OIDC login; `analyst`, `mlro`, `auditor` read; `admin` edits owners, tags and glossary; `investigator` has no access. The ingestion client is a separate machine identity, `svc-metadata` (new), which writes metadata only and reads no data.
- **Superset:** the `mlro` and `auditor` groups view dashboards; only `analyst` has SQL Lab.
- **GX:** runs inside the Spark job under the job's own identity, so it needs no rights of its own.
- **Spark History Server:** it has no login, so an `oauth2-proxy` in the same pod signs people in through Keycloak OIDC and lets only `analyst` and `admin` through. The server reads the event logs with a new machine identity, `svc-history` (read-only on `aml-sparklogs`). The six job identities get write access to the same bucket (document 06, section 6.2).
- **Argo CD:** signs in through Keycloak, realm `platform` (not `aml`): `grp_platform_admin` has the admin role, `grp_platform_viewer` is read-only, nobody else has a right. The local `admin` account stays as the way in when Keycloak, which Argo CD itself deploys, is down. Shared platform services are in the namespace `platform` and the project `platform`; a further project would get its own project, namespace and realm.

A risk that is easy to miss: **DataHub can leak data through profiling**. DataHub ingestion sources can collect sample values and column statistics. If that is turned on for `aml_labels` or the customer-name column, DataHub becomes a path to labels and PII that bypasses OPA. Rule: **turn profiling and sample values off for every source**; DataHub only holds names, schemas, descriptions, lineage and check results. Test G13 is added (section 8.7).

## 8. Data governance and data quality

![governance and DQ](../images/arch-07-dq-gov-en.png)

*Figure: ODCS contracts are linted in CI and converted into GX suites; results and metadata flow into DataHub*

### 8.1 Division of work between the tools

| Question | Tool |
|---|---|
| Where are a table's schema, quality rules and metadata defined | A data contract in the **ODCS v3** standard (Open Data Contract Standard), a YAML file in the `aml-app` repo. This is the single source: DDL, `TableSpec`, GX suites, DataHub metadata, the ERD and the Excel file are all generated from it (decided on 10 Dec 2026; details in document 03) |
| Is the contract valid, does this change break consumers | **Data Contract CLI** in CI (`lint`, `changelog`) |
| Is day D's data correct, may it be published | **GX Core**, running inside the Spark job, with suites generated by the **ODCS → GX converter** |
| What is this table, who owns it, how sensitive is it, where does it come from, how has its quality been lately | **DataHub** |

The contract is the only thing people edit, including when a table's columns change. Data Contract CLI checks contracts, not data; GX checks data but is not where rules are defined; DataHub only displays and never blocks the pipeline.

Why ODCS rather than a home-made YAML format: ODCS is an open standard of the Bitol project under the Linux Foundation AI & Data, licensed Apache 2.0, so it comes with a JSON Schema for linting, tools that read it (Data Contract CLI, DataHub's `odcs` source), and portfolio readers recognise the format straight away. Why GX is kept: it was the original choice, and DataHub has a ready-made action that receives GX results. The price is writing the ODCS → GX converter (section 8.3).

### 8.2 Data contracts in ODCS v3

Every table, in every layer, has one contract file. A core table shared by both sources has **one** file `contracts/<schema>/<table>.odcs.yaml` that declares both catalogs; `_ext` tables and single-source tables have their own file `contracts/<schema>/<table>.<source>.odcs.yaml`. The current ODCS version is v3.2.0. A shortened example for the core table `silver.transaction`:

```yaml
apiVersion: v3.2.0
kind: DataContract
id: silver.transaction
name: silver_transaction
version: 1.0.0                    # contract version; a breaking change bumps the major number
status: active
domain: aml-core
description:
  purpose: Standardised transactions, one row per transaction, no labels.
  usage: Input to features and UC1–UC4.
team:
  name: aml-platform
  members:
    - username: svc-pipeline
      role: producer
slaProperties:
  - property: latency
    value: 1
    unit: d
    element: transaction.business_date
customProperties:
  - property: catalogs          # DDL for both catalogs from one contract
    value: [aml_amlgentex, aml_ibm]
  - property: kind
    value: core
  - property: zorder_by
    value: [shard_id, from_account_key]
  - property: gx_suite_name
    value: silver_transaction
schema:
  - name: transaction
    physicalName: transaction     # the catalog comes from customProperties.catalogs
    physicalType: table
    logicalType: object
    dataGranularityDescription: One transaction
    quality:
      - id: rows_match_manifest
        type: custom
        engine: aml                # a project-specific check, see section 8.3
        implementation: |
          check: row_count_vs_manifest
          tolerance: 0
        severity: error
      - id: volume_vs_7d
        type: custom
        engine: aml
        implementation: |
          check: volume_vs_avg_7d
          max_change_pct: 50
        severity: warning
      - id: no_label_columns       # T13
        type: custom
        engine: aml
        implementation: |
          check: no_label_columns
        severity: error
    properties:
      - name: txn_id
        logicalType: string
        physicalType: string
        required: true
        unique: true
        primaryKey: true
        primaryKeyPosition: 1
        classification: C2
      - name: business_date
        logicalType: date
        physicalType: date
        required: true
        partitioned: true
        partitionKeyPosition: 1
        classification: C2
      - name: amount
        logicalType: number
        physicalType: decimal(18,4)
        required: true
        classification: C2
        quality:
          - id: amount_non_negative
            type: sql
            query: SELECT COUNT(*) FROM {object} WHERE {property} < 0
            mustBe: 0
            severity: error
      - name: payment_type
        logicalType: string
        physicalType: string
        required: true
        classification: C2
        quality:
          - id: payment_type_valid
            metric: invalidValues
            arguments:
              validValues: [CASH, WIRE, ACH, CARD, CHEQUE, CRYPTO, REINVEST]
            mustBe: 0
            unit: rows
            dimension: conformity
            severity: error
```

Notes on the example:

- The fields `apiVersion`, `kind`, `team`, `slaProperties`, `customProperties`, `schema`, `properties`, and `quality` with `metric`, `type: sql`, `type: custom` with `engine` and `implementation` all follow the ODCS documentation. The `validValues` list for `payment_type` is only an illustration; the real list comes from document 03.
- `classification` in ODCS is a free string; the project uses exactly the C0–C6 codes of document 06, so the `policy.yaml` generator and DataHub read the same value.
- `severity: error` means **block**; any other value means **warn**. This is a project convention, not an ODCS rule.
- `engine: aml` is a name chosen for project-specific checks. I have not confirmed whether the ODCS JSON Schema restricts the values of `engine`; `datacontract lint` will tell on the first run. If it does, switch to `type: custom`, `engine: greatExpectations` with a custom expectation.

**In CI (GitHub Actions, `aml-app` repo):**

1. `datacontract lint` on every changed `.odcs.yaml` file: a malformed contract blocks the pull request.
2. `datacontract changelog <version on main> <version in the PR>`: lists the changes. A breaking change (dropped column, changed type, relaxed `required`) without a bumped major version fails CI.
3. Run the generators from the contracts: Unity Catalog DDL, `TableSpec`, GX suites; check that the generated files match the committed ones (so they can be reviewed in the PR).
4. Check that the real DDL in UC matches the contract's `schema` part (CI tier B, on Docker Compose).
5. `datacontract export --format html`: a documentation page per table, optional.

Data Contract CLI's `test` command is **not** used in this project: checking data is GX's job.

### 8.3 ODCS → GX converter (own code)

A small Python module in `aml-app` (`governance/`): it reads an ODCS file and generates one GX 1.x `ExpectationSuite` per table, saved as JSON next to the contract. The Spark job loads the generated suite and never reads ODCS at runtime, so converter bugs show up in CI rather than in the pipeline.

| ODCS | GX expectation | Notes |
|---|---|---|
| The list of `properties` | `ExpectTableColumnsToMatchSet` | Unknown or missing columns both block |
| `physicalType` | `ExpectColumnValuesToBeOfType` | Compared with Spark types (`decimal(18,4)`, `date`…) |
| `required: true` | `ExpectColumnValuesToNotBeNull` | |
| `unique: true` or a single-column primary key | `ExpectColumnValuesToBeUnique` | Delta does not enforce keys, so this is the only place keys are checked |
| A multi-column primary key, or `metric: duplicateValues` with `arguments.properties` | `ExpectCompoundColumnsToBeUnique` | |
| `metric: nullValues`, `unit: percent` | `ExpectColumnValuesToNotBeNull` with `mostly` | `mostly = 1 − threshold/100` |
| `metric: invalidValues` + `arguments.validValues` | `ExpectColumnValuesToBeInSet` | |
| `metric: invalidValues` + `arguments.pattern` | `ExpectColumnValuesToMatchRegex` | |
| `metric: rowCount` + `mustBeBetween` | `ExpectTableRowCountToBeBetween` | |
| `type: sql` | `UnexpectedRowsExpectation` with `{object}` and `{property}` substituted | Only "count of bad rows must be 0" is recognised; any other shape makes the converter fail |
| `type: custom`, `engine: greatExpectations` | `implementation` copied into the suite | |
| `type: custom`, `engine: aml` | A project Python function (manifest match, 7-day volume, label leak) | Runs next to the GX suite; results go to `dq_result` too |
| `type: text` | Skipped | Description for human readers only |
| `severity` | Block or warn level | Stored in each expectation's `meta` |
| The rule's `id` | `meta.rule_id` | So `dq_result` and DataHub can trace back to the contract |

The converter's rule: **when it meets something it does not understand, it fails rather than skipping it**. A rule in a contract that is silently not checked is worse than no rule, because everyone reading the contract believes it is being checked.

The expectation class names above are the GX 1.x names as far as I know; `UnexpectedRowsExpectation` and how GX 1.x handles `mostly` need re-checking when writing the converter.

### 8.4 Types of check

| Type | Example | Default level |
|---|---|---|
| Schema | Columns and types match the contract's `properties` | Block |
| Completeness | No nulls in keys or amounts | Block |
| Uniqueness | Primary key (Delta does not enforce keys) | Block |
| Validity | Code-list `CHECK`s, amount ≥ 0 | Block |
| Referential | `account_key` in transaction exists in account | Warn |
| Reconciliation | Bronze ↔ silver row counts; landing ↔ bronze manifest match | Block |
| Volume | Row count against the 7-day average | Warn |
| Freshness | Partition D exists before the agreed time | Warn (separate daily run) |
| Label leak | Feature and detection gold tables have no label columns (T13) | Block |
| Distribution | Feature PSI (reusing `feature_stats_daily`) | Warn; part of model monitoring |

How to choose the level: **block** when wrong data would distort UC6 measurements or investigation decisions; **warn** when it is only an anomaly someone should look at.

### 8.5 The quality gate inside a job

*Built for the bronze loads on 17 Dec 2026 (`governance/` and `ingestion/`): the checks come from the rules of the contract (read at run time from `/opt/aml/contracts`, not from a suite generated in CI; a CI test converts every contract), the results go to `aml_analysis.dq.dq_result`, and a blocking failure writes nothing. Not yet: quarantine, GX validation of silver and later layers.*

1. The job computes the result DataFrame for day D.
2. It runs the GX suite on that DataFrame (nothing written yet).
3. On a blocking failure: the task fails, **the old partition D stays**, and the failing results are still written to `dq_result`. Downstream tasks do not run, since they depend on it.
4. With warnings only: overwrite partition D and record the warnings.
5. For a table with quarantine turned on (for example transactions missing an `account_key`): failing rows are split off into `aml_analysis.dq.dq_quarantine_<table>`, and the rest continues. Quarantine is **off** by default, because AML data with a part missing easily leads to silently missed alerts; only turn it on for tables where you accept that.

Validating the DataFrame before writing is simpler than writing to a staging table and renaming, and is enough for `replaceWhere`. The price: without `cache` the DataFrame is computed twice (once to validate, once to write); for the large IBM tables, `persist` before validating.

### 8.6 Quality results table (new)

`aml_analysis.dq.dq_result`, grain: one check on one table in one run.

| Columns | Meaning |
|---|---|
| `table_name`, `business_date`, `run_id` | Table, day, run |
| `check_type`, `engine`, `level` | Type of check, the engine that ran it (`gx` or `aml`), block or warn |
| `success`, `observed_value`, `expected`, `unexpected_count`, `published` | The result, and whether the partition was written after the gate |
| `contract_id`, `contract_version`, `rule_id` | Contract, version, and the `id` of the rule in the contract (traces which rule produced the check) |
| `checked_at` | When |

This table feeds the quality dashboard in Superset and is the source for DataHub if the GX action cannot be used (section 8.8).

### 8.7 DataHub: where metadata comes from

*Since 30 Dec 2026 (`deploy/values/datahub/README.md`): DataHub 1.10.0 without Kafka, sign-in through Keycloak for four groups. The DAG `metadata_sync` (`dags/aml_common/metadata_sync.py`) fills it every day through DataHub's REST API (OpenAPI v3), in one task with no Spark. Not built yet: Airflow runs and MLflow.*

| Kind of metadata | Source | How |
|---|---|---|
| Datasets, schemas | UC OSS | `metadata_sync` reads the UC OSS REST API. A table that UC OSS no longer has is hidden in DataHub, not erased |
| Owners, domain, descriptions, C0–C6 tags | ODCS contracts (`team`, `description`, `classification`) | The same DAG, reading the files from Git |
| The contracts themselves | ODCS files | DataHub's `odcs` source, **only once** it leaves beta (section 8.8) |
| Table lineage | `governance/lineage.yaml` | Declared, one entry for each job; a test compares it with the code of the jobs (`processing/tests/test_lineage.py`) |
| Column lineage | `governance/column_lineage.json` | Not declared: made from the code. CI runs the jobs with OpenLineage on empty tables (`processing/tools/column_lineage.py`) and fails when the committed file is not what the code gives. DataHub shows from which columns each column is made and how; joins, filters and groups, which touch every column, are the property `rows_decided_by`. OpenLineage does not run in the cluster: it knows the open source Unity Catalog on Spark 4 only, and there no job depends on DataHub |
| Pipelines, tasks, runs | Airflow | Later: DataHub's Airflow plugin. Today a table only names the DAG that writes it |
| Check results | `dq_result` | One state for each rule: red while the newest result of one load (a day, an IBM variant) is a failure. Each rule has a sentence, its logic as SQL, why it is there, what happens when it fails, its columns if it has any, and its numbers: how many rows passed out of how many, in the newest load and in all, or the two numbers of a comparison, or the keys not found. A check of the names and types of the columns reads no row and has no number. The words come from the contract and, for a rule written in SQL, from `governance/rule_notes.yaml`. Numbers of rows only, never an observed value (G13); for a table whose rows are answers (the labels, the planted names of IBM) only the percentage, because its number of rows tells how many labels there are |
| Data contract of a table (page Quality, Data Contract) | `contracts/` | The columns, compared with Unity Catalog at each run, and every rule of the file with its state. A rule that never ran is shown without a result. The text of the file is kept with it |
| Models | MLflow | DataHub's MLflow source (optional) |
| Business terms | `governance/glossary.yaml` (24 terms) | Alert, case, STR, typology, structuring, money mule… taken from document 02 |

**Owners and classes (approved on 30 Dec 2026).** Each contract names its owner and its producer in `team`, and the class of the table in `customProperties.classification`:

| Tables | Owner | Class of the table |
|---|---|---|
| Bronze | `grp_admin` | C5: sealed whole, because labels are mixed into it |
| Silver, features | `grp_admin` | C2; the name columns of `account_ext` are C3 |
| `aml_labels.*` | `grp_validator`: independent, and may read every label, which `grp_admin` may not | C5 |
| `dq_result` | `grp_admin` | C6 |

The producer is `svc-pipeline` everywhere. These fields are shown, they give no right; a test checks them (`governance/tests/test_metadata.py`).

Why the project writes its own DAG instead of using DataHub's built-in ingestion (checked on 30 Dec 2026):

- The `unity-catalog` source is written for Databricks: it uses the Databricks SDK and needs the `workspace_url` of a workspace. We **have not tried it** on UC OSS. After moving to Databricks Free Edition, use that source.
- The `odcs` source is not stable yet (section 8.8).
- The Delta Lake source reads the files of the tables, so its identity would need the right to read the data. `svc-metadata` must not have it (G15).
- None of them knows `dq_result`, `governance/lineage.yaml` or the glossary, so a script would be needed anyway.

The biggest risk in this module is **mismatched identifiers (URNs)**: two tools that name the same table differently create two datasets, and lineage breaks. That is why one program writes everything, with one name, `catalog.schema.table`. DataHub's Spark plugin may name a table by its S3 path (`s3a://aml-lake/...`); whoever adds it later must first check which URN DataHub receives from it.

Additional negative tests for this module:

| # | Identity | Action | Correct result |
|---|---|---|---|
| G13 | Any DataHub user | View sample values or column statistics of `aml_labels.*` or `customer_name` | No data (profiling off) |
| G14 | `investigator` | Log in to DataHub | Denied |
| G15 | `svc-metadata` | Read a data table through Spark or MinIO | Denied |
| G16 | Any job | Write a partition when GX reports a blocking failure | The old partition stays |

Results of 30 Dec 2026, after the first run of `metadata_sync` on the cluster (35 tables, 916 rules):

- **G13 passed.** DataHub holds no column statistics and no sample, and the check results carry counts only. Since 30 Dec 2026 a number of rows is taken from `observed_value` and `expected`, and only when the whole text is such a number; any other text stays out, and a test checks it.
- **G14 passed.** `investigator1` was refused, `admin1` got in.
- **G15 passed.** With the keys of `svc-metadata`, MinIO and Unity Catalog refused all 34 other tables; only `dq_result` could be opened. Tried directly on both, not through Spark, which uses the same two keys.

### 8.8 State of the GX–DataHub integration

DataHub's documentation says the `acryl-datahub-gx-plugin` plugin has a separate `DataHubValidationAction` class for GX 1.x (`datahub_gx_plugin.action_v1`) and supports the Spark engine; but its note on Spark says Spark testing was done on GX 0.18. So the combination GX 1.x + Spark DataFrame + DataHub **may not work**. The fallback is already in the design: GX always writes `dq_result`, and `metadata_sync` reads that table and pushes assertions into DataHub. **The project uses this fallback**; the GX action is not installed.

On putting the contracts themselves into DataHub: DataHub has an `odcs` source that reads ODCS v3.0–v3.2 files, but it models each contract as a logical dataset, and these only appear in the UI when the `LOGICAL_MODELS_ENABLED` flag is on (off by default, in beta). DataHub's API for creating data contracts is only in the Cloud edition. So on DataHub Core the project only pushes **metadata taken from the contracts** (owners, descriptions, classification) and **check results**, not the contracts themselves; add them once the `odcs` source is stable.

## 9. Missing pieces I added

| Piece | Why it is needed | Minimal proposal |
|---|---|---|
| System monitoring | Otherwise you cannot tell whether a job died from lack of RAM or from data | kube-prometheus-stack (already P2); dashboards for DAG run time, how many days behind, executor memory, GX results; the Spark History Server (section 3.6) for the stage-level detail of a finished job |
| Alerting | Nobody is watching | Airflow notifies on DAG failure (email or Telegram); alert only on task failure and when more than 2 days behind |
| Backup and restore | One node, one disk; if it breaks, everything is gone | `mc mirror` MinIO (except `aml-landing`) and `pg_dump` every database (the shared Postgres and DataHub's) to a disk outside the cluster, daily; test a restore once |
| Secret management | MinIO keys and Keycloak client secrets would sit in the gitops repo | Sealed Secrets (decided); rotate a machine identity's MinIO keys when revoking it |
| Dev environment | Never test code on prod | Docker Compose with small sample data (CI tier B); only `analyst` has rights in dev |
| Data contracts | DQ and the catalog need one shared definition | ODCS v3 + Data Contract CLI, section 8.2 |
| Timeliness commitment | "When is it done" decides the freshness alert | Gold for day D exists before 9 am on D+1 when the laptop is on; no commitment while it is off |
| Runbook | When something breaks, know what to do | One page per common failure: gate blocked, Spark out of memory, OPA not responding, DataHub not receiving lineage |
| Architecture decision records (ADRs) | Many decisions changed back and forth (Ranger → OPA, automatic → validated) | One short file per decision in the repo; the existing D1–D6 and Q1–Q4 tables are the starting point |

## 10. Resource budget

**Measured on 28 Dec 2026** (Prometheus, 7 to 12 days, node of 21.5 GiB), before DataHub:

| What | Memory |
|---|---|
| The platform, idle, after Grafana, Keycloak and Unity Catalog were made lighter | 7.5 GiB (8.4 before) |
| The platform while a job runs (MinIO and Airflow grow) | about 10 GiB |
| One job, used: driver 2.0 GiB, each executor 4.0 GiB | 6 GiB with 1 executor, 10 GiB with 2 |
| One job, requested (what the scheduler reserves): driver 2.8 GiB, each executor 4.2 GiB | 7.0 GiB with 1 executor, 11.2 GiB with 2 |
| DataHub (GMS, frontend, OpenSearch, its own Postgres, no Kafka) | 2.3 GiB right after the start, measured outside the cluster |

So DataHub and a job with 2 executors do not fit together. The choice (28 Dec 2026): **DataHub stays on and every job has 1 executor**. For a long IBM backfill, one pull request switches DataHub off and sets `EXECUTORS = 2`; another one switches back.

The laptop is a second limit: it has 31.4 GiB, the VM may take 22 of them and does not give memory back. On 28 Dec 2026 the browser and the VM together filled it and the kernel killed the VM. The laptop now has 16 GB of swap; keep the browser small while jobs run.

The figures below are the **first estimates**, kept for the parts that do not exist yet (Superset, MLflow, Kyuubi).

| Group | Estimated RAM |
|---|---|
| Base: Postgres, MinIO, Keycloak, UC OSS, OPA | 3–4 GB |
| Airflow (scheduler, API server, triggerer) | 2 GB |
| MLflow (0.5 GB without its job workers, 2.7 GB with them; measured on 2 January 2027), Kyuubi server (its engine counts as Spark) | 1.3 GB |
| Spark History Server and its login proxy | 0.5–1 GB |
| Spark Operator (controller and webhook) | 0.2–0.5 GB |
| Monitoring (Prometheus, Grafana) | 1.5–2 GB |
| Superset | 1 GB |
| DataHub (GMS, frontend, OpenSearch, and Kafka, which is no longer used) | 5–8 GB |
| One Spark job (driver + 2 executors; 1 since 28 Dec 2026) | 8 GB |
| **Total** | **about 22–27 GB** |

On DataHub: DataHub's support page recommends at least 8 GB of RAM for Docker when running the quickstart, and one user reported version 0.12.1 using a little over 5 GB. It is the heaviest component after Spark.

Consequence: the 32 GB also has to cover Windows and WSL2, so the system **just fits, with no headroom**. Three ways to stay safe:

1. Set an explicit WSL2 memory limit in `.wslconfig` (for example 26 GB) and set `requests`/`limits` on every pod.
2. When running a large IBM backfill, scale DataHub and Superset to 0 replicas. Nothing is lost: lineage is declared in Git, not sent by the jobs, so the next run of `metadata_sync` brings the catalogue up to date. Pause that DAG while DataHub is down, or its run fails.
3. If it is still not enough, drop Superset first (Grafana reads `dq_result` and `rule_performance` through aggregates exported to Postgres), and only then consider DataHub.

## 11. Not verified

| Item | Impact if wrong | How to check |
|---|---|---|
| DataHub's `unity-catalog` source works with UC OSS | None: the custom script already exists | Try a recipe pointing at UC OSS |
| The Spark plugin's URNs match the catalog names | Broken lineage | Run one job and look at the URN |
| GX 1.x + Spark + DataHub action | Results not visible in DataHub | Use the `dq_result` fallback. **Checked on 17 Dec 2026: GX 1.25.0 runs on the Spark 3.5.2 of the image `aml-spark`** (six expectations on a DataFrame gave the right answers, about 3 s); the DataHub action is still not tried. GX sends usage statistics unless `GX_ANALYTICS_ENABLED=false`; the gate sets it |
| `engine: aml` is valid under the ODCS JSON Schema | Project-specific checks must be declared differently | Run `datacontract lint` on a sample file |
| Data Contract CLI works in CI with ODCS v3.2 | No linting or breaking-change detection | Run it on a sample contract |
| Superset → Kyuubi passes the right user | Dashboards bypass OPA | Test with `auditor` and a masked column |
| UC connector 0.2.x (Spark 3.5) works with the UC 0.8 server | Must switch to option B or C in section 3.5 | A job that reads and writes one table through UC, with temporary credentials |
| Spark 3.5.2 + Delta 3.2.1 + UC connector + OPA extension + DataHub plugin jars run together | Nothing runs | Build the image first |
| The OPA input shape of UC OSS 0.8, MLflow OSS alias permissions | Covered in documents 06, 07 | As in those documents |
| The RAM budget in section 10 | Pods get OOM-killed | Measure with Prometheus once the base is up |
| ~~A running job shows nothing until its first rolled piece closes~~ **Checked 15 Dec 2026, and it is the rule, not a risk:** a job of 1 to 3 minutes (about 150 KB of log) has only `appstatus_<id>.inprogress` in `aml-sparklogs/events/` while it runs and appears in the History Server about a minute after it ends; the minimum of `spark.eventLog.rolling.maxFileSize` is 10 MiB, so it cannot be tuned for short jobs | A running job is not in "incomplete applications" | To watch a running job open the UI of its driver: `kubectl -n aml port-forward <name>-driver 4040:4040`, then `http://localhost:4040` |
| The Spark 3.5.2 History Server can replay logs that contain events from the OPA extension and the DataHub plugin | An application shows as empty or fails to load | Open the UI of one daily job |
| The Airflow failure callback can build the History Server link from the `SparkApplication` status | No link in the alert; the UI is opened by hand | Fail one task on purpose |

## 12. Approved proposals (10 Dec 2026)

| Proposal | Applied to |
|---|---|
| New buckets `aml-mlflow`, `aml-evidence` | Document 06 (bucket table) |
| Schema `aml_analysis.dq` (`dq_result`, `dq_quarantine_<table>` when enabled), table `aml_shared.config.ingest_watermark` | Documents 03, 04, both Excel files, both SQL files |
| Machine identities `svc-metadata`, `svc-mlops` | Document 06 (section 2.2, machine matrix) |
| New tools: DataHub, GX Core, Data Contract CLI (CI only), Superset | This document; rights in document 06 |
| Versions: option A | Section 3.5 |
| DataHub, Superset and `svc-metadata` rights; tests G13–G16 | Document 06 |
| From document 07: the `validator` role, the 8-week holdout in C5 and how it is blocked, the "to `champion`" row in the four-eyes table, G1–G12, the Postgres `model_gov` schema | Documents 06, 07, 03, 04 |
| ODCS contracts are the source of table schemas | Section 8.2, documents 03, 04 |
| Fix foreign keys referencing multi-column primary keys | Both SQL files |

## 13. Proposals awaiting approval (12 Dec 2026)

| Proposal | Applied to |
|---|---|
| Spark History Server with an `oauth2-proxy` in front (`spark-history.aml.localhost`) | This document (sections 1.4, 3.2, 3.6, 7, 9, 10, 11) |
| New bucket `aml-sparklogs`, 14-day lifecycle | This document (4.2, 4.4); document 06 (bucket table) |
| New machine identity `svc-history`; write access to `aml-sparklogs` for the six job identities | Document 06 (2.2, 4.2, 6.2, 6.3, 6.4, 7.1, 7.2) |
| Tests G17–G19 | Document 06 (8.1) |

Built and tested on 12 and 13 Dec 2026: the bucket, the identity, the policies, the image, the chart, the Application, Keycloak with PostgreSQL, the login proxy and the Ingress (section 3.6). Not built: the Spark job template. Tests G17 and G19 and the secret-key part of G18 ran for real (document 06, section 8.1).

## Sources

- Open Data Contract Standard (ODCS), v3.2.0: https://bitol-io.github.io/open-data-contract-standard/latest/home
- ODCS: schema, data quality, full example: https://bitol-io.github.io/open-data-contract-standard/latest/data-quality/
- Data Contract CLI: https://github.com/datacontract/datacontract-cli
- DataHub ODCS source (beta, needs the `LOGICAL_MODELS_ENABLED` flag): https://docs.datahub.com/docs/generated/ingestion/sources/odcs

- Delta Lake compatibility with Spark and Unity Catalog: https://docs.delta.io/releases/
- Delta Lake 3.3 built on Spark 3.5.3: https://delta.io/blog/delta-lake-3-3
- Delta 3.3 on Spark 3.5.1 (NoClassDefFoundError): https://docs.acceldata.io/odp/documentation/delta-lake-with-spark
- Kubeflow Spark Operator: https://github.com/kubeflow/spark-operator
- Spark monitoring and the History Server (3.5.2): https://spark.apache.org/docs/3.5.2/monitoring.html
- Hadoop S3A (3.3.4): https://hadoop.apache.org/docs/r3.3.4/hadoop-aws/tools/hadoop-aws/index.html

- DataHub Great Expectations plugin: https://docs.datahub.com/docs/metadata-ingestion-modules/gx-plugin
- DataHub Great Expectations integration (Spark version note): https://docs.datahub.com/docs/metadata-ingestion/integration_docs/great-expectations
- DataHub Databricks / Unity Catalog source: https://docs.datahub.com/docs/generated/ingestion/sources/databricks
- DataHub Delta Lake source (with `aws_endpoint_url` for MinIO): https://docs.datahub.com/docs/generated/ingestion/sources/delta-lake
- DataHub and OpenLineage, Spark plugin: https://docs.datahub.com/docs/lineage/openlineage
- DataHub: Docker resource requirements: https://support.datahub.com/hc/en-us/articles/41912048523163-Docker-Compose-Deployment-Issues
- DataHub forum, real quickstart RAM usage: https://forum.datahubproject.io/t/recommended-vm-specs-for-deploying-datahub-for-a-poc/755
