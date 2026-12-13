# Handoff: the Spark application that loads `aml-landing` into `bronze`

Written on 13 Dec 2026 so that a new working session (a person or a coding agent with no memory of earlier ones) can build the first real Spark job.
Facts below were read from the repository, the cluster and the data on that day. Where something was **not** tried, it says so.

## 1. The task

Write the landing → bronze Spark job (design: document 08 sections 2.2, 2.3, 3.1, 3.2; model: document 03), package it, and run it from Airflow.

Agreed with the project owner: **start with `bronze.trans` (IBM), one day of data of the variant `HI-Small`**, prove it end to end, then `bronze.tx_log` (AMLGentex), then the schedule and catch-up.

```
DAG (day D): wait for the manifest of D -> SparkKubernetesOperator -> SparkApplication (PySpark, identity svc-pipeline)
   read aml-landing/<src>/<dataset>[/variant=V]/business_date=D/ -> map to the contract's columns -> check against the manifest
   -> overwrite day D of the bronze table (re-running never duplicates)
```

## 2. How to work in this repository

The owner's rules (they also apply to a coding agent):

- Talk to the owner in Vietnamese. Code, comments, commit messages, READMEs and documents are in English; `docs/vi/` is the Vietnamese copy of `docs/eng/`.
- **No AI identity in commits**: no `Co-Authored-By` or similar trailer. The author is the owner's git user.
- Never print or commit a secret. Passwords, keys and client secrets live only in Kubernetes Secrets (`deploy/scripts/create-secrets.sh`). The repository is **public**.
- `dataset/` and the OpenSanctions snapshot are read only. The owner has changed the passwords of some realm users and updated the Secret: read it, never reset it.
- State what will be deleted, how to undo it and why, before deleting anything.
- Changes reach the cluster only by pull request → CI → merge (`gh pr merge --rebase --delete-branch`) → Argo CD (polls every 2 to 3 minutes). Merge only when **every** run of the last commit succeeded.
- Stage files by name or check `git status` before committing: an editor extension once added its caches with `git add -A`.

Traps met on this machine: a local command hook may rewrite `grep`, `curl`, `ls` and `helm show` output (use full paths when output looks wrong); it may refuse a command line that holds both `git commit`
and a `-n` flag, so commit in its own command; files under `/tmp` do not survive a reboot.

## 3. What already runs (namespace `aml` unless said)

| Piece | What you need to know |
|---|---|
| Argo CD | one Application per file in `deploy/argocd/apps/`; 14 applications, all Synced and Healthy on 13 Dec |
| MinIO | `http://minio.aml.svc.cluster.local:9000`; buckets `aml-landing`, `aml-bronze`, `aml-lake`, `aml-labels`, `aml-config`, `aml-sparklogs`, ... One key per identity (Secret `minio-users`) |
| Unity Catalog 0.8 + OPA | catalogs `aml_amlgentex`, `aml_ibm`, `aml_labels`, `aml_shared`, `aml_analysis`; rights in `deploy/helm/opa/files/data.json` |
| Spark Operator 2.2.1 | runs `SparkApplication`s of the namespace `aml` |
| Airflow 3.2.2 | https://airflow.aml.localhost ; `KubernetesExecutor`; DAGs by git-sync from `dags/` on `main`; pool `spark` has 1 slot. `deploy/values/airflow/README.md` |
| Spark History Server | https://spark-history.aml.localhost ; every job built by the template writes its event log there |
| Keycloak | realm `aml` (people and one client per machine identity), realm `platform` (Argo CD) |

Everything else is in the READMEs of `deploy/values/*`. Inside the cluster, `*.aml.localhost` and `*.platform.localhost` resolve to Traefik because of a CoreDNS rule (`deploy/scripts/patch-coredns.sh`).

## 4. Building blocks for the job (all checked)

**The image** `ghcr.io/hungvu110/aml-spark` (`deploy/images/spark`): Spark 3.5.2 with Python 3, Delta 3.2.1, S3A, and the Unity Catalog connector 0.2.0 with two patches
(it sets no S3 key when UC vends none, so a job keeps its own MinIO key; it signs in to UC by itself). The current tag is `AML_SPARK_IMAGE` in `deploy/values/airflow/values.yaml`, written by the workflow `spark-image`.
No GX, no OPA extension, no DataHub plugin, no pytest.

**The job template** `dags/aml_common/spark_app.py`, the only way a `SparkApplication` is built:

```python
spark_application(name="bronze-trans-{{ ds_nodash }}", identity="svc-pipeline",
                  main_file="local:///opt/aml/landing_to_bronze.py", arguments=["ibm", "trans", "{{ ds }}"],
                  catalogs=("aml_ibm",), driver_memory="2g", executors=2, executor_cores=2, executor_memory="3g")
```

It adds the event log, Delta, the S3A settings and the identity's MinIO key to driver and executors; with `catalogs` it also lets the driver sign in to UC. No token or secret is written in the job.

**The DAG pattern** is `dags/spark_smoke.py`: the Airflow task pod runs as the same identity (`executor_config` with `service_account_name`), `random_name_suffix=False`, `pool="spark"`.
The task name of the job must be `<dag>-<task>-<ds_nodash>` (document 08 section 3.6). `python -m unittest discover -s dags/tests` needs no Airflow.

**The tables** come from data contracts (`contracts/README.md`). `aml_ibm.bronze.trans` (`s3://aml-bronze/trans/ibm`) and `aml_amlgentex.bronze.tx_log` (`s3://aml-bronze/tx_log/amlgentex`) exist, are **empty**, and are
partitioned by `ingest_date`. A job reads and writes them **by name** and never creates or alters a table. The DAG `schema_apply` (identity `svc-schema`) creates the missing ones; a table that differs from its contract makes it fail.

**Rights of `svc-pipeline`:** MinIO read and write on `aml-landing`, `aml-bronze`, `aml-labels`, `aml-lake/silver`, `aml-lake/features`; in UC, `SELECT` and `MODIFY` on the `bronze` schemas. It cannot create tables.
Admission policies of the cluster refuse a pod that uses another identity's key, and a job identity that submits a job under another account.

**Checked with this image:** reading and writing a table by name through UC, appending, and reading the two real tables. **Not checked:** overwriting with `replaceWhere` through a UC name, and any job with a real volume.

## 5. The data in `aml-landing`

1454 objects, 13.1 GiB. Layout `aml-landing/<source>/<dataset>[/variant=V]/business_date=D/`, each folder with Parquet files and `_manifest.json` (written last by the replayer, `datagen/src/aml_datagen/landing/`):

```json
{"source": "ibm", "dataset": "trans", "business_date": "2022-09-01", "drop_id": "20261212T085658Z", "schema_version": "1",
 "files": [{"path": "part-00000.parquet", "rows": 1114921, "sha256": "..."}], "total_rows": 1114921,
 "dropped_at": "2026-12-12T08:56:58Z", "variant": "HI-Small"}
```

A day that is dropped again goes into `.../business_date=D/drop_id=<id>/` with its own manifest; take the newest (`dropped_at`). No day has been dropped twice so far.

| Dataset | Days | Rows | Largest day |
|---|---|---|---|
| `ibm/trans/variant=HI-Small` | 18 (2022-09-01 to 09-18) | 5,078,345 | 1,114,921 |
| `ibm/trans/variant=HI-Large` | 165 (2022-08-01 to 2023-01-12) | 179,702,229 | 5,379,624 |
| `ibm/trans/variant=LI-Large` | 164 (2022-08-01 to 2023-01-12) | 176,066,557 | 5,267,847 |
| `amlgentex/tx_log` | 365 (2025) | about 15,000 on 2025-01-01 | not measured |

Static sets (`accounts`, `patterns`, the name seeds, ...) sit under the first day only.

**`ibm/trans` file columns → contract columns** (`contracts/bronze/trans.ibm.odcs.yaml`):

| File (Parquet) | Type | Table column |
|---|---|---|
| `variant` | string | `variant` |
| `Timestamp` | timestamp[us], no time zone | `ts` (timestamp) |
| `From Bank`, `from_account_raw`, `To Bank`, `to_account_raw` | string | `from_bank`, `from_account_raw`, `to_bank`, `to_account_raw` |
| `Amount Received`, `Amount Paid` | double | `amount_received`, `amount_paid` |
| `Receiving Currency`, `Payment Currency`, `Payment Format` | string | the same in snake_case |
| `Is Laundering` | int8 (**label**) | `is_laundering` (int) |
| `business_date` | date | not a column of the table: it equals `ingest_date` |
| (added by the job) | | `source_file` (string), `ingest_date` (date, = D) |

**`amlgentex/tx_log` file columns** (`contracts/bronze/tx_log.amlgentex.odcs.yaml`): `shard_id` string, `step` int32, `type`, `amount`, `nameOrig`, `nameDest`, `bankOrig`, `bankDest`, `daysInBankOrig`, `daysInBankDest`,
`phoneChangesOrig/Dest` (int16), `oldbalance*`/`newbalance*`, `isSAR` (int8, **label**), `patternID`, `modelType` (int16, **labels**), and a column `shard` that the contract does not have. Names go to snake_case
(`name_orig`, `is_sar`, ...); `shard_id` is a string in the file and an **int** in the contract.

## 6. Rules the job must follow (document 08 section 2.3)

1. Read exactly the files the manifest lists; declare the schema from the contract, never infer it. An unknown or missing column stops the job.
2. Bronze gate before writing: row count and sha256 of each file match the manifest; every row's `business_date` is D.
3. Overwrite day D, never append.

## 7. Open points to settle while implementing

1. **Three IBM variants share one table and one partition `ingest_date`.** `replaceWhere "ingest_date = D"` for one variant would delete the other two. Either load all variants of a day in one job, or use
   `replaceWhere "ingest_date = D AND variant = 'V'"`. Neither is tried.
2. **The contract lacks `run_id` and `loaded_at`,** which document 08 asks for. Adding them changes an existing table, which `schema_apply` refuses; the tables are still empty, so an admin can drop the registration and the
   log and let the DAG recreate them. Decide before loading data.
3. **Timestamps:** the file's `Timestamp` has no time zone, which Spark 3.5 reads as `timestamp_ntz`; the table column is `timestamp`. Set the session time zone to UTC, cast, and check the values after writing. Not tried.
4. **Disk space.** MinIO has six 10 GiB drives with erasure coding 3+3, so about 30 GiB of usable space (estimate), and landing already uses 13 GiB. `HI-Small` fits easily; loading both `Large` variants into bronze,
   then silver, will probably not. Measure the size of one day before any backfill.
5. **Where the code lives and how it gets into the image.** `ingestion/` is meant to hold it (a uv workspace member `aml_ingestion` with tests, see its README). The image is built from the context `deploy/images/spark`
   only, so either the build context and the paths of the workflow `spark-image` change, or the job file moves under that folder. The owner was told the code would be baked into the image.
6. **Data quality** beyond the manifest check (GX suites from the contracts) does not exist yet.
7. **UC token** lasts 24 hours and is not renewed.

## 8. Suggested order

1. Decide points 1, 2 and 5 with the owner.
2. Write the mapping and the gate as plain functions with tests first (PySpark locally), then the job's entry point.
3. Put it into the image; run it by hand for `HI-Small`, `2022-09-01`, with a `SparkApplication` built by `spark_application`. Check the row count (1,114,921), a sample of `ts` and amounts, and that running it twice
   gives the same count.
4. Add the DAG (manifest sensor, then the job), run it from Airflow, look at it in the History Server.
5. Then `tx_log`, then catch-up.

## 9. Elsewhere in the project (not part of this task)

Not built: silver and later layers, their contracts (about 60 tables in document 03), the generator of the rights from `policy.yaml`, DataHub, MLflow, Kyuubi, the OPA Spark extension, alerts of Airflow.
Waiting on the owner: whether to split the Argo CD `root` application per project. `deploy/argocd/flow.html` does not show Airflow or the UC UI yet.
