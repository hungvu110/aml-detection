# ingestion

Landing to bronze (doc 08 s2.3). `aml_ingestion` is a uv workspace member; it is **not** installed with pip: the image `aml-spark`
(`deploy/images/spark`) copies `src/aml_ingestion` to `/opt/aml/lib`, and the entry point is `/opt/aml/landing_to_bronze.py`.

```
landing_to_bronze.py <source> <dataset> <business_date> --run-id <id> [--variant V]
```

| Module | Role |
|---|---|
| `datasets.py` | The file columns of each landing dataset, declared (never inferred), their table columns and types, the landing path and the `replaceWhere` condition. A test keeps them equal to the contract. |
| `manifest.py` | Pick the newest manifest of a day; the bronze gate (`verify`): manifest identity, row count and sha256 per file, dates, total. |
| `transform.py` | Check the file schema, count rows and wrong dates per file, build the bronze DataFrame (columns in the order of the contract, `ts` read as UTC). |
| `job.py` | Orchestration: find the manifests, hash the files inside the JVM, open the gate, then replace the partition(s) of the day. Writes nothing if the gate is closed. |

All ten landing datasets are mapped (add a `Dataset` to `datasets.py` for another one). `ibm/trans` and `amlgentex/tx_log` run from the Airflow DAGs
`bronze_*` and were checked on the cluster: row counts against the landing zone, values of one day against the source file. The eight static sets
(`accounts`, `alert_models`, `normal_models`, `customer_name_seed`, `run_config` of AMLGentex; `accounts`, `patterns`, `entity_name_seed` of IBM) are one file each,
not partitioned by day, and are loaded once by the DAG `bronze_static_datasets`; each is replaced as a whole (AMLGentex) or by its variant (IBM).

## Table maintenance (doc 08 s3.4)

`maintain.py` (entry `/opt/aml/maintain_tables.py <catalog.schema.table> ...`, run by the DAG `aml_weekly`) runs `OPTIMIZE` and `VACUUM`.
`OPTIMIZE` compacts only files below 8 MB (into files of at most 128 MB): the disk is narrow, and Delta's default would rewrite almost every
file and keep the old copy for 7 days. `VACUUM` keeps 7 days. Tables come from the data contracts.

```bash
uv run pytest ingestion        # needs Java; the tests start a local Spark
```
