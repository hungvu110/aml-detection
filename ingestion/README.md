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

Only `ibm/trans` is mapped so far; `amlgentex/tx_log` is next (add a `Dataset` to `datasets.py`).

```bash
uv run pytest ingestion        # needs Java; the tests start a local Spark
```

Tested locally on the real file `ibm/trans/variant=HI-Small/business_date=2022-09-01` (1,114,921 rows, gate open). Not tried yet: the write itself
(`replaceWhere` through a Unity Catalog name) and the run on the cluster.
