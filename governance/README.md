# governance

`aml_governance` (uv workspace member): data contracts to checks, and the quality gate of the jobs (doc 08 s8). `ddl.py` (table definitions from the contracts, run by hand and checked by CI) lives next to the package.

| Module | Role |
|---|---|
| `contracts.py` | An ODCS v3 contract to a list of `Check`s: columns, types, `required`, `unique`, primary key, `invalidValues` with `validValues`, `rowCount`, `type: sql` ("count of bad rows is 0"), and the `aml` check `row_count_vs_manifest`. Anything it does not understand is an error, never skipped (`type: text` rules are for readers). `severity: error` blocks, any other severity warns. |
| `gate.py` | Runs the checks on the DataFrame of a day with Great Expectations 1.25 (the `aml` checks in plain code) and says whether a blocking check failed. Switches GX usage statistics off. |
| `results.py` | The rows and the Spark schema of `aml_analysis.dq.dq_result` (columns of the DDL of doc 03). |

How a job uses it: `ingestion/src/aml_ingestion/job.py` reads the contract of its table from `/opt/aml/contracts` (copied into the image), runs the gate before writing,
records every result in `dq_result` (`published` says whether the partition was written), and writes nothing when a blocking check failed.
`svc-pipeline` may write only `aml_analysis.dq` for this (OPA `data.json`, MinIO policy).

```bash
uv run pytest governance        # needs Java: the tests run Great Expectations on a local Spark
```

## The words of the rules

DataHub shows each rule with a sentence, its logic, and why it is there (`dags/aml_common/rule_text.py`). For the checks that follow from a contract (types, required, keys,
allowed values) the words are made; a rule written in SQL needs an entry in `rule_notes.yaml`, and a test fails without it.

## Lineage

`lineage.yaml` (table to table) is declared; `column_lineage.json` (column to column) is made from the code of the jobs. When the workflow `lineage` fails after a
change of a job, look at the difference it prints, take the file from its artifact `column-lineage`, and commit it. When `tests/test_column_lineage.py` fails, a
label or a customer name reaches a table that must not have it: change the job; add an exception only when it tells nothing, and say why.

Not built yet: the quality gate for silver and later layers, quarantine, volume and freshness checks, pushing the results into DataHub.
