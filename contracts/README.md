# contracts

ODCS v3 data contracts, one YAML per table (doc 08 s8.2): `<schema>/<table>.<source>.odcs.yaml`, or `<schema>/<table>.odcs.yaml` for a
table that both sources share.
The ten bronze tables have a contract each (rules for the quality gate included), and so have the silver tables (`silver/`) and the label tables (`labels/`, one contract per source, because `aml_labels` has one schema per source). The quality rules of a silver or label table are written when the job that loads it is. The contract is the only thing people edit.

Every contract also says, for the catalogue (doc 08 s8.7; `governance/tests/test_metadata.py` checks it):

| Field | Meaning |
|---|---|
| `team.members`, role `owner` | The Keycloak group that answers for the data: `grp_admin`, and `grp_validator` for the labels, which it may read and `grp_admin` may not |
| `team.members`, role `producer` | The machine identity that writes the table |
| `customProperties.classification` | The class of the whole table, C0 to C6 (doc 06 s3) |
| `classification` of a column | Only where the column has another class than its table, or where the class must be seen: names (C3) and labels (C5) |

These fields give no right to anyone: the rights are in OPA and MinIO. The business terms are in `governance/glossary.yaml`.

```
1. edit a contract                     contracts/<schema>/...
2. generate                            uv run --with pyyaml python governance/ddl.py      -> dags/aml_common/generated/tables.json
3. pull request                        CI lints the contracts, tests the generator, and checks that the generated file is committed
4. merge                               the DAG schema_apply (identity svc-schema, daily or by hand) creates the missing tables
5. jobs                                read and write by name; they never create or alter a table
```

A table that already exists and differs from its contract is **not** changed: the DAG fails and names it. Changing the columns of a table
with data needs a migration that is not written yet. DataHub shows each contract on the page Quality, Data Contract of its table (DAG `metadata_sync`).

Tables that the gate has never checked (30 Dec 2026): `bronze.trans` of IBM, whose days were loaded on 15 and 16 December, before the gate existed
(the silver tables built from it were checked), and `dq_result`, which the gate writes.
DataHub says of these two that the contract is not validated yet.
