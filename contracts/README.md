# contracts

ODCS v3 data contracts, one YAML per table (doc 08 s8.2): `<schema>/<table>.<source>.odcs.yaml`, or `<schema>/<table>.odcs.yaml` for a
table that both sources share.
The ten bronze tables have a contract each (rules for the quality gate included), and so have the silver tables (`silver/`) and the label tables (`labels/`, one contract per source, because `aml_labels` has one schema per source). The quality rules of a silver or label table are written when the job that loads it is. The contract is the only thing people edit.

```
1. edit a contract                     contracts/<schema>/...
2. generate                            uv run --with pyyaml python governance/ddl.py      -> dags/aml_common/generated/tables.json
3. pull request                        CI lints the contracts, tests the generator, and checks that the generated file is committed
4. merge                               the DAG schema_apply (identity svc-schema, daily or by hand) creates the missing tables
5. jobs                                read and write by name; they never create or alter a table
```

A table that already exists and differs from its contract is **not** changed: the DAG fails and names it. Changing the columns of a table
with data needs a migration that is not written yet. The first two contracts were generated from the column dictionary of doc 03
(`docs/eng/AML_data_model_EN.xlsx`); quality rules (GX) are not in them yet.
