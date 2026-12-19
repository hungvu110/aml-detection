# processing

Bronze to silver Spark jobs (doc 03, doc 08 s3). A uv workspace member: `src/aml_processing/`, `tests/`.

| Module | What it does |
| --- | --- |
| `silver_static.py` | Plain DataFrame functions: bronze to `account`, `account_ext` and (IBM) `bank`. No table is read or written here |
| `static_job.py` | The job `bronze_to_silver_static.py <source> <business_date> --run-id <id>`: reads the bronze tables, builds the silver tables, opens the quality gate on each, and only when every gate is open replaces the tables |

The DAG is `dags/silver_static_datasets.py` (by hand, one Spark job for each source, identity `svc-pipeline`). The tables come from the contracts in
`contracts/silver/`; the job never creates one. The checks of the gate are the rules of those contracts, and every run writes its results to
`aml_analysis.dq.dq_result`.

Decisions that the code carries:

- The key of an IBM account has the variant where AMLGentex has the shard: the three variants share bank ids and account numbers.
- `first_seen_date` and `last_seen_date` start as the day of the account file; the transaction job (not written yet) moves them.
- Silver holds no label: `is_sar` of the AMLGentex accounts and the planted-name columns of the two seed tables are left in bronze. Where a planted
  name exists for an IBM entity, it replaces the name of the file in `account_ext.entity_name`; the type of the entity is read from the file's name.
- Labels (`aml_labels`) and `transaction` are not written yet.
