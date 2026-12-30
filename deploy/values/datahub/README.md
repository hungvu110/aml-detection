# DataHub

The catalogue of the platform: which tables exist, who owns them, how sensitive they are, where they come from and how their checks went
(doc 08 s8). It shows metadata only, never a row, and no job of the pipeline depends on it.

| What | Where |
|---|---|
| DataHub 1.10.0 (GMS, the metadata server, and the web frontend) | `deploy/helm/datahub`, a wrapper around the official chart 1.1.16 kept in Git (`charts/`, the unchanged file of helm.datahubproject.io); values in this folder; Application `datahub`, wave 6 |
| Its stores: PostgreSQL 17.5 with `pg_partman`, OpenSearch 2.19.3 | `deploy/helm/datahub-store`, Application `datahub-store`, wave 5 |
| Its Secrets | `deploy/helm/platform-secrets`: `datahub-db`, `datahub-auth-secrets`, `datahub-encryption-secrets`, `datahub-oidc` |
| Its Keycloak client | `deploy/values/keycloak/values.yaml`, `provisionClients` |

## Open the UI

**https://datahub.aml.localhost**, sign in through Keycloak (realm `aml`). The groups `grp_admin`, `grp_analyst`, `grp_mlro` and `grp_auditor` get in;
investigators and validators are refused (doc 06 s6.3, test G14). The other ways in are off: the built-in user `datahub`, and accounts
made in DataHub itself.

- **`grp_admin` administers DataHub** (the role Admin, given to the group by `metadata_sync`); the other groups view.
- **The groups are checked at the sign-in only.** Someone taken out of a group keeps their session (24 h at most) and the personal access
  tokens they made: revoke those tokens too.

## What fills it: the DAG `metadata_sync`

Every day, as `svc-metadata` (`dags/metadata_sync.py`, the work is in `dags/aml_common/metadata_sync.py`). It writes through DataHub's OpenAPI v3,
at once and not through the queue, so what DataHub refuses fails the task. Running it again changes nothing.

| In DataHub | From |
|---|---|
| Catalogs, schemas, tables, columns and types | Unity Catalog, for the tables of the contracts |
| Descriptions, owner (business) and producer (technical), class C0 to C6 as a tag, contract and version | `contracts/` |
| Lineage from table to table | `governance/lineage.yaml`; `processing/tests/test_lineage.py` compares it with the code of the jobs |
| Lineage from column to column, and how a column is made | `governance/column_lineage.json`, made from the code of the jobs in CI (`processing/tools/column_lineage.py`) |
| Glossary | `governance/glossary.yaml` |
| The state of every quality rule: red while the newest result of one load (a day, a variant) is a failure; how many rows passed | `aml_analysis.dq.dq_result`: numbers of rows only, never a value a check has seen (test G13), and only the percentage for a table whose rows are answers |
| What a rule means: its sentence, logic as SQL, reason, consequence | `contracts/` and `governance/rule_notes.yaml`, in words by `dags/aml_common/rule_text.py` |
| The data contract of a table (page Quality, Data Contract): its columns compared with Unity Catalog, and every rule, also those that never ran | `contracts/`, by the same code as the quality gate |

- **Git is the source.** Owners, tags, descriptions and lineage of a table are written again each day: a change made in the UI is lost the next
  day, make it in the contract. What the UI adds beside them stays (documentation of its own, links, terms on a column).
- A table that Unity Catalog no longer has, or a rule its contract dropped, is hidden, not erased. More than 5 tables gone at once fails the task and
  hides nothing: look at Unity Catalog first. A term taken out of the glossary stays in DataHub; delete it there.
- The gate has never checked two tables (30 Dec 2026), and DataHub says that their contract is not validated yet: `bronze.trans` of IBM, whose days
  were loaded on 15 and 16 December, before the gate existed (the silver tables built from it were checked), and `dq_result`, which the gate writes.
- It signs in to DataHub with the system key (`datahub-auth-secrets`), which can do everything **in DataHub**, and nothing on the data.
  The admission policy `datahub-key` refuses any other pod that names this Secret, or the password of the database (`deploy/k8s/admission-policies`).
- DataHub's own ingestion is not used: its Unity Catalog source is built on the library of Databricks, its ODCS source is alpha and shows a
  contract as an object of its own, and its Delta source reads the files of every table, which `svc-metadata` may not.

## Choices

| Setting | Why |
|---|---|
| `DATAHUB_MESSAGING_TRANSPORT=pgqueue`, no Kafka | The queue is in PostgreSQL. The chart has no value for it, so it is set by environment variables on GMS, the frontend and the set-up jobs. The chart still writes `KAFKA_BOOTSTRAP_SERVER`; nothing reads it |
| Search V3 (`entityIndex.mode: v3`) | The default of DataHub 1.10 for a new installation; the chart would start on V2, which then needs a migration |
| No actions, no AI service, no ingestion from the UI | Metadata comes from `metadata_sync`; each of them is one more pod |
| `SECRET_SERVICE_ENCRYPTION_KEY` set by hand | The chart leaves it out when the ingestion from the UI is off, and DataHub then uses a key written in its public source |
| `provisionSecrets.enabled: false` | The chart makes random secrets while it renders, and Argo CD renders all the time |
| Discovery of Keycloak at its address inside the cluster | A pod does not trust the local CA; the issuer and the page for the browser stay public |
| Heaps set by hand (`JAVA_OPTS` for GMS, `JAVA_MEMORY_OPTS` for the frontend) | Measured on 30 Dec 2026: GMS 0.9 GiB, OpenSearch 0.9, frontend 0.4, PostgreSQL 0.05 |

## If something is wrong

- The jobs `datahub-system-update` (before the pods) and `datahub-system-update-nonblk` (after them) set up the tables, the queue and the
  indices: read their log first. The first one fails while PostgreSQL or OpenSearch are not ready; Argo CD tries again.
- No room in memory (a long IBM backfill): switch DataHub off with one pull request (`replicaCount: 0` under `datahub.datahub-gms` and
  `datahub.datahub-frontend`; the alert `DataHubDown` stays quiet) and give the Spark jobs 2 executors (`EXECUTORS`, doc 08 s10). That
  frees about 1.3 GiB: the stores keep running (OpenSearch uses 0.9).
- Search shows less than it should: the indices can be built again from PostgreSQL (job `datahubUpgrade.restoreIndices` of the chart).
