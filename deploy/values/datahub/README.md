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

- **Nobody administers DataHub yet.** Every user can view; doc 06 gives `grp_admin` the right to edit owners, tags and glossary, which comes
  with the DAG `metadata_sync`.
- **The groups are checked at the sign-in only.** Someone taken out of a group keeps their session (24 h at most) and the personal access
  tokens they made: revoke those tokens too.

## Choices

| Setting | Why |
|---|---|
| `DATAHUB_MESSAGING_TRANSPORT=pgqueue`, no Kafka | The queue is in PostgreSQL. The chart has no value for it, so it is set by environment variables on GMS, the frontend and the set-up jobs. The chart still writes `KAFKA_BOOTSTRAP_SERVER`; nothing reads it |
| Search V3 (`entityIndex.mode: v3`) | The default of DataHub 1.10 for a new installation; the chart would start on V2, which then needs a migration |
| No actions, no AI service, no ingestion from the UI | Metadata comes from the DAG `metadata_sync` only; each of them is one more pod |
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
