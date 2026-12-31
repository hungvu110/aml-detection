# SQL engine for people

SQL on the lakehouse from DBeaver, Python or any other JDBC client of Hive. Kyuubi takes the connection, one Spark engine runs the queries of
everybody. Why this engine, and what it may do: document 15.

| Pod | Lives | Memory |
|---|---|---|
| `sql-engine-...` (the server) | Always | 512 MiB reserved, limit 1.25 GiB |
| `kyuubi-aml-sql-engine-...-driver` | From the first connection until 15 minutes without one (`engine.idle`) | 1.5 GiB |
| `...-exec-1` | The same | 1.6 GiB |

The server makes the last two; they are not in the chart, and Argo CD does not show them. A change of the image or of a setting reaches the engine when the next
one starts.

- Chart: `deploy/helm/sql-engine` (ours). Application: `deploy/argocd/apps/sql-engine.yaml` (wave 5). Image: `deploy/images/sql-engine`, built and checked by CI.
- Needs: the MinIO user `svc-sql` (`../minio`), the Keycloak client `kyuubi` (`../keycloak`), their keys in `minio-users` and `sql-engine-oidc`
  (`deploy/helm/platform-secrets`, which also makes `sql-engine-internal`, the keys between the server and the engine), and the ServiceAccount `svc-sql` (`deploy/helm/job-identities`).

## Who reads what

Each person signs in with the user name and the password of Keycloak. Every table is then asked of Unity Catalog in the name of that person, and Unity Catalog asks
OPA: the rights are those of the AML Access Console, and there is nothing to set here. Nobody can write. The tables with customer names, bronze and the labels are
also closed to the MinIO key of the engine.

## Connect

| Setting | Value |
|---|---|
| JDBC driver | Kyuubi Hive JDBC (`org.apache.kyuubi.jdbc.KyuubiHiveDriver`), or Apache Hive 4 |
| Host, port | `sql.aml.localhost`, 443 |
| JDBC options | `transportMode=http;httpPath=cliservice;ssl=true`, and `sslTrustStore` with a store that holds the AML CA (`../minio/README.md`, section HTTPS) |
| User, password | Those of Keycloak, for example `analyst1` |

A connection starts in the catalog `aml_amlgentex`. `USE aml_ibm` changes it; the full name always works: `SELECT * FROM aml_ibm.silver.bank LIMIT 10`.

- The first query after a pause waits about a minute while the engine starts.
- A query that takes too much memory ends the engine, and the queries of the others with it. Connect again: a new engine starts.
- A result has at most 100,000 rows, and a query ends after 10 minutes. Ask for a range of `business_date` on the IBM tables.
- An older version of a table (`VERSION AS OF`) cannot be read: the Unity Catalog connector has no support for it.
- After 24 hours the token of Unity Catalog ends; connect again.

## Switch it off

Set `replicaCount: 0` in `values.yaml` and merge, for example before a large load. Nothing else depends on it.
