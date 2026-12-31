# SQL engine for people: Spark behind Kyuubi

Status: **approved by the owner on 31 Dec 2026** (second version, decisions D1 to D4 as recommended). In the cluster since 31 Dec 2026; section 5 describes it as it is built. How to connect: `deploy/values/sql-engine/README.md`. The first version recommended Trino; section 3.3 says what was wrong in it.

## 1. Recommendation

The owner asks for an engine that works **directly with Unity Catalog (UC) and with our Delta tables**. That is **Spark**, served over JDBC by **Kyuubi**.

- Spark reads Delta through UC with the connector our jobs already use. No second list of tables, no copy, no conversion.
- Each connection carries the UC token of the person, so UC asks OPA for that person. The rights of the Access Console apply as they are.
- Kyuubi speaks the same protocol as the Spark Thrift Server (JDBC `hive2`), and stops the engine when nobody uses it.

This was read in the source code and not run yet. Step 0 tries it before anything is built.

## 2. What the engine must do

| # | Need |
|---|---|
| N1 | Find the tables in Unity Catalog and read them as Delta, with nothing in between |
| N2 | Know who asks, and apply the rights of the Access Console |
| N3 | Run on this laptop, if possible next to a Spark job (about 3.7 GiB can still be reserved then) |
| N4 | Work from DBeaver and Python |
| N5 | Go through Helm, CI and Argo CD |

## 3. Comparison

### 3.1 Can Trino do it?

Trino reads **Delta tables** well, and it works with **Iceberg REST catalogs**, the one of UC included. What it cannot do is both at once: read a *Delta* table *through UC*.

| Way | Result |
|---|---|
| Trino's Delta connector with UC | Not possible. The connector has three kinds of metastore: Thrift (Hive), Glue and files [1]. The link to the Unity Catalog of Databricks was removed in March 2025 [2] |
| Trino's Iceberg connector with the Iceberg REST address of UC | Works for Iceberg tables and for Delta tables with **UniForm** (Delta that also writes Iceberg metadata) [3]. Ours have no UniForm |
| Turn UniForm on for our tables | With our Delta 3.2 it needs a Hive metastore as the catalog and column mapping, which cannot be turned off again [4]. All tables and jobs would change |
| Trino's Delta connector with its own list of tables | Works without UC. This was the first version of this plan, and it does not meet N1 |

If our tables were Iceberg, Trino would be the natural choice.

### 3.2 Engines that read Delta through UC

| | Spark + Kyuubi | Spark Thrift Server | ClickHouse | DuckDB | Trino |
|---|---|---|---|---|---|
| Delta through UC (N1) | **Yes**, in use here every day | **Yes**, the same | Yes [5] | Yes [6] | No |
| Works with our UC as it is set | **Yes** | **Yes** | No: it needs storage keys from UC [5], and ours gives none on purpose | Not checked; its guide also relies on keys from UC | – |
| Rights of each person (N2) | A token for each connection | A token for each connection, but the user must put it in the address | One token for the whole database | Each person runs their own copy | – |
| Tables visible in the tree of DBeaver | Yes, for catalogs in use | No, only the built-in catalog of Spark | Yes | Yes | – |
| Memory when nobody asks | The server only; the engine stops | Always the whole engine | Always on | None, it runs at the person's side | – |
| SQL | The same as in our jobs | The same as in our jobs | Its own dialect | Its own dialect | – |

StarRocks is not in the table: its open-source documentation has Hive, Glue and file metastores for Delta, not UC.

**Why Kyuubi and not the plain Spark Thrift Server.** Both would meet N1. Kyuubi has a place to plug in the sign-in and the token of each person [7], shows the catalogs to DBeaver, and frees the memory of the engine. Documents 06 and 08 had already chosen it for this place.

### 3.3 Two mistakes of the first version

- "The Spark Thrift Server reads everything as one account." True for the storage, not for UC: every connection has its own Spark session, and our connector reads its token from the settings of the session [8].
- "Kyuubi needs one Spark engine for each user." That is only its default. With the share level `SERVER` one engine serves everyone, and each connection keeps its own session [7].

So the extension of document 06, section 6.6, is **not** needed for rights on tables. It is needed for masks and row filters, which nobody needs now: the tables with customer names are closed to people.

## 4. What is known and what is not

| Fact | How |
|---|---|
| UC refuses a table to a Spark job without the right | In use: `svc-detect` is refused on bronze (document 08, section 3.5) |
| Each session has its own token | Read in the source of Spark 3.5.2 and of the connector 0.2.0. **Not run** |
| Kyuubi 1.13 works with Spark 3.5 | It has a build profile for Spark 3.5. **Not run with our image** |
| Memory of the laptop | **Tight**: during the load of 31 Dec about 4 GiB were available |

**The weak point.** The engine holds one MinIO key. UC guards the tables by name, but Spark can also read a file by its path and so go around UC. Two locks close this:

1. The key of the engine cannot read bronze, `account_ext` (customer names) or the labels. MinIO refuses, whatever the SQL says.
2. A small Spark extension accepts only reads of UC tables. It refuses paths, writes, `ADD JAR` and the functions that call Java.

Without the second lock the MLRO could read silver by its path.

## 5. Design

```
DBeaver / Python
     |  user and password of Keycloak
     v
Kyuubi server (one pod, always there)  -- checks the person at Keycloak, gets their UC token
     |  starts the engine if there is none, opens a session with that token, sealed
     v
Spark engine (a driver pod and an executor pod, gone after 15 minutes without a connection)
     |-- "table gold.alert_raw?" --> Unity Catalog --> OPA (rules in Git + rights of the console)
     +-- reads the Delta files ----> MinIO, read-only user svc-sql
```

- **Image:** our Spark image (Spark 3.5.2, Delta 3.2.1, the patched connector) plus Kyuubi 1.13.0 and three small classes: sign-in, token of the session, and the lock on reads.
- **Pods:** three, in the namespace `aml`. The server comes from a small chart of our own: 512 MiB reserved, limit 1.25 GiB. The server asks Kubernetes for the two pods of the engine: the driver takes 1.5 GiB and the executor 1.6 GiB, with 2 cores. This is Spark on Kubernetes in cluster mode, and all three use one image.
- **Why the engine is not in the pod of the server** (the owner's choice, 31 Dec 2026; the first version had one pod): a query that takes too much memory ends the engine, not the server, and the next person gets a new engine. The memory of the engine is only reserved while somebody is connected.
- **Between the pods:** the server and the engine know each other by a key from a Secret, and Spark encrypts what its pods send each other. The token of a person is sealed with a key that only the server and the driver have. The server keeps the address of the engine in a small ZooKeeper of its own; others can read it and cannot write in it.
- **Limits:** 2 queries at a time, 10 minutes each, and a result of at most 100,000 rows.
- **Catalogs:** `aml_amlgentex`, `aml_ibm`, `aml_shared`, `aml_analysis`, the same names as in UC. A new table is visible as soon as `schema_apply` has made it.
- **Audit:** the questions of UC already reach the Decision audit page of the console, with the name of the person.

## 6. Steps

| Step | What | Done when |
|---|---|---|
| 0 | **Trial** in throwaway containers, nothing changes in the cluster: Kyuubi with our Spark image, a UC server with OPA, a MinIO, two users with different rights | The five questions below have an answer |
| 1 | PR 1, the three classes and the image, with tests in CI | CI is green |
| 2 | PR 2, identities: MinIO user `svc-sql`, Keycloak client `kyuubi` | Nothing uses them yet |
| 3 | PR 3, the chart and the Argo CD application | Tests T1 to T9 pass |
| 4 | PR 4, documents: how to connect with DBeaver and Python; 06 and 08 follow | The documents agree with the cluster |

**Questions of step 0**

1. Do two people connected at the same time get different answers from UC? **This one decides the plan.**
2. Does the lock on reads stop every way around UC that we can think of?
3. How long does a UC token live, and what does the person see when it ends?
4. How long does the first query wait for the engine to start?
5. How much memory do the server and the engine take, at rest and with one day of IBM transactions?

**Acceptance tests**

| Test | Expected |
|---|---|
| T1 `analyst1` reads `gold.alert_raw` and `silver.transaction` | Rows |
| T2 `mlro1` reads gold, then silver, connected at the same time as `analyst1` | Rows, then refused |
| T3 `investigator1` | Reads nothing |
| T4 Anyone reads bronze or `account_ext`, by name or by path | Refused |
| T5 `mlro1` reads a silver table by its path | Refused |
| T6 Any statement that writes, creates or removes something | Refused |
| T7 A right is taken away in the console | The next query is refused within 15 seconds |
| T8 The row count of every table, against a Spark job | Equal |
| T9 One month of IBM transactions while a Spark job runs | The job finishes, the pod does not restart, the laptop keeps 1.5 GiB available |

**Going back:** remove the Argo CD application. No data and no other application depends on it.

## 7. Risks

| Risk | What we do |
|---|---|
| The token of a session does not separate people | Stop after step 0. Then one engine for each group of people, or Trino with its own list of tables |
| A way around the lock on reads | The MinIO key still cannot read names, bronze or labels. What is left is silver and features for people who should only see gold |
| Not enough memory | The engine stops when idle. If T9 fails, the engine is off while a large load runs |
| The first query after a pause is slow | Accepted; the pause can be made longer |
| Our own classes must follow the versions of Spark and Kyuubi | They are small, and CI tests them with each image |

## 8. When

After #139, #142 and #143 are merged and have run: until then gold holds nothing to query. PR 1 builds an image of its own, so Airflow and the jobs do not restart.

## 9. Decisions of the owner

| # | Question | Decided on 31 Dec 2026 |
|---|---|---|
| D1 | Which engine | **Spark with Kyuubi** |
| D2 | When to start | **Step 0 right after the three pull requests have run**, before UC6 |
| D3 | The labels (`aml_labels`) | **Not in the first version**; add them with UC6 if they are needed |
| D4 | How people sign in | **User and password of Keycloak in DBeaver.** Simple, but Kyuubi sees the password. The other way is a token that the person fetches and pastes each time |

## 10. Sources

Read on 31 Dec 2026.

1. Trino, [Delta Lake connector](https://trino.io/docs/current/connector/delta-lake.html) and the [source of its metastores](https://github.com/trinodb/trino/tree/master/plugin/trino-delta-lake/src/main/java/io/trino/plugin/deltalake/metastore)
2. Trino, [Remove Databricks unity catalog integration](https://github.com/trinodb/trino/pull/25250)
3. Unity Catalog 0.8, [Iceberg REST API](https://github.com/unitycatalog/unitycatalog/blob/v0.8.0/docs/usage/api/iceberg.md): "native Iceberg tables and UniForm tables"
4. Delta Lake 3.2.1, [UniForm, requirements](https://github.com/delta-io/delta/blob/v3.2.1/docs/source/delta-uniform.md)
5. ClickHouse, [Unity Catalog](https://clickhouse.com/docs/use-cases/data-lake/unity-catalog): "ClickHouse relies on credential vending"
6. DuckDB, [extension unity_catalog](https://github.com/duckdb/unity_catalog)
7. Kyuubi 1.13, [settings](https://github.com/apache/kyuubi/blob/v1.13.0/docs/configuration/settings.md) (`kyuubi.engine.share.level`, `kyuubi.session.conf.advisor`, `kyuubi.authentication.custom.class`) and [share levels](https://github.com/apache/kyuubi/blob/v1.13.0/docs/deployment/engine_share_level.md)
8. Unity Catalog, [Spark connector 0.2.0](https://github.com/unitycatalog/unitycatalog/blob/v0.2.0/connectors/spark/src/main/scala/io/unitycatalog/spark/UCSingleCatalog.scala), and Spark 3.5.2, [CatalogManager](https://github.com/apache/spark/blob/v3.5.2/sql/catalyst/src/main/scala/org/apache/spark/sql/connector/catalog/CatalogManager.scala)
