# SQL engine: Trino or Spark Thrift Server

Status: **proposal** (31 Dec 2026). Nothing is deployed. Section 1 is the recommendation, 2 to 4 the reasons, 5 to 8 the plan, 9 the decisions of the owner.

## 1. Recommendation

**Trino**, one pod, read-only, for people who query the lakehouse with SQL. Spark stays the only engine that writes.

- Each person signs in with Keycloak and gets exactly the rights of the Access Console. The Spark Thrift Server reads everything as one account.
- It should fit in the memory that is left next to a Spark job (section 4).
- The price: Trino cannot use Unity Catalog for our Delta tables, so it needs its own list of tables. That list is filled from the data contracts (section 5.2). This is the main risk, and step 0 tests it before anything is built.

If step 0 fails, section 7 says what we do instead.

## 2. What the engine must do

| # | Need | Why |
|---|---|---|
| N1 | Read the Delta tables on MinIO: silver, features, gold | Analysts look at alerts, hits and transactions |
| N2 | Know who asks, and apply the rights of the Access Console | Document 06: the MLRO reads gold and not silver, nobody reads customer names, investigators stay out |
| N3 | Run next to a Spark job on this laptop | About 3.7 GiB can still be reserved while a job runs |
| N4 | Answer in seconds, from DBeaver, Python and later a dashboard | Interactive use |
| N5 | Go through Helm, CI and Argo CD | Rule of the project |

## 3. Comparison

Kyuubi is in the table because documents 06 and 08 chose it for this place in the design. It was never built.

| | Spark Thrift Server | Kyuubi | Trino 484 |
|---|---|---|---|
| Who reads the data | **One account for everyone**: the server is a single Spark application [1] | Each user, when each has an engine of their own [2] | Each user |
| Sign-in with Keycloak | Not built in: LDAP, PAM or own code [3] | Not built in: Kerberos, LDAP, JDBC or own code [4] | Built in (OAuth 2.0) [5] |
| Rights from OPA | To be written: the Spark extension of document 06, section 6.6 | To be written: the same extension | Official plugin, also for row filters and column masks [6] |
| Unity Catalog with Delta | Yes, the connector we already use | Should work, the same connector (not tried) | **No.** Its Delta connector takes a Hive metastore or Glue [7]; the guide of Unity Catalog covers only Iceberg [8] |
| Memory | 7.0 GiB with one driver and one executor, sized like our jobs; 3 to 4 GiB as one small pod (estimate) | The same for **each** connected user, plus the server | One pod of 3 GiB for everyone (to be measured) |
| SQL | The same as in our jobs | The same as in our jobs | ANSI SQL; some functions have other names |
| Work to reach N2 | Large: sign-in, one identity per user, extension | Large: sign-in, extension | Small: one Rego file |

**Why not the Spark Thrift Server.** It is the quickest to start, because the image and the catalog connector exist. But everyone reads as the same account: either the MLRO sees silver, or the analyst does not. It is the right choice for a single user who wants the SQL of the jobs.

**Why not Kyuubi.** It separates the users by giving each a Spark engine, which this laptop cannot hold, and the rights still need the extension that is not written.

**What changed since document 06 rejected Trino.** One of its reasons was "reading Delta through UC OSS not verified". The documentation and the source of Trino now answer that: it is not supported. But it is not needed either. Trino reads the Delta log on MinIO itself, and it can ask OPA the same question that Unity Catalog asks.

## 4. What was checked

| Fact | How |
|---|---|
| The rights of the console can be reused without entering them twice | Tried on 31 Dec 2026: a Rego file of about 20 lines turns a question of Trino into the question of Unity Catalog and asks the rules we have. 9 of 9 cases are right on the seed `data.json`: the analyst reads gold and silver, the MLRO only gold, nobody bronze or the names, the investigator nothing, no write |
| Room on the node | 21.4 GiB in all. Reserved: 10.4 GiB without jobs, 7.0 GiB for a Spark job and 0.25 for its Airflow worker. Left: about 3.7 GiB |
| Room on the laptop | **Tight.** During the load of 31 Dec: 4.3 GiB available, and the VM at 19 of its 22 GiB |
| Our tables use plain Delta features | The contracts ask for no column mapping, deletion vectors or UniForm |
| Trino has a metastore made of files | In its source, and its own Delta tests use it. **Its documentation does not mention it**: it names only Thrift and Glue |

**Not checked:** Trino against our MinIO and our tables, its real memory, and its speed on the IBM tables. That is step 0.

## 5. Design

```
DBeaver / Python / trino CLI
        |  https://trino.aml.localhost  (Traefik; sign-in at Keycloak)
        v
   Trino, 1 pod, namespace aml  ---- "may analyst1 read gold.alert_raw?" ---->  OPA
        |                                                    (rules in Git + rights of the console)
        +-- table list:  s3://aml-config/trino-metastore/   written only through the DAG schema_apply
        +-- data:        s3://aml-lake/ ...                 read only, MinIO user svc-trino
```

### 5.1 The pod

- Official chart `trino/trino` 1.45.0 (Trino 484), versions pinned. No workers: the coordinator also runs the queries.
- Memory: 2.5 GiB reserved, limit 3 GiB, heap 70% of the limit. CPU: limit 4.
- At most 2 queries at a time, 10 minutes each. A query over its memory limit is stopped, so that it does not take the pod down.

### 5.2 Catalogs and tables

- The same names as in Unity Catalog: `aml_amlgentex`, `aml_ibm`, `aml_shared`, `aml_analysis`. A query reads `SELECT ... FROM aml_amlgentex.gold.alert_raw`.
- Trino keeps only the name and the location of a table. Columns and data come from the Delta log each time, so a new day is visible without doing anything.
- The DAG `schema_apply` already creates the tables of the contracts in Unity Catalog. It gets one more task, which registers in Trino the tables that are missing there. No table is registered by hand.
- Not registered: bronze and `account_ext` (customer names). No person may read them, so Trino does not know them.
- `aml_labels`: see decision D3.

### 5.3 Rights

- A new file `trino.rego` next to `uc.rego`. For a read it asks the rules of `aml.uc`, so a change in the Access Console holds for Trino a few seconds later.
- Everything else is refused, except listing what one may read, and seeing or stopping one's own queries. Only `svc-schema` may register a table.
- The MinIO user `svc-trino` reads silver (without `account_ext`), features, gold, `dq` and the shared reference tables. It writes only in `aml-config/trino-metastore/`, so Trino cannot damage a data table.
- The Decision audit page of the console keeps only the questions of Unity Catalog. The decisions for Trino stay in the log of OPA; showing them on the page is a small change that can wait.

## 6. Steps

| Step | What | Done when |
|---|---|---|
| 0 | **Trial** in throwaway containers on the laptop, nothing changes in the cluster: Trino 484, a MinIO, and small Delta tables written by our Spark image | The six questions below have an answer |
| 1 | PR 1, rights: `trino.rego` with its tests, MinIO user `svc-trino`, Keycloak client `trino` | CI is green; nothing uses it yet |
| 2 | PR 2, the engine: chart values, Argo CD application, address `trino.aml.localhost` | Sign-in works; there are no tables yet |
| 3 | PR 3, the tables: the new task of `schema_apply` | Tests T1 to T9 pass |
| 4 | PR 4, documents: how to connect with DBeaver and Python; 06 and 08 name Trino instead of Kyuubi for people | The documents agree with the cluster |

**Questions of step 0**

1. Does the file metastore work with its folder on MinIO, and are the tables still there after a restart?
2. Does `register_table` accept our tables, with the arrays and maps of `alert_raw`?
3. Does the sign-in work when the pod cannot reach the public address of Keycloak? The Spark History Server had the same problem.
4. How does `schema_apply` sign in to Trino inside the cluster, where there is no HTTPS?
5. How much memory does it use at rest, and with a query on one day of IBM transactions?
6. Does DBeaver accept the certificate of the laptop?

**Acceptance tests**

| Test | Expected |
|---|---|
| T1 `analyst1` reads `gold.alert_raw` and `silver.transaction` | Rows |
| T2 `mlro1` reads gold, then silver | Rows, then refused |
| T3 `investigator1` | Sees no table |
| T4 Anyone asks for bronze or `account_ext` | Refused or not found |
| T5 Any statement that writes, creates or removes a table | Refused by OPA; MinIO refuses the key of `svc-trino` too |
| T6 A right is taken away in the console | Refused within 15 seconds |
| T7 OPA is stopped | Every query is refused |
| T8 The row count of every table, against Spark | Equal |
| T9 A query on one month of IBM transactions while a Spark job runs | The job finishes, the pod does not restart, the laptop keeps 1.5 GiB available |

**Going back:** remove the Argo CD application. No data and no other application depends on it.

## 7. Risks

| Risk | What we do |
|---|---|
| The file metastore is not documented and may change | The version is pinned, and step 0 is run again before each upgrade. If it does not work: a Hive metastore with a database in our Postgres, about 1 GB more (estimate) |
| Not enough memory on the laptop | Step 0 and T9 measure it. If T9 fails, Trino runs only when no large load does: 0 or 1 replica, by pull request |
| A table is in Unity Catalog and not in Trino | `schema_apply` compares the two lists and fails when they differ |
| A large IBM query runs out of memory | Accepted: ask for fewer days, or write a Spark job |
| Trino does not work for us at all | The Spark Thrift Server as one small pod that reads only gold. Everyone then has the same right, so nothing below gold is served |

## 8. When

After #139, #142 and #143 are merged and have run: until then gold holds nothing to query. Steps 0 to 2 change neither the Spark image nor the data. Step 3 changes one DAG.

## 9. Decisions of the owner

| # | Question | Recommendation |
|---|---|---|
| D1 | Which engine | **Trino** |
| D2 | When to start | **Step 0 right after the three pull requests have run**, before UC6, so that the results of UC2 to UC4 can be read with SQL |
| D3 | The labels (`aml_labels`) in Trino | **Not in the first version.** The analyst and the validator may read them, but in Trino only OPA would guard them. Add them with UC6 if they are needed |
| D4 | Always on | **Yes**, and off during the rest of the IBM load |

## 10. Sources

Read on 31 Dec 2026.

1. [Kyuubi versus Spark Thrift Server](https://github.com/apache/kyuubi/blob/master/docs/overview/kyuubi_vs_thriftserver.md), "Multi-tenancy limitations": one global user name, all data read as a single tenant
2. [Kyuubi, engine share level](https://github.com/apache/kyuubi/blob/master/docs/deployment/engine_share_level.md)
3. [Spark 3.5.2, authentication methods of the Thrift server](https://github.com/apache/spark/blob/v3.5.2/sql/hive-thriftserver/src/main/java/org/apache/hive/service/auth/AuthenticationProviderFactory.java)
4. [Kyuubi, authentication](https://github.com/apache/kyuubi/blob/master/docs/security/authentication.md)
5. [Trino, OAuth 2.0](https://trino.io/docs/current/security/oauth2.html)
6. [Trino, OPA access control](https://trino.io/docs/current/security/opa-access-control.html)
7. [Trino, Delta Lake connector](https://trino.io/docs/current/connector/delta-lake.html) and [metastores](https://trino.io/docs/current/object-storage/metastores.html)
8. [Unity Catalog, Trino integration](https://github.com/unitycatalog/unitycatalog/blob/main/docs/integrations/unity-catalog-trino.md)
