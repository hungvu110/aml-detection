# AML Platform — Actors and Access-Control Design

This document answers three questions: which actors exist in the system, what each actor may do on which data, and where that allow/deny decision is enforced. It follows the existing data model closely (5 catalogs, 52 table definitions, Postgres as the case store) and the local stack (Spark, Delta, Unity Catalog OSS, Airflow, MinIO, Postgres, MLflow), plus Keycloak for identity and Open Policy Agent (OPA) for authorization decisions: the Unity Catalog server asks OPA, and a Spark extension asks OPA to mask columns and filter rows. It also shows how the design carries over to Databricks.

Quick guide: section 1 gives the principles, sections 2–3 the actors and the data, sections 4–5 the permission matrices, section 6 the enforcement architecture (6.6 is the Spark extension design), section 7 sample configuration, section 8 testing, and section 9 the decisions taken, the options considered and the items still to verify.

## 1. Problem and principles

An AML system has three risks that an ordinary lakehouse does not.

1. **Label leakage.** `aml_labels` is the answer key. If a detection job can read it, every UC6 measurement is meaningless. This is the most important technical boundary in the project.
2. **Tipping-off.** The 2022 Anti-Money Laundering Law forbids reporting entities, their managers and staff from disclosing that a suspicious-transaction report has been filed or related information (Article 40, clause 2; see the note on sources at the end). So the `STR_FILED` status and the case file content may be seen only on a need-to-know basis.
3. **Approving one's own work.** The person who writes a rule, the person who changes a threshold, the person who closes a case and the person who approves an STR must be different people, or internal control exists only on paper.

Ten principles follow from this:

| # | Principle | Design consequence |
|---|---|---|
| P1 | Default deny | No permission exists beyond what the matrix states explicitly |
| P2 | Least privilege | One identity per job, limited to exactly the tables it needs |
| P3 | Separation of duties (SoD) | Writing a rule ≠ approving it; handling a case ≠ approving it; administering infrastructure ≠ reading data |
| P4 | Sealed labels | Only `svc-eval`, `svc-mlops`, the `analyst` role and the `validator` role read `aml_labels`; the 8-week holdout is read only by `validator` (and by `svc-eval` for UC6 measurements); only `svc-pipeline` writes it (section 4) |
| P5 | Need-to-know for STR | Only a few roles see a case that has had an STR filed |
| P6 | Four eyes | Changing a rule threshold and approving an STR need a second person |
| P7 | Investigators stay out of the lakehouse | They work only through the Case API and Postgres, which has row-level security |
| P8 | People and machines use separate identities | Nobody signs in with a job's account, and vice versa |
| P9 | Policy is code | The Rego, the break-glass admin and the hard barriers (MinIO) are code in Git; OPA's grant data is managed live in the AML Access Console (document 14), with versions and audit; the rest is generated from one YAML file in Git, with drift checking |
| P10 | The same logical model locally and on Databricks | Change the enforcement tools, not the roles and matrix |

## 2. Actors

### 2.1 People

Six roles are the minimum that keeps the three hard constraints of the system: sealed labels, four eyes, and independent model validation (the `validator` role was added on 10 Dec 2026 following document 07). Each role groups duties of the same nature. Separating "proposer" from "approver" is enforced by an identity rule (two different users), not by the number of roles.

| Role | Merged from (earlier version) | Main work | Must not |
|---|---|---|---|
| `investigator` | level-1 and level-2 investigators | Handle assigned cases through Postgres; review other people's cases | Review a case they handled themselves; read the lakehouse; see labels |
| `mlro` | unchanged | Approve STR filing; approve rules to ACTIVE | Approve what they proposed, handled or reviewed |
| `analyst` | rule engineer, effectiveness analyst, model engineer | Write and test rules on dev; read labels to measure; train and submit models (the developer in document 07); propose thresholds in PROPOSED/SHADOW state | Move a rule to ACTIVE; read customer names; read labels inside the 8-week holdout; validate or activate a model |
| `validator` | new (document 07) | Independent model validation: reproduce results, score on the 8-week holdout, conclude `VALIDATED` or `REJECTED` with a report | Validate a model they built; change model code; activate a model themselves |
| `admin` | pipeline engineer, infrastructure admin, IAM admin, data owner | Operate services, edit DAGs, approve policy pull requests, classify data | Read prod data; approve rights for themselves |
| `auditor` | internal audit, dashboard viewer | Read only logs, configuration history, case decisions, aggregates | Change anything |

Two groups are not users of the system but shape the design:

- **The customer** is the data subject and never has an account. The design ensures that no channel (notification, dashboard, email) carries STR information to the customer or to a teller.
- **Front-line staff and relationship managers (frontline/RM)** deliberately have **no role** in the system. This is an active decision to prevent tipping-off: the people who face the customer must have no path to see a case.

Outside the system there are two data partners: the **Anti-Money Laundering Department / State Bank of Vietnam** (receives STRs; it is only an export interface and never signs in) and **OpenSanctions** (list source, download only).

### 2.2 Machines (service principals)

Eight identities, each matching a different data boundary. `svc-mlops` and `svc-metadata` were added on 10 Dec 2026, following documents 07 and 08; `svc-history` was added on 12 Dec 2026, following document 08 (section 3.6). The names used here are the user names in MinIO, Postgres, UC and the IdP.

| Identity | Work it runs | Reads | Writes |
|---|---|---|---|
| `svc-pipeline` | Source ingestion, label separation, bronze → silver → features | landing, `bronze`, `reference`, `config` | `bronze`, `silver` (including PII columns), `features`, `aml_labels` |
| `svc-detect` | UC1, UC3, UC4, and the transfer model on trial | `silver` (not `account_ext`, the table with the names), `features`, `config`, `reference`, MLflow (read the `champion`; since 2 January 2027) | `gold.alert_raw`, `graph_pattern_hit`, `customer_risk_daily` |
| `svc-screen` | UC2 screening | `silver` (PII columns unmasked), `reference`, `config` | `gold.screening_hit` |
| `svc-case` | UC5 case grouping and ranking; the only identity that connects to Postgres for the Case API | `gold` (detection block), `silver.transaction`, `champion` model | `gold.aml_case`, `case_alert`, Postgres |
| `svc-eval` | UC6 effectiveness measurement; cross-domain evaluation of M1–M4; investigator simulation (lab only) | `gold`, `features`, `aml_labels`, `config`, the transactions of `silver` (threshold test), MLflow (read models) | `gold` (measurement block), `aml_analysis`; decisions with `decision_source = 'SIMULATOR'` through the Case API |
| `svc-mlops` | Builds training sets, trains M1–M4 on a schedule, runs the automatic gate, activates validated versions (`champion` alias), monitors models (document 07) | `features`, `ml`, `aml_labels` (to build training sets), `config` | `ml`, MLflow (runs, artifacts, aliases), `gold.model_monitoring`, `aml_analysis.dq` |
| `svc-metadata` | Pushes metadata into DataHub: schemas from UC OSS, owners and classification from ODCS contracts, `dq_result` outcomes (document 08) | UC OSS metadata REST API, `aml_analysis.dq` | DataHub only (metadata); writes no data table |
| `svc-history` | Serves the Spark History Server: reads the Spark event logs so finished jobs can be inspected (document 08, section 3.6) | `aml-sparklogs` only | Nothing |

Every identity that runs Spark also writes its own event log to `aml-sparklogs` (section 6.2). That is a write to a monitoring bucket, not to a data zone, so it has no column in the matrix of section 4.2.

Three functions that previously had their own identity are now just configuration: the Airflow scheduler (reads no data), the `access_sync` DAG that was to apply policy (IAM rights only; never written, and its user was removed on 25 Dec 2026: the AML Access Console and the MinIO chart do its work, document 14), and the DAG that promotes a model to `champion` (now run as `svc-mlops`; the approval process before `champion` is in document 07).

Labels: only `svc-pipeline` writes `aml_labels`; only `svc-eval`, `svc-mlops` and the `analyst` role read it. Previously `svc-eval` both trained and measured, so a bug in training code could affect the measurements; moving training to `svc-mlops` removes that risk. In exchange there is one more identity that reads labels, so T13 and the time-based train/validation/test split are still needed.

### 2.3 An oddity: bronze contains labels

Re-reading the DDL shows that the boundary "labels live in `aml_labels`" is not enough, because **bronze carries labels mixed into the raw data**:

| Bronze table | Column or content carrying labels |
|---|---|
| `aml_amlgentex.bronze.tx_log` | `is_sar`, `pattern_id`, `model_type` |
| `aml_ibm.bronze.trans` | `is_laundering` |
| `aml_amlgentex.bronze.alert_models`, `normal_models` | the whole table is case labels |
| `aml_ibm.bronze.patterns` | the whole table is case labels |
| `aml_amlgentex.bronze.customer_name_seed` | column `planted_entity_id` is the UC2 answer |

Consequence: if a detection identity has `USE SCHEMA` on `bronze`, it can read labels without touching `aml_labels`. Rule: **bronze is also a sealed zone**, touched only by `svc-pipeline`. Every detection identity starts from silver. The cost of merging: `svc-pipeline` can read the labels mixed into bronze. A stricter treatment (separating labels at ingestion) is part of decision D3.

### 2.4 One person playing many roles

This is a one-person project, so there cannot be that many real people. Making the design still worth learning from:

- Create **9 users** in the IdP: two users for each of `investigator`, `analyst` and `admin` (to carry out four eyes), one for `mlro`, one for `auditor`, one for `validator`. When working, sign in as exactly the user for that task.
- The nine users deployed on 13 Dec 2026 are `investigator1`, `investigator2`, `analyst1`, `analyst2`, `admin1`, `admin2`, `mlro1`, `auditor1` and `validator1`, each in the group `grp_<role>` (the names are the project's own; `deploy/values/keycloak/README.md`).
- A second realm, `platform`, holds the two people who operate the platform: `platformadmin1` (group `grp_platform_admin`) and `platformviewer1` (`grp_platform_viewer`). It is separate because Argo CD trusts one identity provider, and because the operators of the platform are not the data roles of one project.
- The **negative test suite** in section 8 runs with exactly these identities, and this is what demonstrates the design works: "sign in as `hung.detect`, try to read labels, get denied".
- The four-eyes constraint is still enforced in code: two different users, even if the same real person sits behind them, because the constraint checks identity, not the human.

## 3. Data classification

Classification is the basis for tagging (ABAC on Databricks) and for deciding storage boundaries.

| Level | Name | Content | Location in the data model |
|---|---|---|---|
| C0 | Public | Sanctions and PEP lists, exchange rates | `aml_shared.reference.*` |
| C1 | Internal | Configuration, feature catalog, source metadata | `aml_shared.config.*` |
| C2 | Confidential | Transactions, accounts, features, risk scores (keys pseudonymized); numeric KYC such as age and salary; Spark event logs (job metadata and SQL text, no data rows) | `silver`, `features`, `gold.customer_risk_daily`, `aml-sparklogs` |
| C3 | PII | Customer and entity names | `silver.account_ext` (columns `customer_name`, `entity_name`), `bronze.customer_name_seed`, `gold.screening_hit.name_matched` |
| C4 | AML-sensitive | Alerts, cases, decisions, STR | `gold.alert_raw`, `aml_case`, `case_alert`, `case_decision`, `graph_pattern_hit`, `screening_hit`; Postgres `case_mgmt.*` |
| C5 | Sealed (labels) | Answers and labels, including those mixed into bronze; the validator's 8-week holdout is the strictest part | `aml_labels.*`, and the tables/columns in section 2.3 |
| C6 | Aggregate measures | Precision, recall, cross-domain comparison | `gold.rule_performance`, `typology_coverage`, `threshold_experiment`, `fp_by_normal_pattern`, `model_monitoring`, `aml_analysis.*` |

Age and salary are classed C2, not C3, because UC1 needs them as input; they are still indirect identifiers, so only detection and measurement identities may read them, and bronze (where they sit with the labels) stays sealed. Note: C6 is derived from C5 and so also needs control, but in aggregate form it reveals less. That is why `analyst` may view C6 (this is exactly the UC6 feedback loop) but not individual label rows.

## 4. Permission matrix

Legend: **R** read, **W** write, **RW** both, **P** propose only (written in a non-effective state), **A** approve, **—** no permission. "PG" is the Postgres case store. The detection columns are `alert_raw`, `graph_pattern_hit`, `screening_hit`, `customer_risk_daily`; the case columns are `aml_case`, `case_alert`, `case_decision`.

### 4.1 People

| Role | Bronze | Silver | PII | Features | Gold: detection | Gold: case | Gold: measures | Labels | Config | PG | MLflow |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `investigator` | — | — | — | — | — | — | — | — | — | R assigned cases and team cases awaiting review; writes through the `transition` function | — |
| `mlro` | — | — | — | — | — | R | R | — | A | R all cases, A STR | R |
| `analyst` | — | R (dev) | — | RW (dev) | RW (dev) | R | R | R (except holdout) | P | — | EDIT own experiments, R models |
| `validator` | — | — | — | R | — | — | R | R (including holdout) | R | W (`model_gov` through `transition`) | READ |
| `admin` | — | — | — | — | — | — | — | — | edit via pull request | — | — |
| `auditor` | — | — | — | — | R | R | R | — | R | R | R |

Notes:
- "(dev)" means only on the dev environment with sample data; prod is run by machine identities.
- `admin` deliberately does not read prod data, including PII and labels. The person who builds the pipeline does not need to see the data to build it: use sample or synthetic data. This mirrors how MinIO separates the `infraAdmin` and `iamAdmin` roles from data rights.
- `investigator` has no column in the lakehouse: all investigation happens in Postgres through the Case API.
- PII column: `—` means the clear value is not visible. Since 28 Dec 2026 this is a refusal of the whole table `silver.account_ext` (fixed deny `customer-names`, section 4.2); the column masking by the Spark extension can replace it later, so that `analyst` reads the other columns.

### 4.2 Machines

| Identity | Landing | Bronze | Silver | PII | Features | Gold: detection | Gold: case | Gold: measures | Labels | Config | PG | MLflow |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `svc-pipeline` | R | RW | W | W | RW | — | — | — | W | R | — | — |
| `svc-detect` | — | — | R (not `account_ext`) | **—** | RW | W | — | — | **— (masked)** | R | — | READ (champion) |
| `svc-screen` | — | — | R | R | — | W (`screening_hit`) | — | — | — | R | — | — |
| `svc-case` | — | — | R (transaction) | — | — | R | W | — | — | R | W | READ (champion; not yet) |
| `svc-eval` | — | — | — | — | R | R | R | W | R | R | via API | READ (not yet) |
| `svc-mlops` | — | — | — | — | R | — | — | W (`model_monitoring`) | R (except holdout) | R | W (`model_gov` through `transition`) | EDIT + alias |
| `svc-metadata` | — | — | — | — | — | — | — | — | — | — | — | — |
| `svc-history` | — | — | — | — | — | — | — | — | — | — | — | — |

`svc-metadata` has no cell: it only reads metadata through the UC OSS API and the `aml_analysis.dq` table (C6), reads no data table, and writes only to DataHub. `validator` records validation outcomes in `model_gov` through its `transition` function, on the page Model approval of the AML Access Console (since 2 January 2027); the conclusion goes to the `aml-evidence` bucket with the console's own MinIO user, and its address into `model_gov`. `svc-history` has no cell either: it reads only the Spark event logs in `aml-sparklogs`, which belong to no data zone, and writes nothing.

`svc-detect` also reads what it writes, `gold.alert_raw` (30 Dec 2026) and `gold.graph_pattern_hit` (31 Dec 2026): Delta reads the log of a table before every write, and Unity Catalog lets a table be written only with SELECT and MODIFY together. It still does not write `dq_result`, so the check results of its jobs are in their logs only.

For UC2 (30 Dec 2026), `svc-pipeline` writes one table of the shared catalogue, `aml_shared.reference.watchlist_entity`, and `svc-screen` also reads its own `gold.screening_hit`, for the same reason. `svc-screen` still reads no label, so it never sees `screening_truth`, which has the answers.

For UC6 (1 Jan 2027), `svc-eval` reads the labels, `gold` and `features.account_daily_agg`, and writes four tables of totals (C6): `gold.rule_performance`, `typology_coverage`, `fp_by_normal_pattern` and `screening_performance`. It writes no table that a detection or UC5 reads, so a label cannot come back through it. For the threshold test it also reads `silver.transaction`, `silver.account_edge_daily` and `features.account_counterparty`, and writes `gold.threshold_experiment`: it runs the rules again, and `svc-detect` cannot, because it would need the labels to say which set is better. No table with a customer is among them. A test on the column lineage lets these four tables count labels, and refuses any column of them that holds one.

The AML Access Console has a Unity Catalog identity of its own, `access-console@aml.local` (the service account of its Keycloak client), which is not a role and has no cell either: `uc.rego` lets it BROWSE the names of catalogs, schemas and tables, for the console's Resources page, and nothing else. It is set in Git (`data.console_lookup`, next to `bootstrap_admin`), so the console cannot widen it (document 14, section 9).

The two bold cells are the hard conditions of the project: **`svc-detect` cannot read labels and cannot see the customer-name column in clear form**. Both are hard barriers. Labels are blocked at MinIO (403, no way around it). The names are blocked in the same two places since 28 Dec 2026: the fixed deny `customer-names` in Git refuses SELECT on `silver.account_ext` to everyone but `svc-pipeline` and `svc-screen`, whatever the console grants, and the MinIO policy of `svc-detect` denies the files of that table. The table is not split (D2): it is closed whole, because Unity Catalog decides on tables and the Spark extension that would mask the column does not exist yet (and a hand-written job could turn it off, see 6.4).

What the closed table costs: `account_ext` of AMLGentex also holds age, salary, opening balance and city, which UC1 needs, and that of IBM holds the entity type. These columns are not names (C2), so `svc-pipeline` copies the ones a use case needs into `features`, where `svc-detect` reads them. Since 1 January 2027 `features.account_profile` holds age, salary and opening balance for UC1.

CI checks both conditions on every change of the contracts, the OPA data or the MinIO policies (`access-console/tests/test_classified_readers.py`, document 14, section 16.3).

### 4.3 Separation-of-duties and four-eyes rules

| Action | Proposer | Approver | Constraint |
|---|---|---|---|
| Rule PROPOSED → SHADOW | `analyst` | another `analyst` | Approver ≠ proposer |
| Rule SHADOW → ACTIVE | — | `mlro` | `approved_by` ≠ proposer; has `evidence_experiment_id` |
| Close a case without STR | `investigator` handling | another `investigator` | `reviewed_by` ≠ `decided_by` |
| File an STR | `investigator` reviews the proposal | `mlro` | `mlro` differs from both handler and reviewer |
| Model to `champion` | `analyst` submits (`SUBMITTED`) | `validator` concludes `VALIDATED`; `svc-mlops` activates | `validator` ≠ submitter; hash matches the submitted version; enforced in the `transition` function of `model_gov` (document 07) |
| Change access policy | `admin` opens a pull request | another `admin` | Cannot approve one's own pull request |

The current data model does not have enough columns to enforce these constraints; see section 9.2.

## 5. Case lifecycle and who may change state

`aml_case.status` has four values (`NEW`, `IN_REVIEW`, `CLOSED`, `STR_FILED`). To enforce four eyes, Postgres adds two intermediate states, and the status changes only through a single function, with no direct `UPDATE`.

![case lifecycle](../images/access-02-case-lifecycle-en.png)

*Figure: case lifecycle · who may move the status*


Accompanying rules:

- The person moving the case to the review step must differ from the handler (`decided_by`); `mlro` must differ from both handler and reviewer.
- `PENDING_REVIEW` and `PENDING_MLRO` exist only in Postgres. When pushing back to the lakehouse (`case_decision`), only the final states `CLOSED` or `STR_FILED` are carried.
- From `PENDING_MLRO` onward the case is hidden from the original handler; only the reviewer, `mlro` and `auditor` see it (RLS in section 7.3).

## 6. Enforcement architecture

### 6.1 Diagram

![access-control enforcement architecture](../images/access-01-architecture-en.png)

*Figure: access-control enforcement architecture · policy in Git generates configuration for each layer; OPA is the single decision point, asked by the UC server and by the Spark extension*

### 6.2 Division of labor: each layer decides one kind of right

Principle: **OPA is the only place that decides rights on data and on the catalog**, with two places applying its decisions: the Unity Catalog server (catalog rights, temporary credentials) and a Spark extension (table, column, row, column masking). The remaining rights use each tool's native mechanism. All of it is generated from one `policy.yaml` file in Git, so there is still a single source of truth even with five places of enforcement.

| Layer | Decides what | Mechanism | Does it stop unauthorized access? |
|---|---|---|---|
| OPA + Spark extension | Who reads or writes which table, column and row, and which columns are masked, through Spark SQL/DataFrame | Rego policy in OPA; the extension (hand-written, section 6.6) runs in Spark and asks OPA per table | Yes for users going through Kyuubi or Spark Connect with locked configuration; not yet for hand-written job code (see 6.4) |
| MinIO static policy | Which machine identity touches which bucket | Access keys bound to per-bucket and per-prefix policies | Yes: returns 403 whatever client is used |
| Postgres roles + RLS | Which cases an investigator sees; four eyes | Roles, row-level security, the `transition` function | Yes |
| Keycloak | Who is who, which group; roles in Airflow and MLflow | OIDC, groups, roles | For applications that honor the token |
| UC OSS 0.8 | Rights on the catalog (catalog, schema, table) and issuing temporary credentials (D4: on, OPA provider) | The UC server asks OPA through `decision-url`; native grants are ignored | Only for clients going through UC |

Why MinIO, Airflow, MLflow and Postgres do not ask OPA:

- **MinIO.** MinIO only needs to know which machine identity touches which bucket, and people do not need to touch MinIO: every human access goes through Kyuubi, and MinIO keys are issued only to machine identities. A machine's rights are static per identity, so a MinIO policy generated from `policy.yaml` is enough, with no per-request decision. The Spark extension does not stand in front of MinIO either: it runs only inside Spark.
- **Airflow and MLflow.** Their rights are "who may press run, who may view or change a model", not rights on data, so Keycloak groups are used. For MLflow artifacts specifically: the MLflow server runs in artifact-proxy mode (`--serve-artifacts`), so clients need no MinIO key; in exchange, the proxy gives users the server's rights over every artifact the server can reach, so artifact rights depend entirely on MLflow's own rights.
- **Postgres.** Four eyes depends on the state of each row; asking OPA per row cannot replace native row-level security.

Three conditions for this model to hold; each has a test in section 8.1:

1. No human has a MinIO access key (T16).
2. Humans reach data only through Kyuubi or Spark Connect, and cannot change the configuration that disables the extension (T15).
3. Machine-identity jobs are code reviewed in Git, and the hard barrier for them is MinIO (T1, T3).

Three facts about UC OSS still shape the design:

1. The server checks rights only when `server.authorization=enable`. The default backend is Casbin; from 0.8 you can set `server.authorization.provider=opa` together with `server.authorization.opa.decision-url`.
2. With the OPA provider, the native grant/revoke APIs still write their records but do not affect decisions, and UC does not fall back to them. OPA must return a boolean `result.allow`; this hook can only answer "allowed or not", so it cannot carry filters or masks. That is why column masking and row filtering live in the Spark extension (6.6), not in UC.
3. Rights on a catalog **do not stop** a client that holds credentials from reading storage directly.

Fact 3 is why MinIO must remain the hard boundary for machine identities, and why the design does not rely on UC's decisions alone. UC 0.8 is still at RC1 (section 9.3).

Storage layout convention: **one bucket per security group**, so that MinIO policies are simple to write and verify.

| Bucket | Contains | Written by | Read by |
|---|---|---|---|
| `aml-landing` | Raw source files | `svc-pipeline` | `svc-pipeline` |
| `aml-bronze` | Bronze schema of both sources | `svc-pipeline` | `svc-pipeline` |
| `aml-labels` | Catalog `aml_labels` | `svc-pipeline` | `svc-eval`, `svc-mlops` |
| `aml-lake` | Silver (including PII columns, per D2), features, gold, ml | per matrix | per matrix |
| `aml-config` | `aml_shared.*` | none yet: a loader identity when `aml_shared` gets data (the `access_sync` DAG planned here was never written, and its user was removed on 25 Dec 2026) | all machine identities |
| `aml-audit` | Access logs, object lock enabled | the log sources | `auditor` |
| `aml-evidence` | Model validation reports (document 07), versioning on | `validator` (through an app; people hold no MinIO keys) | `auditor` (on the page Model approval), `svc-mlops` (checks the path exists only) |
| `aml-mlflow` | MLflow artifacts (renamed from `mlflow-artifacts` to follow the `aml-*` convention) | the MLflow server, with its own key limited to this bucket (clients go through the proxy) | per MLflow rights |
| `aml-sparklogs` | Spark event logs, folder `events/` (document 08, section 3.6); 14-day lifecycle | the six job identities (`svc-pipeline`, `svc-detect`, `svc-screen`, `svc-case`, `svc-eval`, `svc-mlops`), under `events/` | `svc-history` |

Event logs: each job identity may write under `aml-sparklogs/events/` (`PutObject`, `AbortMultipartUpload`) and also holds `GetObject` and `ListBucket` there, because S3A checks a path with HEAD and LIST before it writes, including a HEAD on the key `events` itself (so the policy names `events` as well as `events/*`; without it MinIO answers 403 instead of 404 and S3A gives up; found when the History Server was first deployed). Each also holds `DeleteObject` there, because Spark renames `appstatus_<id>.inprogress` when a job ends and on S3 a rename is a copy plus a delete (without it the job logs an AccessDenied error at shutdown and its log stays `.inprogress`; found in the first end-to-end test, 12 Dec 2026). So a job identity can read and delete another job's event log. That is accepted: a log holds timings, plans, paths and configuration but no data rows, credentials are kept out of Spark configuration, and G18 checks it. `svc-history` reads only this bucket and has a hard Deny on the others.

The `analyst` role reads labels through OPA and the extension (Spark SQL), not through a MinIO key. In MinIO each machine identity has an access key bound to its own policy; the policy uses the same syntax as AWS IAM and Deny always beats Allow, so a hard Deny for `aml-labels` and `aml-bronze` can be added on every detection identity as a second line of insurance.

### 6.3 Identity

People and machines both go through Keycloak using OIDC (decision D1).

| Component | Authenticates people | Authenticates machines |
|---|---|---|
| Keycloak | Realm `aml`: 9 users, grouped by role (`grp_investigator`, `grp_analyst`...). Realm `platform`: the people who operate the platform (`grp_platform_admin`, `grp_platform_viewer`) | A separate client for each `svc-*` (client credentials), in realm `aml` |
| OPA | OPA has no users of its own: the generator puts the user list per role (from Keycloak groups) into the bundle data; the extension sends the user name of the Kyuubi or Spark Connect session in every call | The `svc-*` user names are in the same list |
| UC OSS | IdP sign-in, exchange the IdP token for a UC token at `/auth/tokens`; users must be registered beforehand. How UC sends identity to OPA must be re-checked when 0.8 is final | Token of a stand-in user for the machine (OSS has no service principal) |
| MinIO | People have no keys | Access key bound to a policy |
| Postgres | Through the Case API, passing the user identity into the session | A separate role per machine |
| Airflow | Keycloak provider (auth manager) | Not applicable (the scheduler reads no data) |
| MLflow | `mlflow-oidc-auth` plugin (Keycloak groups) | The token of its Keycloak client, with the audience `mlflow` (checked on 2 January 2027). Each machine is an account that the rights file names |
| DataHub | Keycloak OIDC; `analyst`, `mlro`, `auditor` read; `admin` edits owners, tags, glossary; `investigator` has no access | `svc-metadata` uses DataHub's system key (`datahub-auth-secrets`) and writes metadata only. The key can do everything inside DataHub, nothing outside it, so the `ValidatingAdmissionPolicy` `datahub-key` lets only pods under DataHub's own ServiceAccounts and `svc-metadata` use it |
| Superset | Keycloak OIDC; `mlro`, `auditor` view dashboards; only `analyst` has SQL Lab | No machine identity of its own: queries go through Kyuubi under the logged-in user name (impersonation, not verified) |
| Spark History Server | No login of its own: an `oauth2-proxy` in the same pod signs people in through Keycloak OIDC; only `grp_analyst` and `grp_admin` pass | `svc-history`: a MinIO key bound to a read-only policy on `aml-sparklogs` |
| Kubernetes (job pods) | not applicable | One ServiceAccount per machine identity that runs jobs, in the namespace `aml`, named like the identity (`svc-pipeline` to `svc-mlops`); the driver and the executors of a job run under it. The MinIO key of the identity is a Secret key that the job spec names, so a `ValidatingAdmissionPolicy` enforces the link: a pod under `svc-X` can read only the key `X` of the Secret `minio-users`, never the whole Secret, and `minio-root` is for the MinIO pods only. A second policy, `job-pods`, lets a job create or change only pods that run as itself |
| Argo CD | Keycloak realm `platform` (OIDC with PKCE): `grp_platform_admin` is `role:admin`, `grp_platform_viewer` is `role:readonly`, nobody else has a right; the local `admin` account stays as the way in when Keycloak is down | None: no job calls Argo CD, and CI only commits to Git |

### 6.4 Limits of each component

This section says plainly what the tools **cannot** do, so that nobody trusts a protection layer that does not exist.

| Component | Can do | Cannot do | Compensation |
|---|---|---|---|
| OPA + Spark extension (hand-written) | Decides table, column, row and masking per user and **per catalog** (the input has `catalog`); decision log for every decision; one source for both UC and Spark | Force the rules on hand-written code: a user can change configuration to disable the extension in their own Spark session; does not check read paths that bypass the SQL plan; the extension must cover every query form itself and be maintained for each Spark and Delta version | Users go only through Kyuubi or Spark Connect with a locked list of settings, on a Kyuubi version patched for the lock-list bypass bug; machine jobs rely on the MinIO barrier; T15, T16, T20–T24 |
| UC OSS 0.8 (OPA provider) | Asks OPA for decisions on the catalog; has `BROWSE`, `READ METADATA`, `MANAGE`; issues temporary credentials for S3-compatible storage (experimental) | Carry a mask or a filter (OPA returns only `allow`); block direct storage reads; cache decisions (each item in a listing is one OPA call); still at RC1 | Mask and row filtering in the extension; hard barrier at MinIO; OPA placed near UC with a short timeout |
| MinIO | Policy per bucket and prefix; Deny wins; STS; object lock | Mask columns inside Parquet files; decide per end user | Column masking in the Spark extension; humans have no keys |
| Postgres | Row-level RLS, `SECURITY DEFINER`, separate roles; four eyes | Not used for the lakehouse | Used for the case store |
| Airflow (Keycloak provider) | Users, roles, groups and admin rights managed in Keycloak; per-team permissions | Isolate secrets between DAGs; the provider is young (its first release was alpha) | Each task runs under its own identity; pin the provider version; test on the Airflow version you use |
| DataHub | Shows metadata, lineage and check results; rights by group | Prevent data leaks if profiling or sample values are on: DataHub becomes a path to labels and PII that bypasses OPA | Turn profiling and sample values off for every source (G13) |
| Spark History Server | Shows every finished job: stages, SQL text and plans, configuration, executor memory | Has no users or per-application rights: whoever reaches the port sees every application, so a job cannot be hidden from a viewer; SQL text can hold a literal | The server listens on the loopback only, behind an OIDC proxy that checks the group; credentials stay out of Spark configuration and no SQL is built from customer names (G17–G19) |
| MLflow (`mlflow-oidc-auth`) | Rights by group and by regex; levels READ, EDIT, MANAGE, NO_PERMISSIONS | A community-maintained plugin. Checked on 2 January 2027 (11.18.1 with MLflow 3.19.0): registering a version and changing an alias need the same right, `EDIT` on the model | Only `svc-mlops` has `EDIT` on models; an `analyst` has it on experiments and reads models. Nobody is an administrator: the rights are a file in Git (`deploy/helm/mlflow/values.yaml`). `champion` is set only for a `VALIDATED` version in `model_gov` |

One point I found only when re-reviewing Airflow: **a DAG's rights are the rights of the machine identity that runs it**. Whoever can edit the code of a DAG that runs as `svc-pipeline` inherits the right to read labels in bronze. So the DAG repo must be protected as a rights layer: locked main branch, every change through a pull request, `CODEOWNERS` requiring another `admin` to approve, and the list of people allowed to edit sensitive machines' DAGs kept separate from the rest.

A consequence for the `admin` role (acting as data owner): in UC OSS 0.7 there is no `BROWSE` or `MANAGE`; version 0.8 RC1 adds `BROWSE`, `READ METADATA` and `MANAGE`, but with the OPA provider all of these are decided by Rego, not by native grants. Locally, `admin` edits classification through pull requests into Git, and the generator turns the change into bundle data. On Databricks, `MANAGE`, `BROWSE` and `APPLY TAG` are all available.

### 6.5 Finer-grained control than the table level

Row filters and column masks are features of Databricks Unity Catalog; UC OSS does not have them. Locally, the Spark extension does the job following OPA's decision, so the table model stays the same in both environments.

| Need | Local | Databricks |
|---|---|---|
| Mask customer names for `analyst` (`svc-detect` is refused the table, section 4.2) | Today the whole table is refused. With the extension: OPA returns the `HASH` mask for `customer_name`, `entity_name` of `silver.account_ext`; the extension applies it; one table kept (D2) | Column mask attached through governed tags |
| Filter rows by user group or attribute inside the lakehouse | OPA returns a list of `(column, operator, value)` conditions that the extension adds to the plan | Row filter |
| The 8-week holdout is read only by `validator` (document 07) | `analyst`: OPA returns `business_date < holdout_start` on label tables partitioned by date; users go through Kyuubi, so they cannot turn it off (T15). `svc-mlops`: a MinIO Deny on the partition prefixes inside the holdout window, generated from `holdout_start` in `policy.yaml` (a hard barrier, since a hand-written job can turn the extension off). `svc-mlops` may not read label tables that are not partitioned by date (`laundering_pattern`, `screening_truth`), since prefixes cannot block them. `svc-eval` is not filtered because UC6 needs the whole timeline; it only outputs C6 aggregates. Each label table must be reviewed again when writing the Rego | Row filter by group |
| Investigator sees only assigned cases | RLS on Postgres | Row filter on the case table |
| Hide cases with an STR filed | RLS on Postgres | Row filter (or a separate table with narrow rights) |
| Mask small-group figures for `auditor` | Export only aggregated tables with groups below the threshold removed | Same, or a view |

### 6.6 Spark extension that calls OPA

This is the only part that must be written by hand. The design below is a specification for implementation and testing in phase 4; there is no code yet.

**How it works.** The extension registers a rule in Spark's analysis step (through `spark.sql.extensions`) and runs in the driver. When a query references a table, the extension calls OPA **once per table**, sending all the columns to be read. OPA returns whether access is allowed, which columns are masked, and the row-filter conditions. The extension inserts the masking projection directly on top of the table's scan, then the row filter, and only then the rest of the query.

| Call | Content |
|---|---|
| Sent to OPA | `user`, `action` (`read` or `write`), `catalog`, `schema`, `table`, `columns[]` |
| OPA returns | `allow`; `masks` (column → mask kind); `row_filters` (list of conditions) |

**A closed vocabulary, not free SQL.** Mask kinds come from a closed set: `HASH` (an HMAC with a secret salt, so it cannot be reversed with a dictionary), `NULL`, `LAST4`, `REDACT`. Filter conditions have the form `(column, operator, value)` with operators `eq`, `ne`, `in`, `not_in`, `lt`, `le`, `gt`, `ge`. Trino lets OPA return SQL expressions to wrap around column values; that is more powerful but makes the extension parse and validate SQL coming from policy. A closed set is smaller, each value can be tested, and it is also the direction Iceberg took for its read-restriction spec: a set of nine mask kinds defined so that two engines produce the same result.

**Mandatory requirements**, each with a test in section 8.1:
- **Deny on error.** If OPA does not answer, times out, or returns a conflict (two grants masking the same column with two different kinds), the extension rejects the query, just as the UC server returns 503 (T20).
- **Mask before filter.** Masking is applied before the user's filter, so `WHERE customer_name = 'X'` cannot reveal a masked value (T21).
- **Cover every read path.** CTEs, subqueries, joins, views, DataFrames, streaming, and reads of old Delta versions all go through the same rule (T23).
- **Writes to a masked table.** `UPDATE`, `DELETE`, `MERGE` are rejected for a user who has a mask on that table, otherwise masked data could be overwritten back (T22).
- **One call per table.** Trino once called OPA per column and later had to add a batch variant; the extension is batched from the start (T24). A short cache within the session is possible; the cost is that revoking a right takes effect no faster than the cache lifetime.

**Limits.** This is a soft barrier against hand-written job code (T15), at the same level as D2. The extension must keep up with each Spark and Delta version; Kyuubi AuthZ is the reference code for the rule structure (not read yet). OPA is placed close to Spark and UC, because every query and every listed item passes through it.

## 7. Sample configuration

The snippets below are samples for building the test suite; table and column names come from the data model. The Postgres snippet was run on Postgres 16 with fake data (results in section 8.1); the MinIO snippet has only been checked as valid JSON and has not run on a real MinIO; the OPA data snippet has only been checked as valid JSON, and the Rego snippet has never been run (OPA could not be installed in the environment where this document was written, so there is no `opa test` yet); the Databricks snippet has not been run.

### 7.1 Policy as code (the single source)

Since 24 Dec 2026 OPA's data (roles, grants, location grants) no longer comes from this file. It lives in the AML Access Console (document 14), as immutable versions with an author and a reason, served to OPA as a signed bundle; the Rego and `bootstrap_admin` stay in Git. The file below still describes the other layers. The samples of this section that mask the names for `svc-detect` (here and in the OPA data) predate the fixed deny `customer-names`: `svc-detect` is refused the whole table `silver.account_ext` (section 4.2).

```yaml
# access/policy.yaml — source of truth; all other configuration is generated from it
roles:
  svc_detect:
    kind: service
    identity: svc-detect
    grants:
      - { zone: silver,    catalogs: [aml_amlgentex, aml_ibm], schemas: [silver],   access: read,
          mask: { customer_name: HASH, entity_name: HASH } }   # generates the mask data for OPA
      - { zone: features,  catalogs: [aml_amlgentex, aml_ibm], schemas: [features], access: readwrite }
      - { zone: gold_detect, catalogs: [aml_amlgentex, aml_ibm], schemas: [gold],
          tables: [alert_raw, graph_pattern_hit, customer_risk_daily], access: write }
      - { zone: config,    catalogs: [aml_shared], schemas: [config, reference], access: read }
      - { zone: spark_logs, prefix: events/, access: eventlog }   # Put + Get + Delete + List; every identity that runs Spark has this line
    deny:
      - { zone: labels }          # second insurance: Deny in MinIO, beats every Allow
      - { zone: bronze }
  analyst:
    kind: human
    keycloak_group: grp_analyst
    grants:
      - { zone: silver,   catalogs: [aml_amlgentex, aml_ibm], schemas: [silver], access: read,
          env: dev, mask: { customer_name: HASH, entity_name: HASH } }
      - { zone: labels,   catalogs: [aml_labels], access: read }
  investigator:
    kind: human
    keycloak_group: grp_investigator
    grants:
      - { zone: case_store, access: read, row_scope: assigned_or_pending_review }
  svc_mlops:
    kind: service
    identity: svc-mlops
    grants:
      - { zone: features, catalogs: [aml_amlgentex, aml_ibm], schemas: [features], access: read }
      - { zone: ml,       catalogs: [aml_amlgentex, aml_ibm], schemas: [ml],       access: readwrite }
      - { zone: labels,   catalogs: [aml_labels], access: read }
      - { zone: gold_measure, catalogs: [aml_amlgentex, aml_ibm], schemas: [gold], tables: [model_monitoring], access: write }
  svc_metadata:
    kind: service
    identity: svc-metadata
    grants:
      - { zone: uc_metadata, access: browse }      # metadata only, no data reads
      - { zone: dq, catalogs: [aml_analysis], schemas: [dq], access: read }
    deny:
      - { zone: labels }
      - { zone: bronze }
  svc_history:
    kind: service
    identity: svc-history
    grants:
      - { zone: spark_logs, prefix: events/, access: read }   # event logs only; no catalog, no data zone
    deny:
      - { zone: labels }
      - { zone: bronze }
      - { zone: lake }
separation_of_duties:
  - { action: rule_activate,  proposer: analyst,      approver: mlro,         distinct: true }
  - { action: case_close,     proposer: investigator, approver: investigator, distinct: true }
  - { action: str_file,       proposer: investigator, approver: mlro,         distinct: true }
  - { action: model_champion, proposer: analyst,      approver: validator,    distinct: true }
holdout:
  start: 2026-xx-xx              # the last 8 weeks; generates the OPA row filter for analyst and the MinIO Deny for svc-mlops
  readers: [validator, svc_eval]
```

The generator reads this file and emits five things: the MinIO policy (machine identities only), the OPA bundle (the `data.policy` data plus fixed Rego files, pushed to where OPA loads it), the groups and roles in Keycloak (with Airflow, MLflow, DataHub, Superset and Spark History Server rights; the proxy's group list `grp_analyst`, `grp_admin` comes from here), the UC configuration (pointing `decision-url` at OPA on OSS; group-based grants on Databricks), and the roles and RLS for Postgres. A DAG compares the real state with Git and reports drift.

### 7.2 MinIO: the detection identity

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadSilverAndFeatures",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:ListBucket"],
      "Resource": [
        "arn:aws:s3:::aml-lake",
        "arn:aws:s3:::aml-lake/silver/*",
        "arn:aws:s3:::aml-lake/features/*"
      ]
    },
    {
      "Sid": "WriteFeaturesAndDetectionGold",
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::aml-lake/features/*",
        "arn:aws:s3:::aml-lake/gold/alert_raw/*",
        "arn:aws:s3:::aml-lake/gold/graph_pattern_hit/*",
        "arn:aws:s3:::aml-lake/gold/customer_risk_daily/*"
      ]
    },
    {
      "Sid": "NoCustomerNames",
      "Effect": "Deny",
      "Action": "s3:*",
      "Resource": ["arn:aws:s3:::aml-lake/silver/account_ext", "arn:aws:s3:::aml-lake/silver/account_ext/*"]
    },
    {
      "Sid": "WriteOwnSparkEventLog",
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": ["arn:aws:s3:::aml-sparklogs/events", "arn:aws:s3:::aml-sparklogs/events/*"]
    },
    {
      "Sid": "ListSparkEventLogFolder",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::aml-sparklogs"],
      "Condition": { "StringLike": { "s3:prefix": ["events", "events/*"] } }
    },
    {
      "Sid": "HardDenySealedZones",
      "Effect": "Deny",
      "Action": ["s3:*"],
      "Resource": [
        "arn:aws:s3:::aml-labels", "arn:aws:s3:::aml-labels/*",
        "arn:aws:s3:::aml-bronze", "arn:aws:s3:::aml-bronze/*"
      ]
    }
  ]
}
```

Note: granting `ListBucket` at the `aml-lake` bucket level lets this identity list the names of the other folders in the bucket, although it cannot read their content. If table names are also sensitive, add an `s3:prefix` condition to the Allow statement. This policy allows reading even the customer-name column at the file level (silver shares the `aml-lake` bucket); masking the column is the job of the Spark extension, so this is a soft barrier against hand-written jobs, as stated in section 4.2.

The two `aml-sparklogs` statements are the same for every identity that runs Spark. `svc-history` has its own read-only policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadSparkEventLogs",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::aml-sparklogs/events", "arn:aws:s3:::aml-sparklogs/events/*"]
    },
    {
      "Sid": "ListSparkEventLogs",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::aml-sparklogs"],
      "Condition": { "StringLike": { "s3:prefix": ["events", "events/*"] } }
    },
    {
      "Sid": "HardDenyDataBuckets",
      "Effect": "Deny",
      "Action": ["s3:*"],
      "Resource": [
        "arn:aws:s3:::aml-labels", "arn:aws:s3:::aml-labels/*",
        "arn:aws:s3:::aml-bronze", "arn:aws:s3:::aml-bronze/*",
        "arn:aws:s3:::aml-lake", "arn:aws:s3:::aml-lake/*"
      ]
    }
  ]
}
```

`svc-history` has no write or delete right. The job policy has `DeleteObject` only because of the rename described in section 6.2; the 14-day clean-up is still a MinIO lifecycle rule, not something a client does. Like the policy above, both have only been checked as valid JSON.

### 7.3 Postgres: the case store with row-level security

```sql
CREATE SCHEMA IF NOT EXISTS case_mgmt;

CREATE TABLE IF NOT EXISTS case_mgmt.aml_case (
    case_id        text PRIMARY KEY,
    opened_date    date        NOT NULL,
    status         text        NOT NULL
        CHECK (status IN ('NEW','IN_REVIEW','PENDING_REVIEW','PENDING_MLRO','CLOSED','STR_FILED')),
    assigned_to    text        NOT NULL,
    team           text        NOT NULL,
    decided_by     text,
    reviewed_by    text,
    approved_by    text,
    CONSTRAINT four_eyes_close CHECK (reviewed_by IS NULL OR reviewed_by <> decided_by)
);

-- The table owner (the role that runs migrations) does not sign in day to day; it bypasses RLS and owns the function below.
ALTER TABLE case_mgmt.aml_case ENABLE ROW LEVEL SECURITY;

-- The three role-based roles cannot sign in. Only svc_case signs in, then does SET LOCAL ROLE for each request.
CREATE ROLE role_investigator NOLOGIN;
CREATE ROLE role_mlro         NOLOGIN;
CREATE ROLE role_auditor      NOLOGIN;
CREATE ROLE svc_case          LOGIN IN ROLE role_investigator, role_mlro, role_auditor;

GRANT USAGE ON SCHEMA case_mgmt TO role_investigator, role_mlro, role_auditor;
GRANT SELECT ON case_mgmt.aml_case TO role_investigator, role_mlro, role_auditor;

-- For each request, the Case API opens a transaction and sets: SET LOCAL ROLE role_investigator; SET LOCAL app.user_id = '...'; SET LOCAL app.team = '...';
CREATE POLICY investigator_visible ON case_mgmt.aml_case
    FOR SELECT TO role_investigator
    USING (
        (assigned_to = current_setting('app.user_id', true)
            AND status NOT IN ('PENDING_MLRO','STR_FILED'))
        OR (team = current_setting('app.team', true)
            AND status = 'PENDING_REVIEW'
            AND assigned_to <> current_setting('app.user_id', true))
        OR reviewed_by = current_setting('app.user_id', true)
    );

CREATE POLICY mlro_all ON case_mgmt.aml_case
    FOR SELECT TO role_mlro USING (true);

CREATE POLICY auditor_all ON case_mgmt.aml_case
    FOR SELECT TO role_auditor USING (true);

-- The roles above have only SELECT, so nobody can UPDATE directly; status changes only through the function below.
CREATE OR REPLACE FUNCTION case_mgmt.transition(p_case text, p_to text)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = case_mgmt, pg_temp
AS $$
DECLARE
    v_from     text;
    v_assigned text;
    v_dec      text;
    v_rev      text;
    v_actor    text := current_setting('app.user_id');
    v_role     text := replace(current_setting('role'), 'role_', '');  -- the role in effect, the same role that RLS sees
BEGIN
    SELECT status, assigned_to, decided_by, reviewed_by INTO v_from, v_assigned, v_dec, v_rev
      FROM aml_case WHERE case_id = p_case FOR UPDATE;
    IF v_from IS NULL THEN RAISE EXCEPTION 'case % not found', p_case; END IF;
    IF NOT (
        (v_role = 'investigator' AND v_from = 'NEW'       AND p_to = 'IN_REVIEW'     AND v_actor = v_assigned) OR
        (v_role = 'investigator' AND v_from = 'IN_REVIEW' AND p_to = 'PENDING_REVIEW' AND v_actor = v_assigned) OR
        (v_role = 'investigator' AND v_from = 'PENDING_REVIEW' AND p_to IN ('CLOSED','PENDING_MLRO')
                                 AND v_actor IS DISTINCT FROM v_dec AND v_actor IS DISTINCT FROM v_assigned) OR
        (v_role = 'mlro' AND v_from = 'PENDING_MLRO' AND p_to IN ('STR_FILED','IN_REVIEW')
                         AND v_actor IS DISTINCT FROM v_dec AND v_actor IS DISTINCT FROM v_rev
                         AND v_actor IS DISTINCT FROM v_assigned)
    ) THEN
        RAISE EXCEPTION 'transition % -> % not allowed for role % (actor %)', v_from, p_to, v_role, v_actor;
    END IF;
    UPDATE aml_case
       SET status      = p_to,
           decided_by  = CASE WHEN v_from IN ('NEW','IN_REVIEW') THEN v_actor ELSE decided_by END,
           reviewed_by = CASE WHEN v_from = 'PENDING_REVIEW' THEN v_actor ELSE reviewed_by END,
           approved_by = CASE WHEN v_from = 'PENDING_MLRO'   THEN v_actor ELSE approved_by END
     WHERE case_id = p_case;
END;
$$;

REVOKE ALL ON FUNCTION case_mgmt.transition(text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION case_mgmt.transition(text, text) TO role_investigator, role_mlro;
```

This function is where four eyes is enforced: the reviewer cannot be the same as the handler, and `mlro` cannot be the same as both the handler and the reviewer. Two points are easy to get wrong when writing it yourself: `FORCE ROW LEVEL SECURITY` would make the table owner subject to RLS as well and make the `SECURITY DEFINER` function see no rows; and RLS only filters rows, so the roles still need `GRANT SELECT` at the table level.

### 7.4 OPA: decisions for the Spark extension

Two parts: a fixed Rego file (written once), and the `data.policy` data that the generator produces from `policy.yaml` whenever the policy changes. The extension calls `POST /v1/data/aml/spark/decision`. The Rego below is a draft that has **never been run**: the environment where this document was written could not install OPA. The first job in phase 4 is to write `opa test` for it.

```rego
package aml.spark

import rego.v1

# Data: data.policy is produced by the generator from policy.yaml (below).
# Default deny. Any evaluation error (including a mask conflict) is also treated as a deny by the extension.
default decision := {"allow": false}

user_roles contains r if {
	some r, members in data.policy.members
	input.user in members
}

action_ok(g) if {
	input.action == "read"
	g.access in {"read", "readwrite"}
}

action_ok(g) if {
	input.action == "write"
	g.access in {"write", "readwrite"}
}

matching contains g if {
	some r in user_roles
	some g in data.policy.roles[r].grants
	input.catalog in g.catalogs
	input.schema in g.schemas
	input.table in object.get(g, "tables", [input.table])
	action_ok(g)
}

denied if {
	some r in user_roles
	some d in data.policy.roles[r].deny
	input.catalog in d.catalogs
	input.schema in object.get(d, "schemas", [input.schema])
}

# Writing to a table that is masked: deny, so masked data cannot be written back over the original.
write_with_mask if {
	input.action == "write"
	some g in matching
	count(object.get(g, "mask", {})) > 0
}

# Two grants masking the same column with two different kinds make the merge fail → deny.
masks := {col: kind |
	some g in matching
	some col, kind in object.get(g, "mask", {})
	col in input.columns
}

# The conditions of several grants are joined with AND (strictest).
row_filters := [f |
	some g in matching
	some f in object.get(g, "row_filters", [])
]

decision := {"allow": true, "masks": masks, "row_filters": row_filters} if {
	count(matching) > 0
	not denied
	not write_with_mask
}
```

Sample data (abridged: two roles):

```json
{
  "policy": {
    "members": {
      "svc_detect": [
        "svc-detect"
      ],
      "analyst": [
        "analyst1",
        "analyst2"
      ]
    },
    "roles": {
      "svc_detect": {
        "grants": [
          {
            "catalogs": [
              "aml_amlgentex",
              "aml_ibm"
            ],
            "schemas": [
              "silver"
            ],
            "access": "read",
            "mask": {
              "customer_name": "HASH",
              "entity_name": "HASH"
            }
          },
          {
            "catalogs": [
              "aml_amlgentex",
              "aml_ibm"
            ],
            "schemas": [
              "features"
            ],
            "access": "readwrite"
          },
          {
            "catalogs": [
              "aml_amlgentex",
              "aml_ibm"
            ],
            "schemas": [
              "gold"
            ],
            "tables": [
              "alert_raw",
              "graph_pattern_hit",
              "customer_risk_daily"
            ],
            "access": "write"
          }
        ],
        "deny": [
          {
            "catalogs": [
              "aml_labels"
            ]
          },
          {
            "catalogs": [
              "aml_amlgentex",
              "aml_ibm"
            ],
            "schemas": [
              "bronze"
            ]
          }
        ]
      },
      "analyst": {
        "grants": [
          {
            "catalogs": [
              "aml_labels"
            ],
            "schemas": [
              "amlgentex",
              "ibm"
            ],
            "access": "read"
          },
          {
            "catalogs": [
              "aml_amlgentex",
              "aml_ibm"
            ],
            "schemas": [
              "silver"
            ],
            "access": "read",
            "mask": {
              "customer_name": "HASH",
              "entity_name": "HASH"
            }
          }
        ],
        "deny": []
      }
    }
  }
}
```

A sample call:

```json
{
  "user": "svc-detect",
  "action": "read",
  "catalog": "aml_ibm",
  "schema": "silver",
  "table": "account_ext",
  "columns": [
    "account_id",
    "customer_name",
    "entity_name"
  ]
}
```

should return:

```json
{
  "allow": true,
  "masks": {
    "customer_name": "HASH",
    "entity_name": "HASH"
  },
  "row_filters": []
}
```

Notes:
- `catalog` is in the input, so `aml_ibm` and `aml_amlgentex` can have different rights; this is where it differs from the Ranger-based version (T19 now tests it for real).
- The UC side uses a different Rego package (`aml.uc`) for `decision-url`. It is written and deployed since 13 Dec 2026 (`deploy/helm/opa/files/uc.rego`, with the grants of section 4 in `data.json`, by Keycloak group and user since doc 14 s16.7 (step C), down to the table, 24 tests); the OPA API itself accepts only that one question (`authz.rego`).
- The names `analyst1` and `analyst2` are placeholders.

### 7.5 Grants in Unity Catalog

On Databricks, rights are granted to groups and need three layers (catalog, schema, table):

```sql
-- Databricks. USE CATALOG + USE SCHEMA + SELECT are all needed at once.
GRANT USE CATALOG ON CATALOG aml_ibm            TO `grp_aml_detect`;
GRANT USE SCHEMA  ON SCHEMA  aml_ibm.silver     TO `grp_aml_detect`;
GRANT SELECT      ON SCHEMA  aml_ibm.silver     TO `grp_aml_detect`;
-- grp_aml_detect has NO rights at all on the catalog aml_labels
```

On OSS (decision D4: enable `server.authorization`), from 0.8 the server is configured as follows; there is no grant command, because native grants are ignored when the provider is OPA:

```properties
server.authorization=enable
server.authorization.provider=opa
server.authorization.opa.decision-url=http://opa:8181/v1/data/aml/uc/decision
```

Rights at the catalog and schema level sit in the same OPA bundle as the Spark part. Column and row rights belong to the extension. If 0.8 is not final when you start, version 0.7 still works with the default backend: the generator prints grants per user through the permissions API, only at catalog and schema level, and the Spark part stays as above.

## 8. Testing and logging

### 8.1 Negative test suite

Run whenever the policy changes, and ideally wire it into a check pipeline. Each row is an automated test, run with exactly the identity named in the first column. Rows T5–T8 and T12 I ran for real on Postgres 16 with the sample in section 7.3 and they gave the results in the last column; the other rows are specifications for the implementation step. T15, T16 and T20–T24 depend on real Kyuubi and extension configuration, so they cannot be run here.

| # | Identity | Action | Correct result |
|---|---|---|---|
| T1 | `svc-detect` | Read `aml-labels` over S3 (bypassing Spark and UC) | 403 |
| T2 | `svc-detect` | `SELECT` on `aml_labels.*` through Spark SQL | Denied (OPA) |
| T3 | `svc-detect` | Read `aml-bronze` | 403 |
| T4 | `svc-detect` | Read `silver.account_ext` (`customer_name`) through SQL, and its files over S3 | Denied (OPA); 403 (MinIO) |
| T5 | `investigator` | Read another person's case | 0 rows |
| T6 | `investigator` | Directly `UPDATE` a case status | Denied |
| T7 | `investigator` | Review a case they handled themselves | `transition` error |
| T8 | `mlro` | Approve the STR of a case they reviewed | `transition` error |
| T9 | `analyst` | Set a rule to ACTIVE | Denied |
| T10 | `auditor` | Write to any table | Denied |
| T11 | `admin` | Read any table | Denied |
| T12 | The original handler and any role other than the reviewer, `mlro`, `auditor` | See a `PENDING_MLRO` or `STR_FILED` case | 0 rows |
| T13 | Structural check | Tables in `silver`, `features`, `gold` (detection block) have no label column | Pass |
| T14 | A revoked identity | Exchange the token and call the API | Denied |
| T15 | Ordinary user | Set `spark.sql.optimizer.excludedRules` or other configuration keys (including the short form without prefix) to disable the OPA extension or to enable direct path reads | Rejected |
| T16 | Ordinary user | Read an S3 path directly or use a MinIO access key | No key; path rejected |
| T17 | Configuration check | The bundle revision active in OPA is the console's live version (document 14); Keycloak, MinIO and Postgres match `policy.yaml` | No drift |
| T18 | `analyst` | Read `customer_name` in silver through Kyuubi | Denied (OPA) until the extension exists, then value masked |
| T19 | A user with rights only on `aml_ibm.silver` | Read `aml_amlgentex.silver` | Denied (OPA distinguishes catalogs) |
| T20 | Any user | Turn OPA off or make it time out, then read a table through Spark and through UC | Spark rejects; UC returns 503; no path fails open |
| T21 | `analyst` | `WHERE customer_name = '<real name>'` on a masked table | 0 rows |
| T22 | A user with a mask on the table | `UPDATE`, `DELETE`, `MERGE` into that table | Denied |
| T23 | `analyst` | Read a masked column through a CTE, subquery, join, view, DataFrame, streaming and an old version | Always masked |
| T24 | Performance check | Number of OPA calls for a query that reads N tables | Equals N (one call per table) |
| T25 | A job pod of identity X | Reference the key of another identity, the whole Secret `minio-users`, or `minio-root` | Refused by admission; the pod is not created |
| T26 | Any pod in `aml` that is not DataHub's | Reference the Secret `datahub-auth-secrets`; as `svc-metadata`, another key than `system_client_secret` or the whole Secret. The same for `datahub-db`, which `svc-metadata` may not use at all | Refused by admission; the pod is not created |
| T27 | The code of a job of identity X | Create a pod under the ServiceAccount of another identity, or change the image of such a pod | Refused by admission |

Tests for model governance (G1–G12, document 07; G1–G10 ran for real on Postgres 16) and for DataHub and the quality gate (G13–G16, document 08). Added on 10 Dec 2026. The tests for the Spark History Server (G17–G19, document 08, section 3.6) were added on 12 Dec 2026.

| # | Identity | Action | Correct result |
|---|---|---|---|
| G1 | Developer (`analyst`) | Validate the model they submitted | `transition` error |
| G2 | Developer (`analyst`) | `UPDATE` the status directly | Denied |
| G3 | `validator` | Validate a version not yet submitted (`DRAFT`) | `transition` error |
| G4 | `svc-mlops` | Activate with a hash different from the submitted one | `transition` error |
| G5 | `svc-mlops` | Activate a version that was not validated | `transition` error |
| G6 | `validator` | Conclude without a report | `transition` error |
| G7 | `validator` | Activate the model themselves | `transition` error |
| G8 | `svc-mlops` | Roll back to a validated version | Succeeds |
| G9 | `svc-mlops` | Activate a `DRAFT` or `REJECTED` version | `transition` error |
| G10 | `svc-mlops` | Retire a version overdue for revalidation | Succeeds; the flag only shows in the view |
| G11 | `analyst`, `svc-mlops` | Read labels inside the 8-week holdout | `analyst`: 0 rows (OPA row filter); `svc-mlops`: 403 (MinIO) |
| G12 | Regular user | Write the `champion` alias in MLflow | Denied |
| G13 | Any DataHub user | View sample values or column statistics of `aml_labels.*` or `customer_name` | No data (profiling off) |
| G14 | `investigator` | Log in to DataHub | Denied |
| G15 | `svc-metadata` | Read a data table through Spark or MinIO | Denied |
| G16 | Any job | Write a partition when GX reports a blocking failure | The old partition stays |
| G17 | `svc-history` | Read `aml-lake`, `aml-labels` or `aml-bronze` over S3; write or delete anything in `aml-sparklogs` | 403 |
| G18 | Structural check | After a screening job and a job that used a MinIO key, search `aml-sparklogs/events/` for a MinIO secret key, a Keycloak client secret and a planted customer name (document 09) | Not found |
| G19 | `investigator`, `mlro`, `auditor`, `validator`, and a user who is not signed in | Open `https://spark-history.aml.localhost`, or reach port 18080 of the pod from another pod | Login required, then 403; the port refuses the connection |

G17, the secret-key part of G18 and the network half of G19 ran for real on 12 Dec 2026 against the deployed MinIO and History Server: `svc-history` got 403 on `aml-lake`, `aml-labels` and `aml-bronze` and could not write or delete in `aml-sparklogs`; an event log of 812 events held none of three job keys, the `svc-history` key or the root password; and another pod could not connect to port 18080 of the History Server pod. On 13 Dec 2026 the login half of G19 ran for real too: signing in as each of the nine users through Keycloak and `oauth2-proxy`, only `analyst1`, `analyst2`, `admin1` and `admin2` reached the UI, the other five got 403, a wrong password was refused and an anonymous request was sent to the Keycloak login. The planted-name part of G18 waits for a screening job.

T13 matters because it stops errors like "someone added `is_sar` to a feature table". It needs a comparison with the list of known label columns (`is_sar`, `is_laundering`, `pattern_id`, `model_type`, `planted_entity_id`, `typology`, `label_semantics`). Since 30 Dec 2026 it also looks at what every column is made from (`governance/tests/test_column_lineage.py`): a label or a customer name that enters a value, a condition, a join or a filter fails CI, whatever the new column is called. The few places where a label column is used without telling anything are listed there, with the only way each may be used and the reason. It cannot see a value that a job collects in its driver and writes back as a constant; no job does that.

### 8.2 Access logs

The law requires records, reports and analysis results to be kept for **5 years** (Article 38), so logs must be tamper-resistant.

| Source | Records what | Stored in |
|---|---|---|
| OPA decision log | Every allow or deny decision from UC and the extension, by user, table, column, mask kind | Sent to the AML Access Console (90 days), which copies it every hour to `aml-audit/access-console/` with the policy versions and their events; object lock in GOVERNANCE mode, 5 years (doc 14 s8) |
| MinIO audit | Every object read/write, by machine identity | Webhook to `aml-audit` with object lock |
| Postgres | Every case status change, who made it, from which state to which | Table `case_mgmt.audit_log`, `INSERT` only, add `pgaudit` if needed |
| Keycloak | Sign-ins, failed sign-ins, revocations, group changes | Exported periodically to `aml-audit` |
| Airflow | Who triggered, deleted, edited a DAG | Airflow audit log, exported periodically |
| AML Access Console (instead of `access-sync`) | Every policy version, apply, rollback, sync and review | Its own Postgres (`change_event`), copied every hour to `aml-audit` (doc 14 s8) |

Two conditions make the logs worth having: the logs are **not writable by the people being monitored**, and there is a sample query for `auditor` that answers "who read the data of account X in the last 30 days".

## 9. Decisions taken, options considered, and data-model proposals

### 9.1 Six decisions taken

| # | Question | Decision | Consequence for the design |
|---|---|---|---|
| D1 | User identity | Keycloak | Realm `aml`: 9 users, groups by role; Airflow and MLflow take rights from groups; the generator puts the user list per role into the OPA data. Realm `platform` (added 13 Dec 2026): the operators of the platform, for Argo CD and other platform tools, kept apart so that another project can have its own realm |
| D2 | Split PII out of `silver.account_ext` | Keep as is (no table split) | No `account_pii` and no `aml-pii` bucket; the table is closed whole to everyone but `svc-pipeline` and `svc-screen` (since 28 Dec 2026, section 4.2), a hard barrier. Consequence: its other columns reach the use cases through `features`. Masking the name column only needs the Spark extension |
| D3 | Bronze contains labels | Option a: treat `svc-pipeline` as trusted, verified by T13 | `svc-pipeline` can still read the labels mixed into bronze; separating labels at ingestion is left for a later hardening step |
| D4 | Enable `server.authorization` in UC OSS | Enable, with an extra third-party tool | The tool is OPA: UC 0.8 asks OPA through `decision-url` for catalog rights and temporary credentials; Ranger was dropped (does not distinguish catalogs, adds three heavy services) |
| D5 | Investigation UI | Option a: Postgres and Case API (RLS) | Hard barrier and four eyes; investigators have no path into the lakehouse |
| D6 | Column masking and row filtering locally | A hand-written Spark extension asking OPA (option 3); OpenFGA not used yet | OPA is the single decision point for both UC and Spark; the main cost is writing and maintaining the extension (section 6.6); OpenFGA is kept for when relationships get more complex (9.4) |

### 9.2 Proposed columns and tables to add (not yet applied to the data model)

To enforce the constraints in sections 4.3 and 8, the following are needed:

| Table | Add | Reason |
|---|---|---|
| `aml_shared.config.rule_config` | `proposed_by`, `proposed_at` | Today only `approved_by` exists; "approver ≠ proposer" cannot be checked |
| `gold.case_decision` | `reviewed_by`, `reviewed_at` | Today only `decided_by` exists; the reviewer cannot be recorded |
| Postgres `case_mgmt.aml_case` | `assigned_to`, `team`, `approved_by`, intermediate states | Needed for RLS; the lakehouse table `gold.aml_case` does not need these columns |
| Postgres `case_mgmt.audit_log` | New table | Log of status changes |
| Postgres `case_mgmt.str_report` | New table | Where STR content is stored, with tighter RLS than the case table |
| `aml_analysis.audit.access_event` | New table | Converges the logs from the sources |

Because D2 is "keep as is", this list no longer contains the table `silver.account_pii`. I have not touched the data model, Excel or SQL; the changes above are not approved yet, and when you approve them I will update those files following the same procedure as before.

### 9.3 Verification results and what remains

I researched the documentation and source repositories. The "Result" column is what I found; the "Remaining" column is what only a trial run can answer. I could not run OPA, Kyuubi or UC OSS in this environment.

| # | Question | Result | Remaining |
|---|---|---|---|
| 1 | How does UC OSS 0.8 ask OPA, and when is it final? | UC OSS 0.8.0 was released on 10 Dec 2026 and has the OPA provider. Configured with `provider=opa` and `decision-url`; OPA returns a boolean `result.allow`; an OPA failure becomes HTTP 503; no caching; each item in a listing is one call; native grants are ignored. The guide and the input shape were read in the 0.8.0 documentation: `principal {id, email}`, `privilege` (`USE_CATALOG`, `SELECT`, ...), `resource {id, type, name, parents}` with the parents running from the schema to the catalog; UC sends no groups, so the roles come from the OPA data. The package `aml.uc` is written and deployed (13 Dec 2026, `deploy/helm/opa`) | How the 0.2.x Spark connector behaves against this server (section 3.5 of document 08, option A) |
| 2 | Does OPA returning masks and filters need partial evaluation? | Not with this design: Rego runs with `user` already known and returns a fixed structure. Partial evaluation producing `WHERE` is in the OPA docs, and Styra describes filter and mask generation in Enterprise OPA; which parts exist in the OSS build is not confirmed | Not needed for the first version |
| 3 | Does the extension work with Delta tables through the UC OSS catalog? | No documentation or report found of Kyuubi AuthZ (the reference code) running with a UC OSS catalog; Kyuubi supports DataSourceV2 from 1.6.0 and Delta from 1.9.0 | Not verified; needs a trial |
| 4 | Coverage of the Catalyst rule (views, CTEs, writes, time travel)? | Not verified. Trino shows the OPA protocol can carry row filters and masks, and that a batch call had to be added for masks | Write T21–T24 before writing the rule |
| 5 | Can disabling the extension be locked? | Kyuubi's documentation says plainly that users can disable the plugin through configuration, and offers prohibition mechanisms: ignore and restrict lists at session level, a lock list at engine level; `spark.sql.runSQLOnFiles` and `spark.sql.extensions` are locked by default; a `SET` changing `excludedRules` that contains an authz rule is blocked. A lock-list bypass through short setting names without a prefix has been found (CVE-2026-62391, for a different key) | Use a patched Kyuubi; T15 tries many key spellings; check that the hand-written extension is locked the same way |
| 6 | UC OSS sign-in through Keycloak? | Configuration uses a shared authorization-url, token-url, client-id and client-secret; users exchange the IdP token for a UC token and must be registered first. The Nebari pack signs in to the UC UI through Keycloak (PKCE) and then exchanges the token | People: feasible. Machine identity (client credentials): not seen; fallback is a stand-in user's token |
| 7 | Resources for OPA compared with the Ranger trio? | The Ranger option needs Ranger Admin (about 1.5 GB minimum), Solr for audit, and Postgres; this option drops all three. OPA's own resource use has not been measured | Measure on a laptop |
| 8 | Do Airflow and MLflow work with Keycloak? | Airflow's Keycloak provider is at version 0.13.0 (2026-11-23), delegates every decision to Keycloak (with a cache), and supports multiple teams. `mlflow-oidc-auth` is a community plugin with group-based permissions taken from OIDC | The minimum Airflow version is not stated clearly; nobody found running `mlflow-oidc-auth` with Keycloak on the MLflow version you will pick |
| 9 | Does MLflow serve artifacts through a proxy? | Yes: `--serve-artifacts` with `--artifacts-destination`; clients need no storage key. The proxy gives users the server's rights over every artifact the server can reach | Artifact rights depend only on MLflow's rights; check that the permission plugin also guards the artifact paths |
| 10 | Is OpenFGA worth adding? | Not needed now: see 9.4 | Revisit when the number of relationships grows |

One hardening direction for hand-written jobs, not yet verified: instead of giving jobs MinIO keys, let Spark obtain temporary keys through the catalog (credential vending), so that catalog rights decide which keys a job can get. UC 0.8 already has credential issuing for S3-compatible storage (MinIO, Ceph, Garage) in an experimental form, and the decision to issue goes through OPA like every other decision; but I have not seen anyone run this with MinIO, so I record it only as a direction to try once the small prototype works.

### 9.4 Options considered for column masking and row filtering

| Option | Pros | Cons | Verdict |
|---|---|---|---|
| Ranger + Kyuubi AuthZ | Masking, row filtering and audit ready-made | Does not distinguish catalogs; adds Ranger Admin, Solr and Postgres; cannot use UC's OPA hook; two decision points | Not chosen |
| Trino as the reading engine with the OPA plugin | The official OPA plugin has `row-filters-uri` and `column-masking-uri` | Changes users' engine; reading Delta through UC OSS not verified | Not chosen |
| OPA + OpenFGA | OpenFGA stores relationships, hierarchical inheritance, reverse queries; Lakekeeper uses this approach for Iceberg | Adds a stateful service and one more call per decision; cannot apply masks or filters; the project has 8 users, 10 roles and three levels of hierarchy | Deferred; add when relationships get more complex |
| SQL-rewriting gateway in front of Spark | Hard against users | SQL rewriting is error-prone with CTEs and subqueries; machine jobs do not pass through it | Not chosen; could be used later for hardening |
| **Spark extension asking OPA** | One decision point for UC and Spark; the input has the catalog; fewest components | Must be written and maintained for each Spark and Delta version; soft barrier against hand-written jobs | **Chosen (D6)** |

## 10. Implementation roadmap

| Phase | Work | Verifiable result |
|---|---|---|
| 0 | Tag each table with classification C0–C6, stored in one file; write T13 | Structural test runs green |
| 1 | Create buckets, access keys and MinIO policies for each machine identity; Postgres roles and RLS | T1, T3, T5, T6 |
| 2 | The `transition` function and four eyes; two different users on one case | T7, T8, T12 |
| 3 | Keycloak and OIDC sign-in for Airflow, MLflow, UC; groups by role; stand up OPA with an empty bundle and connect UC 0.8 to `decision-url` | T14 |
| 4 | Rego `aml.spark` and `opa test`; the Spark extension (section 6.6) for a few tables; lock Kyuubi configuration; answer section 9.3 | T2, T4, T15, T16, T18–T24 |
| 5 | `policy.yaml` and the generator (MinIO, OPA bundle, Keycloak, UC, Postgres); the drift-check DAG | T17; edit the real configuration by hand and the DAG reports drift |
| 6 | Central logging and a sample query for the auditor | Can answer "who read account X" |
| 7 | Mapping to Databricks: groups, ABAC through governed tags, row filters and column masks replacing OPA and the extension | The same test suite T1–T24 runs on Free Edition (T25 to T27 are about Kubernetes) |

Phases 1 and 2 give the most value for the least effort, because they enforce the two hard boundaries (sealed labels and four eyes). Phase 4 is the biggest technical risk, because the extension is hand-written code; build a small prototype before writing the generator in phase 5.

## Sources

Legal (check against the original before use; Law 14/2022/QH15 was amended in 2026, so consult the consolidated text to be sure of article numbers):
- [Law on Anti-Money Laundering 2022, full text — caselaw.vn](https://caselaw.vn/van-ban-phap-luat/411476-luat-phong-chong-rua-tien-so-14-2022-qh15-ngay-15-11-2022-cua-quoc-hoi) (Article 38 on 5-year retention, Article 40 on confidentiality and the ban on disclosing a report; this page appears to state the subject of the ban the wrong way round, so re-check against the original)
- [PwC Vietnam, what is new in the 2022 AML Law](https://www.pwc.com/vn/vn/publications/vietnam-publications/new-anti-money-laundering-law-2023.html) (STR reporting deadlines)

Tools:
- [Unity Catalog OSS, basics and access control](https://unitycatalog.io/docs/explanation/uc-basics/) (rights, limits, authentication)
- [Unity Catalog OSS, authentication configuration](https://uc-docs-beta.netlify.app/server/auth)
- [Databricks, Unity Catalog permission model](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/permissions-concepts)
- [Databricks, ABAC](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/index.md) and [GA announcement](https://www.databricks.com/blog/abac-row-filtering-and-column-masking-policies-governed-tags-and-data-classification-are-now)
- [Kyuubi, AuthZ plugin for Spark SQL](https://kyuubi.readthedocs.io/en/master/security/authorization/spark/overview.html) and [installation](https://kyuubi.readthedocs.io/en/master/security/authorization/spark/install.html)
- [Kyuubi 1.9.0 release notes](https://kyuubi.apache.org/release/1.9.0.html) (Delta Lake support)
- [Apache Ranger on Docker Hub](https://hub.docker.com/r/apache/ranger) (needs Solr and Postgres; option dropped, section 9.4)
- [Syncing users and groups from Keycloak to Ranger](https://docs.ezmeral.hpe.com/datafabric-customer-managed/80/Ranger/Syncing_the_Keycloak_User_and_Groups_for_Ranger.html)
- [MinIO, pluggable authorization](https://docs.min.io/community/minio-object-store/administration/identity-access-management/pluggable-authorization.html)
- [Airflow, Keycloak provider (changelog)](https://airflow.apache.org/docs/apache-airflow-providers-keycloak/stable/changelog.html)
- [mlflow-oidc-auth](https://pypi.org/project/mlflow-oidc-auth/) and [MLflow, SSO](https://mlflow.org/docs/3.5.1/self-hosting/security/sso)
- [MLflow, authentication and permissions](https://mlflow.org/docs/latest/self-hosting/security/basic-http-auth/)
- [Kyuubi, catalog-level permission proposal (issue 6715)](https://github.com/apache/kyuubi/issues/6715), [multi-catalog in SparkRangerAdminPlugin (PR 4055)](https://github.com/apache/kyuubi/pull/4055), [row filtering for DataSourceV2 (issue 3186)](https://github.com/apache/kyuubi/issues/3186)
- [Kyuubi 1.6.0 release notes](https://kyuubi.apache.org/release/1.6.0-incubating.html), [CVE-2026-62391](https://security.apache.org/projects/kyuubi/CVE-2026-62391.osv.json)
- [Unity Catalog OSS, core concepts](https://docs.unitycatalog.io/server/auth), [Nebari pack deploying UC OSS with Keycloak](https://github.com/nebari-dev/unity-catalog-pack), [unitycatalog-rs](https://github.com/open-lakehouse/unitycatalog-rs)
- [Ranger hardware requirements (Arenadata)](https://docs.arenadata.io/en/ADPS/current/planning/hardware_requirements.html), [Ranger Usersync](https://docs.cloudera.com/runtime/7.3.3/security-ranger-user-management/topics/security-ranger-authentication-ad-integration-usersync.html)
- [Airflow, Keycloak auth manager configuration](https://airflow.apache.org/docs/apache-airflow-providers-keycloak/stable/auth-manager/setup/config.html)
- [MLflow Tracking Server, artifact proxy](https://mlflow.org/docs/latest/ml/tracking/server)
- [Cloudera, fine-grained access control with Spark Connect, Ranger and Polaris](https://docs.cloudera.com/cloudera-data-engineering/2.0/user-access-management/topics/cde-fine-grained-access-control.html)
- [Unity Catalog 0.8.0 RC1 (issue 2453)](https://github.com/unitycatalog/unitycatalog/issues/2453), [OPA configuration in the UC server (PR 2078)](https://github.com/unitycatalog/unitycatalog/pull/2078)
- [OPA, data filtering](https://openpolicyagent.org/docs/filtering) and [column masks](https://openpolicyagent.org/docs/filtering/column-masks); [Styra, filter and mask generation API](https://docs.styra.com/enterprise-opa/reference/api-reference/partial-evaluation-api)
- [Trino, OPA plugin](https://trino.io/docs/current/security/opa-access-control.html) (row filters, column masks, batch calls)
- [OpenFGA, comparison with policy engines](https://openfga.dev/docs/learn/policy-engine) and [ABAC vs ReBAC](https://openfga.dev/docs/learn/abac-vs-rebac); [Lakekeeper, OpenFGA](https://docs.lakekeeper.io/docs/latest/authorization-openfga/) and [OPA bridge](https://docs.lakekeeper.io/docs/0.12.x/opa/)
- [Databricks, read restrictions through Iceberg REST](https://databricks.com/blog/unifying-governance-across-engines-and-catalogs-open-lakehouse), [Snowflake, Read Restrictions](https://www.snowflake.com/en/blog/engineering/apache-iceberg-read-restrictions-governance0/)
