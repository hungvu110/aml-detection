# Airflow

Orchestrates the DAGs of `dags/` (doc 08 section 3.1). https://airflow.aml.localhost , sign in through Keycloak (realm `aml`).
Chart: the official `apache-airflow/airflow` 1.22.0 (Airflow 3.2.2), Application `deploy/argocd/apps/airflow.yaml` (project `aml`, namespace `aml`, wave 6).

| Part | What |
|---|---|
| Executor | `KubernetesExecutor`: one pod per task; no Redis, no Celery |
| Image | `deploy/images/airflow`: official image + `apache-airflow-providers-keycloak` 0.14.0, built by the workflow `airflow-image` |
| DAGs | git-sync from `dags/` on `main` (public repository). The workflow `dags` checks that every DAG imports before a merge |
| Metadata | database `airflow` in the platform PostgreSQL |
| Logs | PVC `airflow-logs` (task pods are deleted when they end) |
| Spark | `SparkKubernetesOperator` submits a `SparkApplication` to the Spark Operator; the base spec is `dags/aml_common/spark_app.py` |
| Secrets | `airflow-metadata`, `airflow-fernet-key`, `airflow-api-secret-key`, `airflow-jwt`, `airflow-keycloak` (`deploy/scripts/create-secrets.sh`) |

## After the first sync (once)

`deploy/scripts/airflow-bootstrap.sh` creates the authorization entities of the Keycloak client `airflow`, gives the groups their Airflow roles and creates the pool `spark` (1 slot).

| Group of realm `aml` | Airflow role |
|---|---|
| `grp_admin` | Admin |
| `grp_analyst`, `grp_auditor` | Viewer |
| others | none |

This mapping is our choice: doc 06 does not give a matrix for Airflow. On a cluster where the realm is already imported, create the client `airflow` by hand first (`../keycloak/README.md`), and the database `airflow`.

## Identities (doc 08 section 3.2)

Each DAG runs as one machine identity: its task pods (`executor_config` with `service_account_name`) and its Spark pods use the ServiceAccount `svc-X`, and the pods read only the MinIO key `X`.

- `svc-X` may create `SparkApplication`s (Role `spark-submit`, chart `job-identities`). The admission policy `spark-identity` allows it only jobs that run as `svc-X`; `minio-secrets` allows a pod only its own key.
- **The Airflow scheduler chooses the account of a task pod from the DAG code.** Whoever can change `dags/` on `main` can run as any identity: protect that branch (doc 06 section 6.2).
- A new DAG copies `dags/spark_smoke.py`: set `IDENTITY`, build the job with `spark_application(...)`, use the pool `spark`.

## Not done yet

- No DAG of doc 08 section 3.1 exists (`aml_daily`, ...): there is no pipeline code in the repository. `spark_smoke` (SparkPi, run by hand) proves the path.
- The shared Spark image of doc 08 section 3.2 (Delta, UC connector, OPA extension, GX) does not exist: jobs use the History Server image (`AML_SPARK_IMAGE` in `values.yaml`), which is plain Spark 3.5.2 with S3A.
- No alert on failure, and no link to the History Server in it (doc 08 section 3.6).
- git-sync needs the internet when a pod starts: offline, DAGs are not loaded and task pods do not start.
