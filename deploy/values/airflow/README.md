# Airflow

Orchestrates the DAGs of `dags/` (doc 08 section 3.1). https://airflow.aml.localhost , sign in through Keycloak (realm `aml`).
Chart: the official `apache-airflow/airflow` 1.22.0 (Airflow 3.2.2), stored in Git inside the wrapper chart `deploy/helm/airflow`, Application `deploy/argocd/apps/airflow.yaml` (project `aml`, namespace `aml`, wave 6).

| Part | What |
|---|---|
| Executor | `KubernetesExecutor`: one pod per task; no Redis, no Celery |
| Image | `deploy/images/airflow`: official image + `apache-airflow-providers-keycloak` 0.14.0, built by the workflow `airflow-image` |
| DAGs | git-sync from `dags/` on `main` (public repository). The workflow `dags` checks that every DAG imports before a merge |
| Metadata | database `airflow` in the platform PostgreSQL |
| Logs | PVC `airflow-logs` (task pods are deleted when they end) |
| Spark | `SparkKubernetesOperator` submits a `SparkApplication` to the Spark Operator; the base spec is `dags/aml_common/spark_app.py` |
| Secrets | `airflow-metadata`, `airflow-fernet-key`, `airflow-api-secret-key`, `airflow-jwt`, `airflow-keycloak` (`deploy/helm/platform-secrets`) |

## Why the chart is in Git

The index of `airflow.apache.org` points to the chart file on `archive.apache.org`, which pods of this cluster cannot connect to (the host can), so Argo CD timed out after 90 s.
`deploy/helm/airflow/charts/airflow-1.22.0.tgz` is that file, unchanged; SHA-256 `1f7d1dfe3d58e2c54899950aba907a43625a18c8b6fb3c54760c21592129a5b6`, checked against the index.
**To bump:** `helm pull airflow --repo https://airflow.apache.org --version <new> -d deploy/helm/airflow/charts`, delete the old file, change `Chart.yaml`, and regenerate `upstream-values.yaml`
with `helm show values` (CI does not check that file for a chart in Git).

## After the first sync (once)

The PostSync Job `airflow-bootstrap` of the wrapper chart (`deploy/helm/airflow/files/bootstrap.py`) runs after every sync, idempotently. It creates the authorization entities of the Keycloak client `airflow` (`create-all` of the provider), sets its decision strategy to AFFIRMATIVE, gives the groups their Airflow roles, makes the client `airflow-disk-guard` with its one permission (Pool: GET, LIST, PUT), creates the pool `spark` (1 slot) only when it is missing (the disk guard may have set it to 0), and lets the role `monitoring` SELECT `dag` and `dag_run`. It reads the Keycloak admin login and the secret of the disk guard through the API: `deploy/helm/platform-secrets` gives its ServiceAccount `get` on those two Secrets only (`readers`).

| Group of realm `aml` | Airflow role |
|---|---|
| `grp_admin` | Admin |
| `grp_analyst`, `grp_auditor` | Viewer |
| others | none |

The script also sets the resource server of the client to `AFFIRMATIVE`: the default `UNANIMOUS` refuses even an Admin on a Dag, because the permission of the role `User` also applies to Dags and does not grant to Admin.

This mapping is our choice: doc 06 does not give a matrix for Airflow. On a cluster where the realm is already imported, create the client `airflow` by hand first (`../keycloak/README.md`), and the database `airflow`.

## Identities (doc 08 section 3.2)

Each DAG runs as one machine identity: its task pods (`executor_config` with `service_account_name`) and its Spark pods use the ServiceAccount `svc-X`, and the pods read only the MinIO key `X`.

- `svc-X` may create `SparkApplication`s (Role `spark-submit`, chart `job-identities`). The admission policy `spark-identity` allows it only jobs that run as `svc-X`; `minio-secrets` allows a pod only its own key.
- **The Airflow scheduler chooses the account of a task pod from the DAG code.** Whoever can change `dags/` on `main` can run as any identity: protect that branch (doc 06 section 6.2).
- A new DAG copies `dags/spark_smoke.py`: set `IDENTITY`, build the job with `spark_application(...)`, use the pool `spark`.

## Tables (`schema_apply`)

The DAG `schema_apply` (daily, or by hand) creates in Unity Catalog the tables of `contracts/` that do not exist: see `contracts/README.md`. It runs as `svc-schema`, which can create tables and nothing else.
New DAGs are paused when they first appear: unpause it once.

## Not done yet

- No DAG of doc 08 section 3.1 exists (`aml_daily`, ...): there is no pipeline code in the repository. `spark_smoke` (SparkPi, run by hand) proves the path.
- The Spark image of the jobs (`deploy/images/spark`) has Delta, S3A and the patched UC connector, not yet the OPA extension, the DataHub plugin or GX. A job that uses Unity Catalog by name passes `catalogs=("aml_ibm",)` to `spark_application`: the driver then signs in as its identity (Secret `uc-clients`), and no token appears in the job.
- No alert on failure, and no link to the History Server in it (doc 08 section 3.6).
- git-sync needs the internet when a pod starts: offline, DAGs are not loaded and task pods do not start.
