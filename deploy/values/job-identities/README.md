# Job identities

One Kubernetes ServiceAccount for each machine identity that runs jobs, as doc 08 section 3.2 says: "each DAG runs under its own k8s service account,
mapped to a machine identity". Chart `deploy/helm/job-identities` (ours), Application `deploy/argocd/apps/job-identities.yaml` (project `aml`, namespace `aml`, wave 4).
The list of identities is in the chart's `values.yaml`; this folder has no overrides.

| ServiceAccount | Runs (doc 06 s2.2) | Its MinIO key (Secret `minio-users`) |
|---|---|---|
| `svc-pipeline` | Source ingestion, label separation, bronze to silver to features | `svc-pipeline` |
| `svc-detect` | UC1, UC3 and UC4 detection | `svc-detect` |
| `svc-screen` | UC2 screening | `svc-screen` |
| `svc-case` | UC5 case grouping and ranking | `svc-case` |
| `svc-eval` | UC6 effectiveness measurement and evaluation of the models | `svc-eval` |
| `svc-mlops` | Training sets, training, the automatic gate, model monitoring | `svc-mlops` |
| `svc-schema` | Registers the tables of the data contracts (a Python task, not Spark; no driver role) | `svc-schema` (first commit of a Delta log only) |
| `svc-history` | Reads the Spark event logs (the Spark History Server, not a job; no driver role) | `svc-history` |

The account has the same name as the identity, which is also its user name in MinIO, Postgres, UC and Keycloak (doc 06 s2.2). Each carries the label
`aml.dev/machine-identity` and the annotation `aml.dev/runs`. Each is bound to the role `spark-driver`, which lets a driver create, read, change and delete
pods, services, ConfigMaps and PersistentVolumeClaims in the namespace `aml`. It is meant for its own executors, but the role covers all of them (see below). No access to Secrets through the API.

Use it in a SparkApplication as `spec.driver.serviceAccount: svc-detect`, together with that identity's key:
`envSecretKeyRefs: { AWS_SECRET_ACCESS_KEY: { name: minio-users, key: svc-detect } }` (example in `../spark-operator/README.md`). Executors run under the driver's account.

## What this does and does not enforce

- **Done:** every job can run under its own account, and the shared account `spark-operator-spark` no longer exists, so no job runs under a shared one.
- **Enforced: the link between an account and its MinIO key.** The admission policy `minio-secrets` (`deploy/k8s/admission-policies`, Application `admission-policies`, wave 6)
  refuses, in the namespace `aml`, a pod that uses the MinIO key of another identity: a pod under `svc-X` may read from `minio-users` only the key `X`, through `env.valueFrom.secretKeyRef`;
  `envFrom` or a volume of the whole Secret, and any other account (including `default`), are refused. `minio-root` is for the MinIO pods (`minio-sa`) only.
  The Spark Operator then fails to create the driver pod (the SparkApplication ends in `FAILED`/`SUBMISSION_FAILED`). Doc 06 test T25. Whoever can change or delete the policy
  (cluster admin, project `platform`) can still bypass it.
- **Enforced: a job makes pods only as itself.** A driver may create pods, so its code could start one under another identity with the key of that identity. The admission
  policy `job-pods` refuses, for a request of `svc-X`, a pod (new or changed) under any other account. Doc 06 test T27.
- **The client secret in `uc-clients`** (used by Spark jobs to sign in to Unity Catalog) follows the same rule as the MinIO key: key `X` only for `svc-X`, never the whole Secret.
- **The role is wide inside `aml`.** Kubernetes cannot say "only the pods of this job", so a driver can delete any pod of the namespace, including MinIO. That is how Spark on Kubernetes works.
  It can also change the ConfigMaps and Services of the other applications, and mount their volumes (or a folder of the node) in a pod of its own. So `job-pods` closes the direct
  way to another identity, not every way: a ConfigMap may hold a script or a setting that a pod of another account runs.
  A separate namespace for jobs would remove it; it is not done.
- **`svc-metadata`** runs the DAG `metadata_sync` (30 Dec 2026): no driver role, its own key in `minio-users` and `uc-clients`, and the system key of DataHub.
- **No account for** the other MinIO accounts: doc 08 s3.2 lists six. `svc-history` exists only because the policy needs the History Server to run under its own account.
