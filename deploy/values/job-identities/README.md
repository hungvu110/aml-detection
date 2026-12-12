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

The account has the same name as the identity, which is also its user name in MinIO, Postgres, UC and Keycloak (doc 06 s2.2). Each carries the label
`aml.dev/machine-identity` and the annotation `aml.dev/runs`. Each is bound to the role `spark-driver`, which lets a driver create, read and delete the
pods, services, ConfigMaps and PersistentVolumeClaims of its own executors in the namespace `aml`; nothing else, and no access to Secrets through the API.

Use it in a SparkApplication as `spec.driver.serviceAccount: svc-detect`, together with that identity's key:
`envSecretKeyRefs: { AWS_SECRET_ACCESS_KEY: { name: minio-users, key: svc-detect } }` (example in `../spark-operator/README.md`). Executors run under the driver's account.

## What this does and does not enforce

- **Done:** every job can run under its own account, and the shared account `spark-operator-spark` no longer exists, so no job runs under a shared one.
- **Not enforced yet: the link between an account and its MinIO key.** Doc 08 says the keys are "bound to that identity". Kubernetes lets any pod of the namespace read any key
  of `minio-users` through `secretKeyRef`, whatever its account is, so a job spec could still name another identity's key. The bound is by convention until an admission policy
  (a `ValidatingAdmissionPolicy`, available on this cluster, v1.34) refuses a pod whose account `svc-X` references a key other than `X`. Doc 06 test T1 (a detection identity reading labels) is
  held by the MinIO policy of the key, not by Kubernetes.
- **The role is wide inside `aml`.** Kubernetes cannot say "only the pods of this job", so a driver can delete any pod of the namespace, including MinIO. That is how Spark on Kubernetes works.
  A separate namespace for jobs would remove it; it is not done.
- **No account yet for** `svc-metadata` (the `metadata_sync` DAG), `svc-history` (the History Server uses the default account) and the other MinIO accounts: doc 08 s3.2 lists six.
