# Spark Operator

The Kubeflow Spark Operator (doc 08 section 3.2): Airflow, or `kubectl`, creates a `SparkApplication`, and the operator runs `spark-submit` to start the driver
pod, which then starts its own executors. Chart `spark-operator/spark-operator` **2.2.1** (operator 2.2.1), repo `https://kubeflow.github.io/spark-operator`.
`values.yaml` holds only our overrides, under the key `spark-operator:` (the name of the upstream chart inside the wrapper chart `deploy/helm/spark-operator`);
`upstream-values.yaml` is the untouched `helm show values spark-operator/spark-operator --version 2.2.1` (not nested, and not checked by CI, as for Airflow).
Application: `deploy/argocd/apps/spark-operator.yaml` (project `platform`, namespace `spark-operator`, wave 3).

## Why the chart is in Git

On 17 Dec 2026 `helm template` of the CI (Helm 3.20) refused the chart: `downloaded content digest mismatched`. The index of the repository
(`https://kubeflow.github.io/spark-operator/index.yaml`, entry 2.2.1, created 27 Jun 2025) says sha256 `cf223b6c7729bd5a6272253c9cf5d212a8656a270fe9a8764b10f34f0f8de690`,
but the file that its URL serves (the GitHub release asset `v2.2.1/spark-operator-2.2.1.tgz`) has sha256
`1c47c850c8d6ecc7eda4ede03e7932aa59f23fa6d186a10da3c8359df3671cf1`: upstream replaced the file of a published version and did not update the index.
What was checked before trusting the new file: rendered with our values (`helm template --include-crds`) it gives the same 21 objects as the ones running in the cluster
(`kubectl diff` found no difference, CRDs, RBAC and webhooks included). The old file could not be compared byte by byte (it is no longer served).

So `deploy/helm/spark-operator/charts/spark-operator-2.2.1.tgz` is the new file, unchanged, and Argo CD reads the chart from Git (Application `spark-operator`,
path `deploy/helm/spark-operator`, same release name `spark-operator`, so no object is renamed). A change of the file now shows in a pull request.

**To bump:** `helm pull spark-operator --repo https://kubeflow.github.io/spark-operator --version <new> -d deploy/helm/spark-operator/charts`, delete the old file, change the
version in `deploy/helm/spark-operator/Chart.yaml`, regenerate `upstream-values.yaml` with `helm show values`, and compare `helm template` with the cluster (`kubectl diff`) before merging.

## Why 2.2.1, and not the latest

The operator runs `spark-submit` from **its own image**, so the Spark version inside the operator image is the one that builds the driver pod. The project's
version matrix (checked against the `Dockerfile` of each tag) says which line carries which Spark:

| Operator | Spark in the operator image |
|---|---|
| 2.0.x | 3.5.2 |
| 2.1.x | 3.5.3 |
| **2.2.x** (2.2.1, June 2025) | **3.5.5** |
| 2.3.x, 2.4.x | 4.0.0 |
| 2.5.0 to 2.5.2 | 4.0.1 to 4.0.4 |
| 2.6.x (2.6.0, Nov 2026) | 4.2.1 |

Doc 08 s3.5 settled on Spark 3.5.2 for the jobs, so the operator is the last line whose `spark-submit` is also 3.5. A newer operator would submit 3.5 jobs with a 4.x
client; that may work, but the project does not promise it. The price is that 2.2.1 gets no fixes: move to 2.6 together with the jobs when the platform moves to Spark 4.

## What it creates

- Namespace `spark-operator`: a controller and a webhook Deployment (one replica each), and their ServiceAccounts, Roles and ClusterRoles.
- In the job namespace `aml`: the Roles that let the operator manage SparkApplications there. It does **not** create an account for the drivers: each job uses the ServiceAccount of its machine identity (`deploy/values/job-identities/README.md`).
- Cluster-wide: the CRDs `SparkApplication`, `ScheduledSparkApplication` and `SparkConnect`, and a mutating and a validating webhook.

`spark.jobNamespaces` limits the operator to `aml`: a SparkApplication in another namespace is ignored. The project `platform` may write into `aml` for this reason
(`deploy/argocd/bootstrap/project.yaml`); the project `aml` still cannot write into `platform`.

## Things to know

- **The webhook fails closed.** `webhook.failurePolicy` is `Fail`: if the webhook pod is down, a driver or executor pod in `aml` cannot be created, and a job fails
  at start. That is safer than running a pod without the settings the webhook adds (volumes, environment).
- **`caBundle` differences are ignored in Argo CD.** The operator makes its own certificate and writes it into the webhook configurations after it starts; the Application
  has `ignoreDifferences` for exactly that field.
- **A job needs its own MinIO key.** A driver gets the key of its machine identity from a Secret through `envSecretKeyRefs`, and the S3A settings and the event log settings
  of doc 08 s3.6 through `sparkConf`. The driver runs under the ServiceAccount of the same identity (`serviceAccount: svc-pipeline` for the key of `svc-pipeline`).
- **Job image.** `spec.image` of a SparkApplication names the image of the driver and the executors. The image of the History Server (`ghcr.io/<owner>/aml-spark-history`) is Spark 3.5.2 with
  the S3A jars, so it can stand in until the shared Spark image exists.

## Smoke test

A SparkPi job that writes an event log, with the identity `svc-pipeline`:

```yaml
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata: { name: sparkpi-smoke, namespace: aml }
spec:
  type: Scala
  mode: cluster
  sparkVersion: 3.5.2
  image: ghcr.io/hungvu110/aml-spark-history:<tag from deploy/values/spark-history/values.yaml>
  mainClass: org.apache.spark.examples.SparkPi
  mainApplicationFile: local:///opt/spark/examples/jars/spark-examples_2.12-3.5.2.jar
  arguments: ["300"]
  restartPolicy: { type: Never }
  sparkConf:
    spark.eventLog.enabled: "true"
    spark.eventLog.dir: s3a://aml-sparklogs/events
    spark.eventLog.rolling.enabled: "true"
    spark.eventLog.compress: "true"
    spark.hadoop.fs.s3a.endpoint: http://minio.aml.svc:9000
    spark.hadoop.fs.s3a.path.style.access: "true"
    spark.hadoop.fs.s3a.connection.ssl.enabled: "false"
    spark.hadoop.fs.s3a.aws.credentials.provider: com.amazonaws.auth.EnvironmentVariableCredentialsProvider
  driver:
    cores: 1
    memory: 512m
    serviceAccount: svc-pipeline
    env: [{ name: AWS_ACCESS_KEY_ID, value: svc-pipeline }]
    envSecretKeyRefs: { AWS_SECRET_ACCESS_KEY: { name: minio-users, key: svc-pipeline } }
  executor: { instances: 1, cores: 1, memory: 512m }
```
