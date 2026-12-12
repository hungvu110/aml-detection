# Spark History Server

Shows finished Spark jobs (stages, tasks, skew, SQL plans, executor memory) from the event logs that the jobs write to MinIO. Design,
settings and the reasoning behind them: doc 08 section 3.6; access rules: doc 06 (`svc-history`, bucket `aml-sparklogs`, tests G17 to G19).

- Chart: `deploy/helm/spark-history` (ours, one Deployment). Application: `deploy/argocd/apps/spark-history.yaml` (wave 4).
- Image: `ghcr.io/<owner>/aml-spark-history`, built from `deploy/images/spark-history` (official Spark 3.5.2 plus the S3A jars). CI builds it and
  writes the tag into `values.yaml` in this folder. It is a stop-gap until the shared Spark image of doc 08 s3.5 exists.
- Needs, before it can start: the bucket `aml-sparklogs`, the user `svc-history` and the marker `aml-sparklogs/events/.keep` (all created by the `minio`
  Application), and the key of `svc-history` in the Secret `minio-users` (`deploy/scripts/create-secrets.sh` adds it without touching the other keys).

## Open the UI

**https://spark-history.aml.localhost**. The browser is sent to the Keycloak login (realm `aml`, see `../keycloak/README.md`); only the groups `grp_analyst`
(`analyst1`, `analyst2`) and `grp_admin` (`admin1`, `admin2`) get in, and the other five users get a 403. Trust the AML CA first (`../minio/README.md`, section HTTPS).

How it is put together:

- The pod has two containers. The History Server listens on `127.0.0.1:18080` only (`SPARK_LOCAL_IP`), so nothing else in the cluster can reach it. `oauth2-proxy`
  listens on 4180, and the Service and the Ingress point at it. The chart refuses an Ingress without the proxy.
- The browser is sent to Keycloak at its public address. A pod cannot reach `*.localhost` (inside a pod it is the pod's own loopback), so the proxy does not use
  OIDC discovery: it fetches the token and the keys from `http://keycloak.platform.svc:8080/realms/aml`, and only compares the issuer with the public name in the token.
- `spark.ui.proxyRedirectUri` is set to the public address, so the redirects of the Spark UI point at `https://spark-history.aml.localhost` and not at the loopback.
- `kubectl -n aml port-forward deploy/spark-history 18080:18080` still reaches the server directly, without a login. It is for debugging and needs access to the cluster.

## Settings

| Setting | Value | Why |
|---|---|---|
| `spark.history.fs.logDirectory` | `s3a://aml-sparklogs/events` | The folder the jobs write to (`eventLogDir` in the chart) |
| `spark.history.fs.update.interval` | `60s` | The default of 10 s lists the bucket too often |
| `spark.history.store.path` | `/var/lib/spark-history` (`emptyDir`) | Parsed applications on disk, not in the heap |
| `spark.history.fs.cleaner.enabled` | `false` | Read-only; MinIO deletes logs after 14 days (rule on `events/eventlog_v2_*`) |
| `SPARK_DAEMON_MEMORY` | `512m` | Pod limit 768 Mi |
| `SPARK_LOCAL_IP` | `127.0.0.1` | Loopback only; probes therefore run inside the container |
| S3A | endpoint `http://minio.aml.svc:9000`, path-style, no SSL, key from the environment | Same as every job; the key is never a Spark property |
| `spark.ui.proxyRedirectUri` | `https://spark-history.aml.localhost` | Redirects of the UI use the public address |
| Proxy | `oauth2-proxy` v7.15.6, groups `grp_analyst` and `grp_admin`, PKCE, secure cookie | Doc 06 s6.3; secrets in `spark-history-oidc` (copied from `platform`) and `oauth2-proxy-cookie` |

To stop it, add `replicaCount: 0` to `values.yaml` in this folder and merge; Argo CD reverts a `kubectl scale`. The logs stay in MinIO.

## What is not built yet

- The `SparkApplication` template that Airflow fills for every job, with the event log settings of doc 08 s3.6. The Spark Operator is deployed (`../spark-operator/README.md`) and a test
  SparkApplication with those settings wrote a log that this server showed; the template itself is not written yet.
