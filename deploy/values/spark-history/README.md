# Spark History Server

Shows finished Spark jobs (stages, tasks, skew, SQL plans, executor memory) from the event logs that the jobs write to MinIO. Design,
settings and the reasoning behind them: doc 08 section 3.6; access rules: doc 06 (`svc-history`, bucket `aml-sparklogs`, tests G17 to G19).

- Chart: `deploy/helm/spark-history` (ours, one Deployment). Application: `deploy/argocd/apps/spark-history.yaml` (wave 4).
- Image: `ghcr.io/<owner>/aml-spark-history`, built from `deploy/images/spark-history` (official Spark 3.5.2 plus the S3A jars). CI builds it and
  writes the tag into `values.yaml` in this folder. It is a stop-gap until the shared Spark image of doc 08 s3.5 exists.
- Needs, before it can start: the bucket `aml-sparklogs`, the user `svc-history` and the marker `aml-sparklogs/events/.keep` (all created by the `minio`
  Application), and the key of `svc-history` in the Secret `minio-users` (`deploy/scripts/create-secrets.sh` adds it without touching the other keys).

## Open the UI

There is no Ingress and no Service yet. The server listens on the pod's loopback only (`SPARK_LOCAL_IP=127.0.0.1`), because it has no login of its own
and doc 08 s3.6 puts a Keycloak login proxy in front of it; Keycloak is not in the cluster yet. Until then:

```bash
kubectl -n aml port-forward deploy/spark-history 18080:18080     # then open http://localhost:18080
```

`kubectl port-forward` connects through the pod's loopback, so it works; another pod cannot reach the port (test G19).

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

To stop it, add `replicaCount: 0` to `values.yaml` in this folder and merge; Argo CD reverts a `kubectl scale`. The logs stay in MinIO.

## What is not built yet

- The login proxy (`oauth2-proxy` with Keycloak), the Service and the Ingress `spark-history.aml.localhost`: they wait for Keycloak.
- The `SparkApplication` template that makes every job write an event log (doc 08 s3.6 lists its settings): no Spark job runs in this cluster yet.
  Until then the folder only holds what a test job writes.
