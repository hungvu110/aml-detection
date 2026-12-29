# Monitoring and alerting plan: Prometheus, Grafana, Alertmanager

Written on 21 Dec 2026. **This is a plan: nothing in it is built yet.** Facts about the repository and the cluster were read on 20 and 21 Dec 2026. Where a metric name or a chart option was **not** checked against the running system, the text says so (column "Check" = `C`), and phases 1 and 3 have a step that confirms it before a rule depends on it.

The Telegram side (bot, chat, secret, routing, test, troubleshooting) is in document 13. Backups are **out of scope** for now (owner's decision, 21 Dec 2026).

## 1. Why: what the last two days would have shown

Everything below went wrong on this cluster on 20 and 21 Dec 2026 and nobody was told. The times are rough.

| # | What happened | Time lost | The alert that would have caught it |
|---|---|---|---|
| 1 | The disk of the Docker VM fell under 15% free. The kubelet **evicted about 940 pods** (Keycloak, Postgres, Unity Catalog, Spark drivers, Airflow workers); 58 transaction days failed | about 8 h | A01, A02, W01, W02 |
| 2 | The Airflow scheduler **crash-looped** (a task left `running` in the database while its pod was dead). Airflow scheduled nothing | about 2 h | A04 |
| 3 | A task whose pod was dead kept the **only slot of the pool `spark`**; every DAG stood still | about 1 h | A06 |
| 4 | Keycloak was not ready after a restart, so a job could not get its token and failed | 1 day | A09, A05 |
| 5 | The quality gate closed on all 565 rows of `laundering_pattern` (a wrong join) | 1 run | A05 (the failed task) |
| 6 | After a failed day a DAG stops without a sound | repeated | A05, A10 |
| 7 | The laptop disk (`/`) was at 96%; `Docker.raw` still grows | risk | A03, W03 |

Goal: **know within 5 minutes** when the platform is down, a pipeline stopped or a disk is about to fill, and **see on one screen** how far each DAG has come.

## 2. Scope

In scope: metrics of Kubernetes, the VM and the laptop disk, Airflow, Spark jobs, MinIO, Keycloak, Postgres, Unity Catalog, OPA, Argo CD; Prometheus, Alertmanager, Grafana; the alert rules; Telegram as the only channel; runbook lines for each alert.

Not in scope now: backup of data (owner), log aggregation (Loki; the Spark History Server already keeps job logs), tracing, high availability (one node, one replica of each), DataHub/OpenLineage monitoring, the monitoring of **model** quality (document 07).

**Known limit:** when Docker Desktop or the laptop is off, Prometheus is off and **nothing alerts**. That is by design (document 08, section 9: no commitment while the laptop is off). Right after a start many things restart; the `for` times in section 7 keep that from paging.

## 3. Architecture

```
laptop (host)                      Docker Desktop VM  /  Kubernetes node (14 CPU, 23.4 GiB)
  node_exporter (phase 4)  ─┐         namespace monitoring
  Docker.raw size (textfile)│           Prometheus ──scrape──> kube-state-metrics, node-exporter, kubelet/cAdvisor
                            │              │                    Airflow statsd-exporter, MinIO, Spark operator,
                            └──scrape──────┤                    Argo CD, OPA, Keycloak, pipeline exporter
                                           │
                                           ├── rules (PrometheusRule) ──> Alertmanager ──> Telegram (doc 13)
                                           └── Grafana (dashboards from ConfigMaps in Git)
```

| Decision | Choice | Why |
|---|---|---|
| Distribution | Helm chart `kube-prometheus-stack` from `https://prometheus-community.github.io/helm-charts`, version pinned after reading its changelog | The chart bundles the operator, the node and state exporters, Grafana and the stock Kubernetes rules (document 08 already names it) |
| Namespace | New `monitoring` | The `aml` namespace is bound by the admission policy for MinIO secrets and by the AML Argo project |
| Argo CD project | `platform` | The chart ships CRDs and ClusterRoles; the `aml` project has no cluster-scoped rights (`deploy/argocd/bootstrap/project.yaml`). Add the chart repository to `sourceRepos` and `monitoring` to `destinations` (that file is applied by hand, see `deploy/argocd/README.md`) |
| Argo CD sync | `ServerSideApply=true` | The CRDs of the operator are too large for a client-side apply |
| Where things live in Git | `deploy/argocd/apps/monitoring.yaml`, `deploy/values/monitoring/values.yaml`, `deploy/k8s/monitoring/` (rules, dashboards, ServiceMonitors) | Same layout as the other applications |
| Access | Grafana at `https://grafana.platform.localhost` through Traefik (the wildcard certificate `aml-local-tls`), with the admin password from a Secret until the Keycloak login of phase 3; Prometheus and Alertmanager only through `kubectl port-forward` | Fewer open doors; the host follows the rule of the other platform services (`argocd.platform.localhost`) |
| Secrets | Grafana admin password and the Telegram token live in Kubernetes Secrets only; the repository is public | Owner's rule |

## 4. Resource budget

The node has 23.4 GiB. (Written when a Spark job had 2 executors; with 1, since 28 Dec 2026, it requests 7.0 GiB: document 08, section 10.) A Spark job requests about 11.2 GiB, the platform about 6.7 GiB, so about 5.7 GiB is free while a job runs (document 08 section 10 and the notes of 20 Dec). The stack must fit in about 1.5 GiB and **must not raise the slots of the pool `spark`**.

| Pod | Request / limit (memory) | Note |
|---|---|---|
| Prometheus | 512 Mi / 1 Gi | `retention: 7d`, `retentionSize: 2GB`, scrape interval 30 s, one replica |
| Grafana, with the dashboards sidecar | 352 Mi / 576 Mi (Grafana 256/384, sidecar 96/192) | provisioned from ConfigMaps; no persistent volume. 64 Mi was OOMKilled for the sidecar on the first sync. Since 28 Dec 2026 the unused data source plugins and the sidecar of the data sources are off (`deploy/values/monitoring/README.md`) |
| Alertmanager | 32 Mi / 64 Mi | |
| Operator | 64 Mi / 128 Mi | |
| kube-state-metrics | 64 Mi / 128 Mi | |
| node-exporter | 16 Mi / 64 Mi | one pod (one node) |
| Pipeline exporter (phase 3) | 32 Mi / 64 Mi | |
| **Total** | **about 1.1 GiB requested, 2.0 GiB limits** | **Estimate, not measured**; measure after phase 1 and adjust |

**Disk:** the VM disk is the scarce resource (20 and 21 Dec). Prometheus gets a 3 GiB volume with a 2 GB size cap, so it cannot grow. The alert on the VM disk (A02) is the first rule written.

## 5. What to scrape

`C` = the metric names or the chart option are not yet checked against the real system. Phases 1 and 3 start by opening each `/metrics` and fixing the rule text.

| Source | How | Status today | Check |
|---|---|---|---|
| Kubernetes objects (pods, deployments, statefulsets, node conditions) | kube-state-metrics (in the chart) | new | none: standard names |
| Node: disk, memory, CPU | node-exporter (in the chart) inside the VM. The VM disk is `/dev/vda1`, mounted at `/var/lib`, `/var/lib/docker` and `/var/lib/kubelet` | new | `C`: label values of `mountpoint` and `device` |
| Containers: memory, restarts | kubelet / cAdvisor (in the chart) | new | none |
| Airflow: scheduler heartbeat, task failures, pool slots, DAG run durations | chart option `statsd.enabled: true` (the exporter `statsd-exporter`, port 9102); **today it is `false`** in `deploy/values/airflow/values.yaml` | off | `C`: names depend on the exporter mapping the chart ships |
| Spark jobs | kube-state-metrics on the driver pods (names end in `-driver`, labels `spark-role`) and the Spark Operator metrics (chart `spark-operator`, value to enable them) | partly | `C` for the operator |
| MinIO: drives and nodes offline, free capacity | the MinIO chart `metrics.serviceMonitor`; the cluster endpoint needs `MINIO_PROMETHEUS_AUTH_TYPE=public` or a bearer token | off | `C`: names changed between MinIO releases |
| Argo CD: application health and sync | chart option `controller.metrics.enabled` and its ServiceMonitor | off | `C` |
| OPA: decision latency and refused calls | OPA serves `/metrics` on the diagnostic port | on since 22 Dec 2026 (policy change in `authz.rego`) | `C` |
| Keycloak | `KC_METRICS_ENABLED=true`; metrics on the management port (9000 in Keycloak 26) | off | `C` |
| Postgres | `postgres-exporter` (built 22 Dec 2026; role `monitoring` with `pg_monitor`, made by the Postgres chart's provisioner, `provision` in `deploy/values/postgres/values.yaml`) | `pg_up`, `pg_stat_activity_count`, `pg_database_size_bytes`, locks, deadlocks | `C` |
| Unity Catalog server | no metrics endpoint known; availability from kube-state-metrics and a readiness probe | none | `C` |
| DAG progress ("days done", "days behind") | **pipeline exporter**: a small Python service that reads the Airflow REST API and exports `aml_dag_*` (section 6.4) | new code | design in 6.4 |
| Laptop disk and `Docker.raw` | `node_exporter` installed on the host (needs `sudo`) with a textfile for the size of `Docker.raw`; Prometheus scrapes it through the host address of the VM | new | `C`: the address |

### 5.1 State on 22 Dec 2026 (endpoints opened, names read)

| Application | How it is scraped | Metric names | Left out, and why |
|---|---|---|---|
| Spark Operator | PodMonitor on the port `metrics` (8080); no change to the application | `spark_application_count`, `_running_count`, `_submit_count`, `_success_count`, `_failure_count`, `_success_execution_time_seconds`, `_start_latency_seconds_histogram` (the counters carry only `app_type`: they do not say which job) | |
| MinIO | ServiceMonitor with a Bearer token signed with the root key (Secret `minio-metrics-token`, valid 365 days, made by hand), the endpoints `/cluster` and `/bucket`; no restart | `minio_cluster_health_status`, `minio_cluster_drive_online_total` / `offline_total`, `minio_cluster_nodes_online_total` / `offline_total`, `minio_cluster_capacity_usable_*`, `minio_cluster_usage_*`, `minio_s3_requests_*`, `minio_s3_traffic_*`, `minio_bucket_usage_*` | |
| Argo CD | PodMonitor on the ports `metrics` of the controller (8082), the server (8083) and the repo server (8084) | `argocd_app_info` (labels `name`, `health_status`, `sync_status`), `argocd_app_sync_total`, `argocd_git_request_*` | |
| Traefik | PodMonitor on the port `metrics` (9100), already open | `traefik_service_requests_total` (labels `service`, `code`), `traefik_service_request_duration_seconds_*`, `traefik_open_connections` | |
| Airflow | statsd-exporter, turned on by `statsd.enabled` on 22 Dec 2026 (the scheduler, api-server, dag-processor and triggerer restarted with the DAGs paused) | 92 names at once, 61 more after the first tasks ran: `airflow_scheduler_heartbeat`, `airflow_dag_processor_heartbeat`, `airflow_pool_open_slots{pool}` (and `_running_slots_spark`, `_queued_slots_spark`), `airflow_task_duration{dag_id,task_id}`, `airflow_operator_successes{operator}`, `airflow_scheduler_orphaned_tasks_*`, `airflow_dag_processing_import_errors`. The counters `airflow_ti_failures` and `airflow_operator_failures` appear after the first failure | the days done and the days left (needs the pipeline exporter) |
| OPA | PodMonitor `opa`, port `diag` (8282) | `authz.rego` allows `GET /metrics` (approved by the owner; the grant gives no write path and no policy data) | request counts and latency by handler and code (`http_request_duration_seconds`), Go runtime |
| Keycloak | none | | `metrics-enabled` is a build option of the image: a restart under load is what broke the jobs before (R5); availability comes from kube-state-metrics |
| Postgres | `postgres-exporter` | `monitoring` role (`pg_monitor`) | built 22 Dec 2026: connections, idle transactions, sizes, deadlocks |
| Unity Catalog | none | | the server has no metrics endpoint; availability comes from kube-state-metrics |

## 6. Metrics, in order of importance

The order is the order in which they are worth building. A metric is **P1** if its loss costs hours of work, **P2** if it prevents a P1 event or explains one, **P3** if it only helps tuning.

### 6.1 P1: the platform and its disks

| Metric | Meaning | Why it matters here |
|---|---|---|
| `node_filesystem_avail_bytes`, `node_filesystem_size_bytes` for `/dev/vda1` | Free space of the VM disk | The kubelet evicts pods under **15%** free (`imagefs.available`); that was incident 1 |
| `kube_node_status_condition{condition="DiskPressure"}` | The kubelet already evicts | The last warning before pods die |
| `node_filesystem_avail_bytes` of the laptop `/` | Free space where `Docker.raw` grows | The file was at 168 GB of a 264 GB disk |
| `kube_deployment_status_replicas_available`, `kube_statefulset_status_replicas_ready` | Airflow scheduler, api-server, Unity Catalog, Keycloak, Postgres, MinIO up | A job fails when any of them is down |
| `kube_pod_container_status_waiting_reason{reason="CrashLoopBackOff"}`, `kube_pod_status_reason{reason="Evicted"}` | Pods in trouble | Incidents 1 and 2 |
| `kube_pod_container_status_last_terminated_reason{reason="OOMKilled"}` | A container ran out of memory | The first real Spark memory test is the big IBM days (document 08 s10) |

### 6.2 P1: the pipeline

| Metric | Meaning | Why it matters here |
|---|---|---|
| Airflow task failures (`ti_failures`) per DAG | A day failed (and the DAG may stop) | Incidents 4, 5, 6; the quality gate closing exits the job with 1, so a closed gate **is** a task failure |
| Pool `spark`: open slots (`pool.open_slots`) and running Spark drivers | Slot held, nothing running | Incident 3 |
| Airflow scheduler heartbeat | The scheduler is alive and looping | Incident 2 |
| `aml_dag_last_success_timestamp{dag_id}`, `aml_dag_runs{dag_id,state}` (pipeline exporter) | Progress of each DAG | Detects a stalled DAG that has no failed task |

### 6.3 P2: capacity, trends and dependencies

| Metric | Meaning |
|---|---|
| `predict_linear` of the VM and laptop free space | Time to the eviction line |
| Node memory available, container memory by pod | Room for a Spark job (7.0 GiB) beside the platform |
| `kube_pod_container_status_restarts_total` | A service that restarts quietly |
| Spark driver run time (`time() - kube_pod_start_time`) | A day that takes much longer than 3 to 4 minutes |
| MinIO: drives and nodes offline, free capacity, growth per bucket per day | Storage health and the daily cost of IBM silver (about 1.15 GB a day on disk) |
| Argo CD `argocd_app_info` health and sync | An application that drifted or went unhealthy |
| OPA decision latency, denial rate | A bad policy change |
| Prometheus targets `up == 0`, Alertmanager `notifications_failed_total` | The monitoring itself |

### 6.4 The pipeline exporter (built 22 Dec 2026)

Airflow alone cannot say "this DAG has not advanced in 6 hours", and a failed day stays failed while the DAG goes on with the next days. A small Python script (`deploy/k8s/monitoring/pipeline-exporter.yaml`, one Deployment in `monitoring`, about 150 lines, tested in `deploy/k8s/monitoring/tests`) reads the metadata database of Airflow with the read-only Postgres role `monitoring` (SELECT on `dag` and `dag_run` only) and exports, once a minute:

| Metric | Labels | Meaning |
|---|---|---|
| `aml_dag_paused` | `dag_id` | 1 when the DAG is paused (the stall alert ignores paused DAGs) |
| `aml_dag_days_done`, `aml_dag_days_total` | `dag_id` | Days (logical dates) with a successful run, and the days the DAG has to cover (AMLGentex 365, IBM 165) |
| `aml_dag_last_success_timestamp_seconds` | `dag_id` | End of the latest successful run |
| `aml_dag_running_runs`, `aml_dag_oldest_running_start_timestamp_seconds` | `dag_id` | Runs running now, and when the oldest started |
| `aml_dag_failed_runs`, `aml_dag_oldest_failed_end_timestamp_seconds` | `dag_id` | Failed runs whose day has not succeeded since (a cleared and re-run day leaves the count; a manual run, or one without a day, leaves it when any later run of its DAG succeeds) |
| `aml_pipeline_exporter_up` | | 1 when the database answered (0 gives the alert PipelineExporterDown) |

It reads the database and not the REST API of Airflow: no token to keep, one read-only role, and the image of Airflow already holds `psycopg2`, so no image of our own is built. Not exported (not in the metadata of Airflow): rows per day and quality-gate results; a closed gate fails the task, so `PipelineRunFailed` covers it.

### 6.5 P3: for tuning only (dashboards, not alerts)

Run time per day and per variant; data written per day (MinIO bucket growth); executor memory; image age; the pass rate of the quality gate over time (needs the `dq_result` aggregate that document 08 plans to export to Postgres; until then the failed task is the signal); the days left until the certificate of `aml-local-tls` expires.

## 7. Alerts, in order of importance

Severity decides the channel (document 13, step 6 and section 5): **critical** = a message with sound now; **warning** = a silent message, grouped; **info** = dashboard only. `for` is how long the condition must hold, so a restart does not page.

The expressions are **proposals**; where the metric name has `C` in section 5, confirm the name first.

### 7.1 Critical (page now)

| Id | Alert | Condition (PromQL) | For | What to do |
|---|---|---|---|---|
| A01 | NodeDiskPressure | `kube_node_status_condition{condition="DiskPressure",status="true"} == 1` | 1m | Pods are being evicted. Free disk at once (runbook R1); pause the IBM DAG |
| A02 | VmDiskLow | `node_filesystem_avail_bytes{device="/dev/vda1"} / node_filesystem_size_bytes{device="/dev/vda1"} < 0.18` | 5m | Eviction starts at 0.15. Pause IBM, free space (R1) |
| A03 | HostDiskLow | laptop `node_filesystem_avail_bytes{job="host-node", mountpoint="/"} < 25e9` | 5m | `Docker.raw` may fill the laptop disk. Pause IBM; free space on `/` (R1) |
| A04 | AirflowSchedulerDown | `kube_deployment_status_replicas_available{deployment="airflow-scheduler"} < 1`, or the heartbeat counter does not grow for 5m | 3m | Look for a task left `running` with a dead pod (R2) |
| A05 | AirflowTaskFailed | increase of `ti_failures` > 0 over 15 minutes, per DAG | 0m | A day failed and the DAG may stop. Read the log; delete the SparkApplication of that name first (R3) |
| A06 | SparkPoolStalled | pool `spark` open slots `== 0` and no Spark driver in phase Running | 20m | A task holds the slot with a dead pod (R2) |
| A07 | PodCrashLooping | `kube_pod_container_status_waiting_reason{reason="CrashLoopBackOff",namespace=~"aml\|platform\|argocd"} == 1` | 5m | Read the pod log (R4) |
| A08 | PodEvicted | `sum(kube_pod_status_reason{reason="Evicted"}) > 0` | 5m | Disk or memory pressure (R1) |
| A09 | DependencyDown | `kube_deployment_status_replicas_available{deployment=~"unitycatalog-server\|opa\|keycloak"} < 1` or the `postgres` StatefulSet ready `< 1` or the `minio` StatefulSet ready `< 3` (three pods and parity EC:0: one lost stops MinIO) | 3m | A job needs these to start (R5) |
| A10 | PipelineStalled | `time() - aml_dag_last_success_timestamp{dag_id=~"silver_.*"} > 6*3600 and aml_dag_paused == 0` | 10m | A DAG made no progress in 6 h (R6) |
| A11 | MonitoringBroken | `up == 0` of Prometheus targets in `monitoring`, or `increase(alertmanager_notifications_failed_total{integration="telegram"}[15m]) > 0` | 5m | If Telegram fails, nobody is told: fix it first (document 13, section 8) |

### 7.2 Warning (silent message)

| Id | Alert | Condition | For | Note |
|---|---|---|---|---|
| W01 | VmDiskWarn | VM free space below 25% (about 57 GB of 228 GB) | 15m | At about 1.15 GB a day per IBM day, 25% leaves room for fewer than 25 days |
| W02 | VmDiskWillFill | `predict_linear(node_filesystem_avail_bytes{device="/dev/vda1"}[6h], 24*3600) < 0.15 * node_filesystem_size_bytes{device="/dev/vda1"}` | 30m | The line is crossed within 24 h |
| W03 | HostDiskWarn | laptop `/` free below 40 GB | 15m | Also `DockerRawSlack` (warning, 1h): `Docker.raw` holds more than 30 GB that the VM no longer uses: compact it (R1); and `HostMetricMissing` (warning, 15m): node_exporter on the host is not installed or not running |
| W04 | SparkJobSlow | a driver running longer than 15 minutes (`time() - kube_pod_start_time{namespace="aml",pod=~".+-driver"} > 900`) | 0m | A day is normally 2.5 to 4 minutes; the big IBM days are untested |
| W05 | PodRestarting | `increase(kube_pod_container_status_restarts_total{namespace=~"aml\|platform"}[30m]) > 3` | 0m | |
| W06 | NodeMemoryLow | `node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes < 0.10` | 10m | A Spark job asks for 7.0 GiB |
| W07 | ContainerOOMKilled | `kube_pod_container_status_last_terminated_reason{reason="OOMKilled"} == 1` | 0m | Raise `driver_memory` or `executor_memory` of that DAG |
| W08 | ArgoAppUnhealthy | `argocd_app_info{health_status!="Healthy"} == 1` or `sync_status="OutOfSync"` | 15m | |
| W09 | MinIOCapacityLow | usable free capacity below 20% | 15m | |
| W10 | DagImportErrors | Airflow DAG import errors > 0 | 5m | A merged DAG that does not parse |
| W11 | OpaUnauthorizedCalls | `increase(http_request_duration_seconds_count{code="401"}[15m]) > 0` on OPA | 0m | Replaces "OpaDenySpike": a denied decision is a normal answer (HTTP 200) that metrics cannot count, but the API of OPA answers 401 to every caller except Unity Catalog, the probes and Prometheus, so a 401 is a pod that tried something else. Also OpaServerErrors (5xx) and OpaSlow (p99 above 0.5 s) |
| W12 | RuleEvaluationBehind | a rule group takes more than 80% of its interval, or skips more than half of its evaluations over 15 minutes | 15m | Replaces the stock `PrometheusMissingRuleEvaluations`, which fired on one skipped slot of a 30 s group although every group runs in under 60 ms |
| W13 | DataHubDown | a deployment or StatefulSet of DataHub with no ready replica | 10m | The catalogue does not answer; the pipeline does not depend on it (added 30 Dec 2026) |

### 7.5 Alerts for the applications (built on 22 Dec 2026, `deploy/k8s/monitoring/rules-apps.yaml`)

| Alert | Severity | When | Why |
|---|---|---|---|
| SparkJobFailed | critical | a driver pod in phase Failed, or the Spark Operator counted a failed application | a failed day stops its DAG |
| SparkJobSlow (W04) | warning | a driver runs longer than 15 minutes | a day takes 2.5 to 4 minutes |
| SparkOperatorDown | critical | the controller deployment is not available for 3 minutes | no job starts |
| MinioUnhealthy | critical | `minio_cluster_health_status` below 1 for 5 minutes | the data may be unreadable |
| MinioDriveOffline | critical | a drive offline for 5 minutes | parity EC:0: nothing can be read until it is back |
| MinioNodeOffline | warning | a node offline for 5 minutes | DependencyDown fires as well |
| MinioCapacityLow | warning | usable free capacity under 20% for 15 minutes | before the VM disk decides |
| MinioS3Errors | warning | server-side S3 errors over 0.1 per second for 10 minutes | the jobs read and write with retries |
| ArgoAppUnhealthy | warning | an application Degraded, Missing or Suspended for 15 minutes | |
| ArgoAppOutOfSync | warning | an application not Synced for 30 minutes | |
| IngressServerErrors | warning | 5 or more 5xx answers of one service in 10 minutes | seen by Traefik |

Airflow (`rules-airflow.yaml`): AirflowTaskFailed (A05, critical; it also catches a counter that is new), SparkPoolStalled (A06, critical: the pool is full and no Spark job runs for 20 minutes), AirflowSchedulerStuck (critical: the heartbeat stopped), AirflowDagProcessorStuck, AirflowDagImportErrors and AirflowOrphanedTasks (warnings). A10, a DAG that stands still without a failed task, needs the pipeline exporter.

Pipeline and Postgres (`rules-pipeline.yaml`): PipelineRunFailed (R3, critical: a failed day that nobody has fixed, 10 minutes; the task alert stops after 15), PipelineStalled (A10, critical: not paused, days left, no success for 4 hours), PipelinePaused (warning: paused with days left for 6 hours; the disk guard pauses IBM), PipelineExporterDown, PostgresDown (critical), PostgresConnectionsHigh, PostgresIdleInTransaction and PostgresDeadlocks (warnings). Dashboards: AML: Pipeline progress (folder Pipeline) and AML: Postgres (folder Services).

### 7.3 Info (dashboard, no message)

Trends of run time and data volume per day; image age; certificate expiry; the `Watchdog` alert that always fires (it proves the chain works; Alertmanager sends it nowhere, or once a day at 09:00 as "alive" if the owner wants it).

### 7.4 Inhibition (so one cause does not send twenty messages)

| If this fires | Silence these |
|---|---|
| A01 or A02 or A03 (disk) | A07, A08, A09, W05, W07 and every Spark alert |
| A04 (scheduler down) | A05, A06, A10 |
| A09 for MinIO or Keycloak | A05 |
| A11 (monitoring broken) | nothing |

## 8. Dashboards (Grafana, provisioned from Git)

The dashboards live in four folders: **System**, **Pipeline**, **Services** and **Monitoring** (the annotation `grafana_folder` of each ConfigMap in `deploy/k8s/monitoring`). The chart's own 23 dashboards are switched off (`grafana.defaultDashboardsEnabled: false`) and were reviewed on 22 Dec 2026: 5 are kept (copied unchanged into the repository), 6 are merged into one dashboard of ours, 12 are removed.

| Folder | Dashboard | Source | Status |
|---|---|---|---|
| System | **AML: System overview**: disk with the eviction lines, DiskPressure, evictions, node CPU, memory and network, CPU and memory by namespace, top pods, restarts | ours (`dashboard-system-overview.yaml`) | built; replaces "AML: platform and disks" |
| System | Node Exporter / Nodes | chart, kept | detail of one node (disks, I/O, memory) |
| System | Kubernetes / Compute Resources / Namespace (Pods) | chart, kept | drill-down by namespace |
| System | Kubernetes / Compute Resources / Pod | chart, kept | drill-down by pod (a Spark driver, for instance) |
| Pipeline | **AML: Airflow and pipeline progress**: scheduler alive, runs running, the pool `spark` (free, running, waiting), failures, Spark tasks finished per hour and their run time by DAG, heartbeats, orphaned tasks | ours (`dashboard-airflow-pipeline.yaml`) | built 22 Dec; the days done and left need the pipeline exporter |
| Pipeline | **AML: Spark jobs**: applications started, succeeded and failed, run time and start time, memory of the drivers and executors | ours (`dashboard-spark-jobs.yaml`) | built 22 Dec |
| Services | **AML: Storage (MinIO)**: health, drives and nodes, capacity, data and objects by bucket, S3 requests, errors and traffic | ours (`dashboard-minio.yaml`) | built 22 Dec |
| Services | **AML: Platform services**: Argo CD health and sync, Traefik requests, errors and latency, ready replicas of every deployment | ours (`dashboard-platform-services.yaml`) | built 22 Dec; OPA, Keycloak, Postgres and Unity Catalog have no metrics (5.1) |
| Monitoring | Prometheus / Overview, Alertmanager / Overview | chart, kept | health of the monitoring itself |

**Merged** into "AML: System overview": Compute Resources / Cluster, Nodes Overview, Node (Pods), Node Exporter / USE Method / Cluster and / Node (their panels are in it).

**Removed:** Node Exporter / AIX and MacOS (other operating systems); Compute Resources / Multi-Cluster (one cluster); Namespace (Workloads) and Workload (the same view as Pods for this lab); Kubernetes / Kubelet; Kubernetes / Persistent Volumes (hostpath volumes do not report their real size); the five Kubernetes / Networking dashboards (little value on one node; the network is a panel of the system dashboard); Grafana Overview.

## 9. Phases

Each phase ends with a **test the owner can watch**. Each change reaches the cluster only by pull request, merge and Argo CD (owner's rule); the owner approves each merge.

| Phase | Deliverable | Files | Test (acceptance) | Undo |
|---|---|---|---|---|
| 0 (no cluster change) | Decisions (section 11); the Telegram bot and chat (document 13, steps 1 to 4) | none | A test message arrives in Telegram | delete the bot |
| 1 (done together with phase 2 in one pull request, because the Secret of the Telegram token exists) | Prometheus, Alertmanager, Grafana, kube-state-metrics, node-exporter in `monitoring`; dashboard 1 (dashboard 6 is the stock Prometheus and Alertmanager dashboards of the chart); the VM disk rules A01, A02, W01, W02; Telegram wired in; the infrastructure rules A04, A07, A08, A09, W05, W06, W07 (`rules-disk.yaml`, `rules-platform.yaml`) | `deploy/argocd/bootstrap/project.yaml` (by hand), `deploy/argocd/apps/monitoring.yaml`, `deploy/values/monitoring/values.yaml`, `deploy/k8s/monitoring/` | All targets `up`; the VM free % on the dashboard equals `df` inside `minio-0`; Grafana reachable | delete the Application (CRDs stay; remove them by hand) |
| 2 | Telegram wired in (document 13, steps 5 to 9); the infrastructure rules A04, A07, A08, A09, W05, W06, W07 and the inhibitions | `deploy/values/monitoring/values.yaml`, `deploy/k8s/monitoring/rules/` | The drills in section 10 raise the right messages | remove the receiver |
| 3 | Airflow `statsd` on; MinIO, Spark Operator, Argo CD, OPA, Keycloak metrics; the pipeline exporter; the pipeline rules A05, A06, A10, W04, W08 to W11; dashboards 2 to 5 | `deploy/values/airflow/values.yaml`, `deploy/values/minio/values.yaml`, charts of the others, `monitoring/aml-pipeline-exporter/`, image workflow | A DAG that fails on purpose raises A05; the dashboard shows the days done of the four silver DAGs | switch the option off |
| 4 | Laptop disk: `node_exporter` on the host (127.0.0.1:9100, collectors filesystem and textfile only) and the `Docker.raw` size (`aml_docker_raw_allocated_bytes`); A03, W03, `DockerRawSlack`, `HostMetricMissing` | `deploy/host/install-host-metrics.sh` (owner, `sudo`), `deploy/k8s/monitoring/monitors-host.yaml` (ScrapeConfig, target 192.168.65.2:9100), `rules-host.yaml` | Free space of `/` on the dashboard equals `df` on the host | `sudo systemctl disable --now aml-docker-raw-metrics.timer prometheus-node-exporter` |
| 5 | Two weeks of tuning: thresholds, `for`, silences; one runbook page per alert (R1 to R6 below) | `docs/` | No alert fired without a real cause for a week | |

Do phase 1 first and alone: it gives the VM disk alert, which is the one that would have saved the most time.

## 10. Drills (safe ways to prove an alert works)

Run them when the owner is watching and no big job is running. None deletes data.

| Alert | Drill | Expected |
|---|---|---|
| any | Post a test alert to Alertmanager (document 13, step 8) | One Telegram message |
| A04 | `kubectl -n aml scale deploy/airflow-scheduler --replicas=0`, wait 5 minutes, scale back | A04 fires, then resolves |
| A05 | Run a DAG that exits with an error | A05 for that DAG |
| A07 | A pod with an image that exits at once (in a test namespace) | A07 |
| A02 | Not drilled by filling the disk. Lower the threshold for one minute in a test rule | A02 fires |

## 11. Decisions that are the owner's

1. **Chat:** a private chat with the bot, or a group with the bot (a group allows a second person and topics). Document 13 covers both.
2. **Quiet hours:** whether warnings are muted at night (the rules and `time_intervals` are in document 13).
3. **Who needs `sudo`:** phase 4 (host `node_exporter`) is the owner's to run.
4. **Retention:** 7 days and 2 GB is a guess for this node; raise it only if the VM disk allows.
5. **Keycloak login for Grafana:** phase 3 or later; until then the admin password is the only door and Grafana is reachable only on the laptop.

## 12. Runbook lines (one page each, written in phase 5)

| Id | Problem | First actions |
|---|---|---|
| R1 | Disk low or pressure | Pause the IBM DAGs; list what grew (`du` in MinIO, size of `Docker.raw`); free logs and stale Delta files (the owner approves each deletion). **Do not raise the Docker disk limit**: `Docker.raw` is a sparse file that never gives blocks back (22 Dec 2026: 197 GiB on the laptop for 147 GB used in the VM, and `fstrim` inside the VM changed nothing), and lowering the limit deletes the whole disk image. To get the space back: pause the DAGs, wait for the running Spark job, stop Docker Desktop (`pgrep -a qemu` must print nothing), run `virt-sparsify --in-place ~/.docker/desktop/vms/0/data/Docker.raw` (package `libguestfs-tools`; it needs no extra space; 197 GiB became 145 GiB), start Docker again and follow the restart runbook. Do it when the alert `DockerRawSlack` fires or the laptop disk is under 30 GB free. The disk guard (`deploy/k8s/monitoring/disk-guard.yaml`, every 2 minutes) sets the pool `spark` to 0 slots when the laptop disk is under 25 GB free or the VM disk under 36.3 GiB (39e9 bytes; kubelet evicts at 15% of 228 GiB, 34.2 GiB); no new Spark job starts and `SparkPoolStalled` fires. It never gives the slot back: once the disk is fine, set the pool `spark` to 1 slot again by hand. Its identity, the Keycloak client `airflow-disk-guard`, holds only Pool GET, LIST and PUT in Airflow (the PostSync Job of `deploy/helm/airflow`, `files/bootstrap.py`, step 3); `DiskGuardFailing` says when it cannot see or cannot act |
| R2 | Scheduler crash or a task holding the pool | Find task instances in `queued`, `running`, `restarting` whose pod is gone; set their state to empty in the Airflow database (not `tasks clear`, which makes `restarting`); delete the stale `FAILED` SparkApplication of that name; restart the scheduler pod |
| R3 | A day failed | Read the driver log (Spark History Server); delete the `FAILED` SparkApplication of the day; clear the task; the day replaces itself |
| R4 | Crash loop | `kubectl describe` and the previous log; check disk, memory, a missing Secret |
| R5 | A dependency is down | Wait a few minutes after a restart (Keycloak and Postgres are slow); a job that started earlier fails with a connection error and must be re-run |
| R6 | A DAG stalled | Is the DAG paused? Is the pool full? Is the sensor waiting for the transaction DAG? Is a manual run blocking the scheduled run of the same date? |

## 13. Not verified

| Item | Impact if wrong | How to check |
|---|---|---|
| Node-exporter in the Docker Desktop VM reports `/dev/vda1` with the mount points above | A01 to A03 read the wrong disk | Open `/metrics` of node-exporter in phase 1 |
| The Airflow chart's statsd mapping gives `ti_failures`, the heartbeat and the pool slots with the names used here | Rules A04 to A06 never fire | Enable `statsd` and read `/metrics` in phase 3 |
| The Spark Operator chart exposes SparkApplication metrics with a value in this chart version | W04 and A06 use pod metrics instead | Read the chart values in phase 3 |
| MinIO's metric names in this chart version (5.4.0) | A09 and W09 | Read `/minio/v2/metrics/cluster` in phase 3 |
| Prometheus fits in 1 Gi with the series of this stack | OOM of Prometheus | Measure after phase 1 |
| The host can be scraped from the VM (a host address) | A03 and W03 | Phase 4 |
| ~~Alertmanager 0.26 or later is in the chart version chosen~~ **Checked 21 Dec 2026:** chart 96.9.1 ships Alertmanager v0.35.1, which has `bot_token_file` and `chat_id_file` | | |
