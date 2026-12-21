# k8s

Plain manifests (no Helm chart) that Argo CD applies as they are.

| Folder | Application | What |
|---|---|---|
| `admission-policies/` | `admission-policies` (project `platform`, wave 6) | `ValidatingAdmissionPolicy` `minio-secrets` and its binding to the namespace `aml`: a pod may use only the MinIO key of the identity whose ServiceAccount it runs under; `minio-root` is for the MinIO pods only. `spark-identity`: a job identity may only submit a SparkApplication that runs as itself. The binding uses `Deny` and `Audit`; to try a change first, apply the binding with `[Warn]` and test with `kubectl create --dry-run=server`. |
| `airflow/` | `airflow` (third source, project `aml`) | ConfigMap `airflow-trust`: the public certificate of the local CA |
| `unity-catalog/` | `unity-catalog` (third source, project `aml`) | ConfigMap `unity-catalog-trust`: the public certificate of the local CA that the server adds to its trust store |
| `monitoring/` | `monitoring-config` (project `platform`, wave 8) | The alert rules (`PrometheusRule`: `rules-disk.yaml`, `rules-platform.yaml`) and the Grafana dashboards (ConfigMaps with the label `grafana_dashboard`) of docs 12 and 13 |

The policies are cluster-scoped objects, which the project `aml` may not own, which is why the Application `admission-policies` is in `platform`.
