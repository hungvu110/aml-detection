# k8s

Plain manifests (no Helm chart) that Argo CD applies as they are.

| Folder | Application | What |
|---|---|---|
| `admission-policies/` | `admission-policies` (project `platform`, wave 6) | `ValidatingAdmissionPolicy` `minio-secrets` and its binding to the namespace `aml`: a pod may use only the MinIO key of the identity whose ServiceAccount it runs under; `minio-root` is for the MinIO pods only. The binding uses `Deny` and `Audit`; to try a change first, apply the binding with `[Warn]` and test with `kubectl create --dry-run=server`. |

Cluster-scoped objects such as these cannot belong to the project `aml`, which is why the Application is in `platform`.
