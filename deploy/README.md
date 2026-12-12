# deploy

Kubernetes deployment of the platform (docs 08 s3 and platform).

| Folder | What it holds |
|---|---|
| `helm/` | Helm charts that **we write** (serving, ...). One folder per chart. Empty for now. |
| `values/<app>/` | Third-party applications installed straight from their upstream chart. `values.yaml` is **our configuration** (overrides only); `upstream-values.yaml` is the **untouched defaults** from `helm show values <chart> --version <v>`, same shape, so the two can be read side by side. |
| `scripts/` | Bootstrap scripts that must run before the charts: `create-secrets.sh`, `create-tls.sh`. |
| `k8s/` | Plain manifests (Kustomize). |
| `argocd/` | Argo CD Applications that sync the above. |

| App | Chart (pinned) | Namespace | Values | Guide |
|---|---|---|---|---|
| MinIO | `minio/minio` 5.4.0 | `aml` | `values/minio/values.yaml` | `values/minio/README.md` |
| Traefik | `traefik/traefik` 43.2.0 | `ingress` | `values/traefik/values.yaml` | `values/traefik/README.md` |

See what we changed for an app:

```bash
helm get values minio -n aml            # exactly what we override on the running release
helm get values minio -n aml --all      # the fully merged values (upstream defaults plus ours)
diff <(helm show values minio/minio --version 5.4.0) deploy/values/minio/upstream-values.yaml   # empty: the upstream file is unedited
```

Refresh `upstream-values.yaml` only when the pinned chart version changes:
`helm show values minio/minio --version <new> > deploy/values/minio/upstream-values.yaml`.
