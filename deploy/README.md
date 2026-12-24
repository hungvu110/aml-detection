# deploy

Kubernetes deployment of the platform (docs 08 s3 and platform). **Argo CD deploys everything here**; see `argocd/README.md` for the flow.

| Folder | What it holds |
|---|---|
| `helm/` | Helm charts that **we write**. One folder per chart (`serving`, `spark-history`, `postgres`, `keycloak`, `job-identities`). |
| `values/<app>/` | Configuration of one application. For a third-party chart: `values.yaml` is **our configuration** (overrides only) and `upstream-values.yaml` is the **untouched defaults** from `helm show values <chart> --version <v>`, same shape, so the two can be read side by side. For our own chart (`serving`): the environment values, including the image tag that CI writes. |
| `images/` | Dockerfiles of images that we build and no other repo owns (`spark-history`); CI builds them and pushes to GHCR. |
| `argocd/` | The Argo CD project, the root Application and one Application per app (`apps/`). |
| `scripts/` | Bootstrap scripts that must run before Argo CD can sync: `create-tls.sh` (the local CA, which the laptop must trust), `patch-coredns.sh`; and `validate.py`, the check that CI runs on this folder. The Secrets are made inside the cluster by `helm/platform-secrets`. |
| `k8s/` | Plain manifests (Kustomize). Empty for now. |

| App | Chart (pinned) | Namespace | Host | Values | Guide |
|---|---|---|---|---|---|
| Argo CD | `argo/argo-cd` 10.20.9 | `argocd` | `argocd.platform.localhost` (Keycloak sign-in, realm `platform`) | `values/argocd/values.yaml` | `argocd/README.md` |
| Traefik | `traefik/traefik` 43.2.0 | `ingress` | | `values/traefik/values.yaml` | `values/traefik/README.md` |
| MinIO | `minio/minio` 5.4.0 | `aml` | `minio.aml.localhost`, `minio-console.aml.localhost` | `values/minio/values.yaml` | `values/minio/README.md` |
| Serving | `deploy/helm/serving` | `aml` | `serving.aml.localhost` | `values/serving/values.yaml` | `argocd/README.md` |
| PostgreSQL | `deploy/helm/postgres` | `platform` | none (`postgres.platform.svc:5432`, inside the cluster) | `values/postgres/values.yaml` | `values/postgres/README.md` |
| Keycloak | `deploy/helm/keycloak` | `platform` | `keycloak.platform.localhost` | `values/keycloak/values.yaml` | `values/keycloak/README.md` |
| Spark Operator | `spark-operator/spark-operator` 2.2.1 | `spark-operator` (jobs run in `aml`) | none | `values/spark-operator/values.yaml` | `values/spark-operator/README.md` |
| Job identities | `deploy/helm/job-identities` | `aml` | none (six job ServiceAccounts and `svc-history`) | `values/job-identities/values.yaml` | `values/job-identities/README.md` |
| Admission policies | `deploy/k8s/admission-policies` (plain manifests) | cluster-scoped | none | none | `k8s/README.md` |
| OPA | `deploy/helm/opa` | `aml` | none (`opa.aml.svc:8181`, inside the cluster) | `values/opa/values.yaml` | `values/opa/README.md` |
| Unity Catalog | `unitycatalog-chart` 0.8.0 (OCI, Docker Hub) | `aml` | `unity-catalog.aml.localhost` (`/api`; sign-in through Keycloak) | `values/unity-catalog/values.yaml` | `values/unity-catalog/README.md` |
| Unity Catalog UI | `deploy/helm/unity-catalog-ui` (our image) | `aml` | `unity-catalog.aml.localhost` (Keycloak sign-in) | `values/unity-catalog-ui/values.yaml` | `values/unity-catalog-ui/README.md` |
| Airflow | `apache-airflow/airflow` 1.22.0 | `aml` | `airflow.aml.localhost` (Keycloak sign-in) | `values/airflow/values.yaml` | `values/airflow/README.md` |
| Spark History Server | `deploy/helm/spark-history` | `aml` | `spark-history.aml.localhost` (Keycloak login through oauth2-proxy) | `values/spark-history/values.yaml` | `values/spark-history/README.md` |

**Projects and namespaces.** Argo CD has two projects. `platform` holds what every project shares: Argo CD, Traefik, Keycloak and PostgreSQL
(namespaces `argocd`, `ingress`, `platform`, `spark-operator`; hosts `*.platform.localhost`). `aml` holds the AML detection project: MinIO, serving and the Spark History
Server (namespace `aml` only, no cluster-scoped objects; hosts `*.aml.localhost`). A new project, for example credit lifecycle, gets its own Argo CD
project, namespace, Keycloak realm and hosts; the platform part is not repeated.

See what we changed for an app:

```bash
helm get values minio -n aml            # exactly what we override on the running release
helm get values minio -n aml --all      # the fully merged values (upstream defaults plus ours)
diff <(helm show values minio/minio --version 5.4.0) deploy/values/minio/upstream-values.yaml   # empty: the upstream file is unedited
```

(`helm get values` works while the release was installed with helm; once Argo CD owns the release, read `values/<app>/values.yaml` and the
Application in the Argo CD UI instead.) Refresh `upstream-values.yaml` only when the pinned chart version changes; CI fails when it differs
from `helm show values` at the version named in `argocd/apps/<app>.yaml`.
