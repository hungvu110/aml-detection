# Argo CD

Every application of the platform is deployed by Argo CD from this repo. Nobody runs `helm upgrade` or `kubectl apply` for an
application by hand: a change reaches the cluster only by being merged to `main`.

- UI and API: **https://argocd.platform.localhost** (Traefik ingress, wildcard certificate of `deploy/scripts/create-tls.sh`). Sign-in goes through Keycloak (below).
- Chart: `argo/argo-cd` 10.20.9 (app v3.6.6), values in `deploy/values/argocd/` (see its README).
- Projects: `platform` (Argo CD, Traefik, Keycloak, PostgreSQL, Spark Operator; namespaces `argocd`, `ingress`, `platform`, `spark-operator`, and `aml` for the roles of the Spark Operator; may create cluster-scoped objects) and `aml`
  (MinIO, serving, Spark History Server; namespace `aml` only; no cluster-scoped objects). `root` belongs to `platform`.

## How a change reaches the cluster

**Diagram: open [flow.html](flow.html) in a browser** (self-contained, light and dark). It shows the two paths below as swimlanes: you, GitHub, the cluster.

- Every change: pull request, CI checks, review and merge to `main`, Argo CD notices the commit (it polls Git every 3 minutes; Refresh in the UI is instant) and syncs.
- Code under `serving/`: `serving-image.yml` also builds the image, pushes `ghcr.io/OWNER/aml-serving:sha-XXXXXXX`, and commits that tag to
  `deploy/values/serving/values.yaml`; Argo CD then rolls the Deployment out.

| Workflow            | Runs on                           | What it checks or does                                                                                                                                                                                                                                                                       |
| ------------------- | --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `deploy.yml`        | PR and push touching `deploy/**`  | Renders every Application at its pinned chart version with its values, validates the manifests with kubeconform, and checks that each `upstream-values.yaml` is still the untouched `helm show values` output. Run it locally with `uv run --with pyyaml python deploy/scripts/validate.py`. |
| `secrets.yml`       | every PR and push                 | gitleaks scan for committed credentials.                                                                                                                                                                                                                                                     |
| `serving-image.yml` | PR and push touching `serving/**` | PR: build only. Push to `main`: build, push to GHCR, write the new tag into the values file.                                                                                                                                                                                                 |
| `spark-history-image.yml` | PR and push touching `deploy/images/spark-history/**` | Same flow as `serving-image.yml` for the History Server image: build, push to GHCR, write the tag into `deploy/values/spark-history/values.yaml`. |
| `gen-tests.yml`     | every push and PR                 | The Python test suite (data generation, serving).                                                                                                                                                                                                                                            |

## Layout

```
deploy/argocd/
  bootstrap/              applied once by hand, never synced by Argo CD itself
    project.yaml          the AppProjects `platform` and `aml`: allowed repos, namespaces, cluster-scoped kinds
    root.yaml             Application `root`: watches apps/ (app of apps)
  apps/                   one file = one deployed application; Argo CD syncs this folder
    argocd.yaml           Argo CD itself            wave 0
    traefik.yaml          ingress controller        wave 1
    minio.yaml            object storage            wave 2
    postgres.yaml         PostgreSQL                wave 3
    spark-operator.yaml   Spark Operator            wave 3
    serving.yaml          Case API                  wave 3
    keycloak.yaml         identity provider         wave 4
    job-identities.yaml   job ServiceAccounts       wave 4
    opa.yaml              OPA (rights on the catalog)  wave 4
    spark-history.yaml    Spark History Server      wave 5
    unity-catalog.yaml    Unity Catalog (OCI chart)  wave 5
    datahub-store.yaml    PostgreSQL and OpenSearch of DataHub  wave 5
    mlflow.yaml           MLflow (models)           wave 5
    unity-catalog-ui.yaml  Unity Catalog web UI     wave 6
    airflow.yaml          Airflow                   wave 6
    datahub.yaml          DataHub (metadata catalogue)  wave 6
    admission-policies.yaml  admission policies (keys of MinIO and DataHub, Spark identity)  wave 6
    monitoring.yaml       Prometheus, Alertmanager (Telegram), Grafana  wave 7 (project platform; docs 12 and 13)
    monitoring-config.yaml  alert rules and dashboards  wave 8
```

Each third-party Application has two sources: the upstream chart at a pinned version, and this repo as `ref: values`, so the values
file `deploy/values/<app>/values.yaml` is read from Git. `serving` uses the chart in `deploy/helm/serving` and its values file directly.
Sync waves only order the Applications; they do not wait for one another. The Secrets come from `platform-secrets` (wave 1), whose Job fills them inside the cluster within a minute of the first sync: a pod that started before its Secret had a key waits (`CreateContainerConfigError`) and starts by itself once it has one.

## Bootstrap (once per cluster)

```bash
deploy/scripts/patch-coredns.sh         # *.aml.localhost and *.platform.localhost resolve to Traefik inside the cluster (kube-system, once)
deploy/scripts/create-tls.sh            # CA, wildcard certificate (*.aml.localhost and *.platform.localhost), Secret aml-local-tls in aml, argocd and platform
helm repo add argo https://argoproj.github.io/argo-helm
helm upgrade --install argocd argo/argo-cd --version 10.20.9 -n argocd --create-namespace -f deploy/values/argocd/values.yaml
kubectl apply -f deploy/argocd/bootstrap/project.yaml -f deploy/argocd/bootstrap/root.yaml     # after the push to main
```

Argo CD reads from GitHub, so `project.yaml`, `root.yaml` and everything in `apps/` must be pushed to `main` before `root` can sync.
From then on Argo CD also manages its own chart (`apps/argocd.yaml`).

### Adopting a release that was installed with the helm CLI

MinIO and Traefik were first installed by hand. Their Applications use the same release name and namespace, so Argo CD takes over the
running resources without recreating them or touching the data volumes. Remove only Helm's bookkeeping Secrets first, otherwise two
tools would own the same objects (this deletes no workload):

```bash
kubectl -n aml     delete secret -l owner=helm,name=minio
kubectl -n ingress delete secret -l owner=helm,name=traefik
```

Then apply `root.yaml`. Check each Application in the UI: it should reach **Synced** and **Healthy** without restarting the pods.
The MinIO bootstrap job runs once as a PostSync hook; it is idempotent.

## Everyday use

| I want to                                     | Do                                                                                                                                                                              |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Change a setting of MinIO, Traefik or Argo CD | Edit `deploy/values/<app>/values.yaml`, open a PR, merge.                                                                                                                       |
| Upgrade a chart                               | Change `targetRevision` in `apps/<app>.yaml`, regenerate `deploy/values/<app>/upstream-values.yaml` (`helm show values ... --version <new>`), PR. CI fails if the two disagree. |
| Release a new serving version                 | Merge code under `serving/`. CI builds the image and commits the tag.                                                                                                           |
| Roll serving back                             | Put an older `sha-...` tag in `deploy/values/serving/values.yaml` and merge (or revert the bot commit).                                                                         |
| Add an application                            | Create `deploy/values/<app>/` (or `deploy/helm/<app>/`), add `apps/<app>.yaml`, add its chart repo to `bootstrap/project.yaml` (and apply that file), PR.                       |
| Remove an application                         | Delete its file from `apps/`; `root` prunes it. MinIO keeps its volumes, since PVCs of a StatefulSet are not deleted.                                                           |
| Sync now instead of waiting 3 minutes         | UI: Refresh then Sync, or `argocd app sync <name>`.                                                                                                                             |

`selfHeal` is on: a manual `kubectl edit` of a managed object is reverted within minutes. That is the point; make the change in Git.
`prune` is on for everything except `argocd`, so a file removed from Git removes the object.

### Sign in

**People: Keycloak, realm `platform`.** Open https://argocd.platform.localhost and choose "Log in via Keycloak" (the CLI: `argocd login argocd.platform.localhost --sso --grpc-web`).
Two users exist (`deploy/values/keycloak/README.md`): `platformadmin1` in `grp_platform_admin`, who has `role:admin`, and `platformviewer1` in `grp_platform_viewer`, who
has `role:readonly` (sees everything, changes nothing). Nobody else has any right: the default policy is empty, and a user of the realm `aml` has no account here.
The rights are `configs.rbac` in `deploy/values/argocd/values.yaml`. Trust the AML CA first (`deploy/values/minio/README.md`, section HTTPS).

**Break-glass: the local `admin` account.** Argo CD keeps it on purpose. Syncing does not need a login (Argo CD reads Git and acts as itself), so a broken Keycloak does not stop
deployments; but it does stop sign-in, and Keycloak is itself deployed by Argo CD, so this account is the way in to fix it.

```bash
kubectl -n argocd get secret argocd-local-admin -o jsonpath='{.data.password}' | base64 -d   # prints the password: run it in a private terminal
argocd login argocd.platform.localhost --grpc-web --username admin
```

Do not use it every day. The initial password of Argo CD was replaced on 14 Dec 2026 and its Secret deleted; `argocd-local-admin` is a copy of the current password
(Argo CD itself only keeps the hash in `argocd-secret`). If you change the password in User Info, update or delete that copy. `--grpc-web` is needed because Traefik terminates TLS in front of the server.

**How Argo CD reaches Keycloak.** The issuer in every token is the public name `keycloak.platform.localhost`, and Argo CD must use that exact name. Inside a pod
`*.localhost` is the pod's own loopback, so `global.hostAliases` maps the name to the ClusterIP of the `traefik` Service, which serves it with the wildcard certificate;
`rootCA` makes Argo CD trust the AML CA. That ClusterIP is pinned in `deploy/values/traefik/values.yaml` (the same value the Service already has) and repeated in
`deploy/values/argocd/values.yaml`: on a rebuilt cluster read the new address (`kubectl -n ingress get svc traefik -o jsonpath='{.spec.clusterIP}'`) and change both. With a real domain none of this is needed.

## Backup and restore (doc 08 section 9)

```bash
deploy/scripts/backup.sh                 # to ~/aml-backup; or give another folder (not inside the repository)
```

It dumps every database of both Postgres servers, the shared one and DataHub's own (the last 7 runs of each are kept), and mirrors every MinIO bucket except `aml-landing` and `aml-sparklogs`
(about 11 GB and 2 minutes on 16 Dec 2026). Nothing runs it on a schedule yet. The copy is on the same disk as the cluster unless another
folder is given. It holds the labels and the password hashes of Keycloak, so it stays readable by its owner only.

Restore of DataHub tried on 30 Dec 2026: its database into an empty container of the same image (`createdb -U datahub datahub`, `pg_restore -U datahub -d datahub`;
the message that the role `datahub` exists already is normal), every table with the same number of rows. The image must be the one of `deploy/helm/datahub-store`:
`postgres:17-alpine` does not have `pg_partman`. The search index is not in the backup.

Restore tried on 16 Dec 2026: the three databases into an empty Postgres 17 (`psql -f globals.sql`, `createdb`, `pg_restore -d <db> <db>.dump`);
for the Delta tables, every live file of the copied logs was present with its size. MinIO: `mc mirror <folder>/minio/<bucket> <alias>/<bucket>`
into an empty bucket. A full restore into the cluster has not been tried.

## Limits and open points

- **Secrets are not in Git.** `minio-root`, `minio-users` and `aml-local-tls` come from the bootstrap scripts, so an Application that needs
  one stays Degraded until the script has run. Doc 08 s11 decides on Sealed Secrets; add it as an Application when you want these in Git too.
- **GHCR image visibility.** The first push creates the package. It is linked to this public repo through the `org.opencontainers.image.source`
  label; if the cluster cannot pull it (`ImagePullBackOff`), make the package public in the GitHub package settings or add an image pull secret.
  Until the first image exists the `serving` Application is Degraded, which is expected.
- **The tag bump pushes to `main`.** `serving-image.yml` needs a token that may push there. With branch protection, change it to open a pull request.
- **One cluster, one project.** `clusterResourceWhitelist` allows every cluster-scoped kind because Traefik and Argo CD ship CRDs and ClusterRoles.
