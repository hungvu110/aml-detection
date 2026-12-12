# Traefik

Ingress controller for the local cluster (namespace `ingress`). The ingress-nginx controller is retired, so it is not used.

- Chart: `traefik/traefik` 43.2.0 (app v3.8.1). Repo: `helm repo add traefik https://traefik.github.io/charts`.
- `values.yaml` holds only our overrides; `upstream-values.yaml` is the untouched `helm show values traefik/traefik --version 43.2.0`.

Argo CD deploys it (`deploy/argocd/apps/traefik.yaml`); change `values.yaml` through a pull request. Manual install, for a cluster without Argo CD:

```bash
helm upgrade --install traefik traefik/traefik --version 43.2.0 -n ingress --create-namespace -f deploy/values/traefik/values.yaml
```

| Setting | Value | Why |
|---|---|---|
| `ingressClass.name` | `traefik` | Name that the `ingressClassName` of MinIO and later apps refer to |
| `resources` | requests 100m CPU / 128 Mi, limits 500m / 256 Mi | Small footprint on a laptop (doc 08 s10) |
| `ports.web.http.redirections` | `web` to `websecure`, scheme `https`, permanent | Plain HTTP on port 80 is redirected (301) to HTTPS |

Left at the chart defaults: a `LoadBalancer` service on ports 80 and 443 (Docker Desktop publishes them on `localhost`) and `traefik` as the default `IngressClass`.
TLS certificates are not configured here: each Ingress names its own Secret (`aml-local-tls`, made by `deploy/scripts/create-tls.sh`).
