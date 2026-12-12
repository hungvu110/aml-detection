# Argo CD values

Configuration of Argo CD itself. Chart `argo/argo-cd` 10.20.9 (app v3.6.6), repo `https://argoproj.github.io/argo-helm`.
`values.yaml` holds only our overrides; `upstream-values.yaml` is the untouched `helm show values argo/argo-cd --version 10.20.9`.
How it is used: `deploy/argocd/README.md`.

| Area | Setting | Value | Reason |
|---|---|---|---|
| Domain | `global.domain` | `argocd.aml.localhost` | Inside the wildcard certificate `*.aml.localhost`, same naming as `minio.aml.localhost` |
| Ingress | `server.ingress` | class `traefik`, entrypoint `websecure`, TLS Secret `aml-local-tls` (through `extraTls`) | HTTPS only; Traefik redirects port 80 |
| TLS | `configs.params."server.insecure"` | `true` | Traefik terminates TLS and talks plain HTTP to the server; otherwise the server redirects to HTTPS and the ingress loops |
| Dex | `dex.enabled` | `false` | No SSO provider; only the local `admin` user |
| Notifications | `notifications.enabled` | `false` | Not used |
| ApplicationSet | `applicationSet.replicas` | `0` | The Applications are plain files in `deploy/argocd/apps`; the chart has no `enabled` switch for this controller |
| Resources | `server`, `controller`, `repoServer`, `redis` | requests 25m to 100m CPU and 32 to 256 Mi each; limits 128 to 512 Mi | Doc 08 s10 keeps the platform within a laptop's memory; about 1 Gi at most for Argo CD |

Not set on purpose: `configs.cm.url` (derived from `global.domain`), RBAC (the built-in `admin` is the only user), repository credentials
(the repo is public, so Argo CD reads it anonymously; add a credentials Secret, kept out of Git, if the repo becomes private).
