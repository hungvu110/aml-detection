# Argo CD values

Configuration of Argo CD itself. Chart `argo/argo-cd` 10.20.9 (app v3.6.6), repo `https://argoproj.github.io/argo-helm`.
`values.yaml` holds only our overrides; `upstream-values.yaml` is the untouched `helm show values argo/argo-cd --version 10.20.9`.
How it is used: `deploy/argocd/README.md`.

| Area | Setting | Value | Reason |
|---|---|---|---|
| Domain | `global.domain` | `argocd.platform.localhost` | A shared platform host, inside the wildcard certificate `*.platform.localhost` |
| Ingress | `server.ingress` | class `traefik`, entrypoint `websecure`, TLS Secret `aml-local-tls` (through `extraTls`) | HTTPS only; Traefik redirects port 80 |
| TLS | `configs.params."server.insecure"` | `true` | Traefik terminates TLS and talks plain HTTP to the server; otherwise the server redirects to HTTPS and the ingress loops |
| Dex | `dex.enabled` | `false` | Not needed: Argo CD speaks OIDC to Keycloak directly |
| Sign-in | `configs.cm."oidc.config"` | issuer `https://keycloak.platform.localhost/realms/platform`, client `argocd` (secret `$argocd-keycloak-oidc:clientSecret`), CLI client `argocd-cli`, PKCE on, `rootCA` of the AML CA | Doc 06 s6.3; the secret is in Secret `argocd-keycloak-oidc` (label `part-of=argocd`), made by `deploy/helm/platform-secrets` |
| Rights | `configs.rbac` | default policy empty; `grp_platform_admin` is `role:admin`, `grp_platform_viewer` is `role:readonly`; scope `groups` | Nobody has a right unless a group of the realm `platform` gives it |
| Keycloak name | `global.hostAliases` | `keycloak.platform.localhost` to the ClusterIP of the Traefik Service | A pod cannot resolve `*.localhost`; the address is pinned in the Traefik values |
| Notifications | `notifications.enabled` | `false` | Not used |
| ApplicationSet | `applicationSet.replicas` | `0` | The Applications are plain files in `deploy/argocd/apps`; the chart has no `enabled` switch for this controller |
| Resources | `server`, `controller`, `repoServer`, `redis` | requests 25m to 100m CPU and 32 to 256 Mi each; limits 128 to 512 Mi | Doc 08 s10 keeps the platform within a laptop's memory; about 1 Gi at most for Argo CD |

Not set on purpose: `configs.cm.url` (derived from `global.domain`), repository credentials
(the repo is public, so Argo CD reads it anonymously; add a credentials Secret, kept out of Git, if the repo becomes private).

The local `admin` account is kept as the way in when Keycloak is down (`deploy/argocd/README.md`, section Sign in).
