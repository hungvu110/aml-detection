# Keycloak

The identity provider of the platform (doc 06 section 6.3, decision D1): two realms: `aml` (human users grouped by role, one client per machine
identity) and `platform` (the people who operate the platform). Chart `deploy/helm/keycloak` (ours), Application `deploy/argocd/apps/keycloak.yaml` (wave 4), image
`quay.io/keycloak/keycloak:26.8.2`. Its metadata is in the database `keycloak` of the one PostgreSQL instance (`../postgres/README.md`).

- Public address: **https://keycloak.platform.localhost** (Traefik, the wildcard certificate of `deploy/scripts/create-tls.sh`; trust the AML CA, see
  `../minio/README.md`, section HTTPS). Inside the cluster: `http://keycloak.platform.svc:8080`. Namespace `platform`.
- Admin console: https://keycloak.platform.localhost/admin, realm `master`, user `admin`.
- The first start builds the server and imports both realms, which takes one to two minutes; the pod is not ready before that.

## Realm `aml`

The realm is the file `deploy/helm/keycloak/files/aml-realm.json`. It holds no password and no secret, only `${NAME}` placeholders that Keycloak
fills from the environment when it imports the realm. The values live in Kubernetes Secrets made by `deploy/helm/platform-secrets`.

**Roles and groups (doc 06 s2.1).** Six realm roles, and one group per role that carries it: `investigator`, `mlro`, `analyst`, `validator`, `admin`, `auditor`
and `grp_investigator`, `grp_mlro`, `grp_analyst`, `grp_validator`, `grp_admin`, `grp_auditor`. Applications take rights from the groups: the token has a
`groups` claim with the plain group names (no leading slash).

**Users (doc 06 s2.4: nine users, two each for the roles that need four eyes).** The document gives the counts, not the names; these names are mine.

| User | Group | Password: key in Secret `keycloak-users` |
|---|---|---|
| `investigator1`, `investigator2` | `grp_investigator` | `PW_INVESTIGATOR1`, `PW_INVESTIGATOR2` |
| `analyst1`, `analyst2` | `grp_analyst` | `PW_ANALYST1`, `PW_ANALYST2` |
| `admin1`, `admin2` | `grp_admin` | `PW_ADMIN1`, `PW_ADMIN2` |
| `mlro1` | `grp_mlro` | `PW_MLRO1` |
| `auditor1` | `grp_auditor` | `PW_AUDITOR1` |
| `validator1` | `grp_validator` | `PW_VALIDATOR1` |

Each has the e-mail `<user>@aml.local`. To read a password (it is printed: use a private terminal):

```bash
kubectl -n platform get secret keycloak-users -o jsonpath="{.data.PW_ANALYST1}" | base64 -d
kubectl -n platform get secret keycloak-admin -o jsonpath="{.data.password}" | base64 -d      # admin of the master realm
```

**Clients.**

| Client | Kind | Secret key in `keycloak-clients` |
|---|---|---|
| `spark-history` | Browser login (authorization code with PKCE), redirect `https://spark-history.aml.localhost/oauth2/callback`; adds the `groups` claim | `CLIENT_SPARK_HISTORY` |
| `svc-pipeline`, `svc-detect`, `svc-screen`, `svc-case`, `svc-eval`, `svc-mlops`, `svc-metadata`, `svc-history` | Machine identity of doc 06 s2.2: client credentials only, no browser login | `CLIENT_SVC_PIPELINE`, `CLIENT_SVC_DETECT`, `CLIENT_SVC_SCREEN`, `CLIENT_SVC_CASE`, `CLIENT_SVC_EVAL`, `CLIENT_SVC_MLOPS`, `CLIENT_SVC_METADATA`, `CLIENT_SVC_HISTORY` |

Nothing uses the `svc-*` clients yet: MinIO still uses its own access keys, and no job asks Keycloak for a token. They exist because doc 06 s6.3 defines them.

## Realm `platform`

For the people who operate the platform, not for the AML data. Argo CD is the first application that signs in here; Grafana or others would follow. File:
`deploy/helm/keycloak/files/platform-realm.json`. It is separate from `aml` so that a second project (credit lifecycle, say) can have its own realm while
the operators of the platform stay in one place: Argo CD trusts a single OIDC provider.

| User | Group (and role) | Password: key in Secret `keycloak-users` |
|---|---|---|
| `platformadmin1` | `grp_platform_admin` (`platform_admin`) | `PW_PLATFORMADMIN1` |
| `platformviewer1` | `grp_platform_viewer` (`platform_viewer`) | `PW_PLATFORMVIEWER1` |

| Client | Kind | Secret key in `keycloak-clients` |
|---|---|---|
| `argocd` | Browser login of the Argo CD UI (authorization code with PKCE), redirect `https://argocd.platform.localhost/auth/callback`; adds the `groups` claim | `CLIENT_ARGOCD` |
| `argocd-cli` | `argocd login --sso`: a public client with PKCE, redirect `http://localhost:8085/auth/callback`, no secret | none |

Rights are not set here: Argo CD maps the groups to its roles (`deploy/values/argocd/values.yaml`, `configs.rbac`).

## Limits to know

- **A realm is imported once.** `--import-realm` skips a realm that already exists, so an edit to `aml-realm.json` does not reach a running Keycloak. Make the change
  in the admin console, or delete the realm there and restart the pod so that it is imported again (users then get their passwords from the Secret again).
- **Rotating a password.** Changing a key in `keycloak-users` changes nothing in Keycloak either; change the password in the console.
- **Start-up is slow** because the stock image builds the server at every start. A pre-built image (`start --optimized`) would cut it to seconds.
- **Brute-force protection** is on (five failures lock the user for a while), and the realm records sign-in events in the pod log (doc 06 s8.2 plans an export to `aml-audit`).

## Clients made after the first start

The realm file is imported only once, so a client added later goes into `provisionClients` in `values.yaml`, not into the realm file
and not by hand. The chart's provisioner Job (`templates/provisioner.yaml`, PostSync) creates or updates each listed client after
every sync: it reads the client secret from a Secret of the owning application, which grants the ServiceAccount
`keycloak-provisioner` `get` on that one Secret. It also adds the listed default client scopes, and gives the service account
exactly the listed client roles. No other client is touched.

- `access-console` (doc 14 s7): its service account reads users, groups and clients (`view-users`, `query-groups` and
  `view-clients` of `realm-management`). It needs the client scope `kc-admin-api`, because Keycloak 26.8 accepts a token on its
  admin API only with that audience. It also has a `groups` protocol mapper, plain group names in the ID token, which the sign-in of its pages
  reads (`protocolMappers`; the provisioner creates or updates a mapper by name and never removes one).
  `postLogoutRedirectUris` lists `https://access.aml.localhost/ui`, where "sign out" sends the user back: Keycloak refuses a
  logout to a page that is not listed ("Invalid redirect uri"), and the default `+` allows only the redirect URIs (the
  callback).
