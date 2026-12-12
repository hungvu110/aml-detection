# Keycloak

The identity provider of the platform (doc 06 section 6.3, decision D1): one realm, human users grouped by role, one client per
machine identity. Chart `deploy/helm/keycloak` (ours), Application `deploy/argocd/apps/keycloak.yaml` (wave 4), image
`quay.io/keycloak/keycloak:26.8.2`. Its metadata is in the database `keycloak` of the one PostgreSQL instance (`../postgres/README.md`).

- Public address: **https://keycloak.aml.localhost** (Traefik, the wildcard certificate of `deploy/scripts/create-tls.sh`; trust the AML CA, see
  `../minio/README.md`, section HTTPS). Inside the cluster: `http://keycloak.aml.svc:8080`.
- Admin console: https://keycloak.aml.localhost/admin, realm `master`, user `admin`.
- The first start builds the server and imports the realm, which takes one to two minutes; the pod is not ready before that.

## Realm `aml`

The realm is the file `deploy/helm/keycloak/files/aml-realm.json`. It holds no password and no secret, only `${NAME}` placeholders that Keycloak
fills from the environment when it imports the realm. The values live in Kubernetes Secrets made by `deploy/scripts/create-secrets.sh`.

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
kubectl -n aml get secret keycloak-users -o jsonpath="{.data.PW_ANALYST1}" | base64 -d
kubectl -n aml get secret keycloak-admin -o jsonpath="{.data.password}" | base64 -d      # admin of the master realm
```

**Clients.**

| Client | Kind | Secret key in `keycloak-clients` |
|---|---|---|
| `spark-history` | Browser login (authorization code with PKCE), redirect `https://spark-history.aml.localhost/oauth2/callback`; adds the `groups` claim | `CLIENT_SPARK_HISTORY` |
| `svc-pipeline`, `svc-detect`, `svc-screen`, `svc-case`, `svc-eval`, `svc-mlops`, `svc-metadata`, `svc-history` | Machine identity of doc 06 s2.2: client credentials only, no browser login | `CLIENT_SVC_PIPELINE`, `CLIENT_SVC_DETECT`, `CLIENT_SVC_SCREEN`, `CLIENT_SVC_CASE`, `CLIENT_SVC_EVAL`, `CLIENT_SVC_MLOPS`, `CLIENT_SVC_METADATA`, `CLIENT_SVC_HISTORY` |

Nothing uses the `svc-*` clients yet: MinIO still uses its own access keys, and no job asks Keycloak for a token. They exist because doc 06 s6.3 defines them.

## Limits to know

- **The realm is imported once.** `--import-realm` skips a realm that already exists, so an edit to `aml-realm.json` does not reach a running Keycloak. Make the change
  in the admin console, or delete the realm there and restart the pod so that it is imported again (users then get their passwords from the Secret again).
- **Rotating a password.** Changing a key in `keycloak-users` changes nothing in Keycloak either; change the password in the console.
- **Start-up is slow** because the stock image builds the server at every start. A pre-built image (`start --optimized`) would cut it to seconds.
- **Brute-force protection** is on (five failures lock the user for a while), and the realm records sign-in events in the pod log (doc 06 s8.2 plans an export to `aml-audit`).
