# Unity Catalog

The catalog of the lakehouse (`catalog.schema.table`, doc 08 section 3.5): Unity Catalog OSS **0.8.0**, with the rights decided by OPA (`../opa/README.md`).
Chart: the official `unitycatalog-chart` 0.8.0 from Docker Hub (OCI, `registry-1.docker.io/unitycatalog`), image `unitycatalog/unitycatalog:v0.8.0`.
Application `deploy/argocd/apps/unity-catalog.yaml` (project `aml`, namespace `aml`, wave 5, release name `unitycatalog`). Three sources: the chart, this repo as `ref: values`, and
`deploy/k8s/unity-catalog/` (the ConfigMap `unity-catalog-trust`).

| What | Value |
|---|---|
| Address from outside | https://unity-catalog.aml.localhost/api (the API; the web UI is `../unity-catalog-ui/README.md`, on the same host) |
| Address inside the cluster | `http://unitycatalog-server.aml.svc:8080` |
| Database | PostgreSQL, database and role `unitycatalog` in `postgres.platform.svc` (password: Secret `unity-catalog-db`) |
| Sign-in | Keycloak realm `aml`, client `unity-catalog` (Secret `unity-catalog-oauth`); token signing key: Secret `unity-catalog-jwt-key` |
| Rights | OPA: `server.authorization.provider=opa`, `decision-url=http://opa.aml.svc:8181/v1/data/aml/uc/decision` |
| Files | `values.yaml` (ours), `upstream-values.yaml` (the untouched defaults of the chart, checked by CI; regenerate after a version bump, never edit) |

## How a request is decided

1. A person signs in to Keycloak and a job gets a token for its own client (`svc-detect`, ...). The client sends it to UC (`POST /api/1.0/unity-control/auth/tokens`, `oauth.exchangeForUcToken=true` in Spark)
   and gets a UC token. UC checks the signature and the issuer, then picks the **registered user** whose `email` is in the token. The users are in `values.yaml`: nine people
   (`analyst1@aml.local`, ...) and the eight machine identities (`svc-detect@aml.local`, ...); the service account of each `svc-*` client has that email in Keycloak.
2. For each privilege the call needs (`USE_CATALOG`, `USE_SCHEMA`, `SELECT`, ...), UC asks OPA, which answers from `deploy/helm/opa/files`. OPA down or slow: UC answers 503; it never falls back to its own grants.
3. The native grant commands still write records but change nothing. To change a right, edit `deploy/helm/opa/files/data.json` in a pull request.

The bootstrap admin `admin` (token printed by `bin/uc-admin-token` in the pod, or signed with the key in `unity-catalog-jwt-key`) may do everything; it creates the catalogs.
The catalogs and schemas are created by the script above.

## Checked on 13 Dec 2026 (through the ingress, with real Keycloak tokens)

Two throwaway catalogs `aml_ibm` and `aml_labels` were created by the admin, tested, and deleted. Each identity signs in with the client credentials of its own `svc-*` client and exchanges the token at UC:

| Identity | Sees | Result |
|---|---|---|
| `svc-detect` | `aml_ibm` only; the schemas of `aml_labels` come back empty; cannot create a catalog (403) | doc 06 T2 holds at the catalog level |
| `svc-pipeline` | `aml_ibm` and `aml_labels` | as in doc 06 s4.2 (labels W) |
| `svc-metadata` | both (READ_METADATA) | |
| `svc-history` | nothing | |
| OPA stopped | create a catalog: 503; list catalogs: empty | fails closed (doc 06 T20) |

**People** (checked on 14 Dec 2026 with the flow of the web UI: PKCE, Keycloak login form, token exchange to a session cookie): `analyst1` sees all five catalogs; `investigator1` sees none;
`admin1` sees none, because `BROWSE` only shows with `include_browse=true`, which the upstream UI does not send. The other roles are covered by the OPA tests only.
On 23 Dec 2026 the API with `include_browse=true` gave `admin1` the five catalogs, their schemas and tables, each marked `browse_only` (reading a table: 403); our UI now sends it
(`../unity-catalog-ui/README.md`), so the admin role browses the names without reading data (doc 06 s3).

## Catalogs, schemas and MinIO

The PostSync Job of `deploy/helm/uc-bootstrap` (the third source of the Application) creates, from `deploy/helm/uc-bootstrap/files/catalog.json`, the storage credential `minio-uc` (MinIO user `svc-uc`), the external locations `aml-bronze`, `aml-lake`, `aml-labels`,
`aml-config` (endpoint `http://minio.aml.svc.cluster.local:9000`, path style), the catalogs of doc 08 section 4.3 and their schemas, after every sync. It is idempotent and deletes nothing. It signs in with an admin token that it signs with `unity-catalog-jwt-key`, with the claims of `bin/uc-admin-token`, and runs as the ServiceAccount `svc-uc`: the admission policy lets that one read the key `svc-uc` of `minio-users`, and it needs no Kubernetes API.

- `svc-uc` can only ask where a bucket is. UC hands clients the endpoint but **no key** (`static-key-vending=endpoint-only`): each job keeps using its own MinIO key, so MinIO stays the hard boundary.
- Tables are to be **external** tables at `s3://<bucket>/<schema>/<table>/<source>` (labels: `s3://aml-labels/<table>/...`), which is what the MinIO policies are written for. No managed storage root is set.
- Secrets: `unity-catalog-encryption-key` encrypts the MinIO key in the database (changing it makes the credential unreadable).
- Tables come from the data contracts: the DAG `schema_apply` (identity `svc-schema`) registers them (`contracts/README.md`). `bronze.tx_log` and `bronze.trans` exist and are empty.

## Things that are easy to get wrong

- **The init container of the chart downloads its tools at every start** and ignores a failed download. After a restart of the cluster this left empty `server.properties` and
  `hibernate.properties` (`jdbcUrl is required` in `upgrade-schema`). `values.yaml` gives it an image that already has `envsubst` and `curl`; keep that when bumping the chart.
  The job that creates the users downloads packages too, but it runs on a sync only and retries.
- **`keycloak.platform.localhost` is the pod itself unless CoreDNS is patched**, and the server must fetch the signing keys from the address in `iss`. Run `deploy/scripts/patch-coredns.sh` once per cluster:
  it adds a `rewrite` rule to the ConfigMap `coredns` so that `*.aml.localhost` and `*.platform.localhost` resolve to Traefik from every pod (Spark jobs need the same to ask Keycloak for a token).
  The server must also trust the local CA, and the chart has no `env` value, so `values.yaml` replaces the start command: it builds a trust store with our CA (`/trust/ca.crt`, ConfigMap
  `unity-catalog-trust`) and sets `JAVA_TOOL_OPTIONS`. (A hosts file for the JVM, `jdk.net.hosts.file`, was tried first: the JVM then resolves *only* the names in that file, so Postgres and OPA stopped resolving.)
- **`audiences: "*"`** switches the audience check off, because Keycloak puts no audience for UC in these tokens. The issuer is still exact and the user must be registered, and the right still comes from OPA.
  A client that can mint tokens in realm `aml` could get a UC token for a user whose email it holds; adding an audience mapper and the audience `unity-catalog` closes it.
- **The realm is imported once.** The client `unity-catalog` and the emails of the service accounts are in `aml-realm.json`, and were also created in the running Keycloak with `kcadm.sh`
  (`deploy/values/keycloak/README.md`).
- **The database exists only if it was created.** The init script of PostgreSQL runs on an empty data directory only; on a running cluster create it by hand (role and database `unitycatalog`, password from `postgres-users`).
- **The token key is generated once** by `deploy/helm/platform-secrets`. With `jwtKeypairSecret.create: true` the chart would make a new one on every render under Argo CD and all tokens would stop working.
- **Spark needs the patched connector** (`deploy/images/spark`): the released 0.2.0 expects temporary S3 keys and this server gives only the endpoint (`awsCredentials` is null). With the patch, reading and writing a table through UC works (doc 08 s3.5);
  a job built with `spark_application(catalogs=[...])` signs in by itself (client credentials of its identity, Secret `uc-clients`), so no token is written in the job.
