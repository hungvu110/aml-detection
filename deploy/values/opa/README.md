# OPA (authorization module)

The single point that decides who may do what on the catalog (doc 06 section 3: "OPA is the only place that decides rights on data and on the catalog").
Chart `deploy/helm/opa` (ours), Application `deploy/argocd/apps/opa.yaml` (project `aml`, namespace `aml`, wave 4), image `openpolicyagent/opa:1.23.2-static`.
Service `opa.aml.svc:8181`, inside the cluster only: the decision API has no sign-in, so it has no Ingress (the probes of Kubernetes use `/health` on port 8282, which `authz.rego` allows).

| File | What |
|---|---|
| `deploy/helm/opa/files/uc.rego` | Package `aml.uc`: the question that Unity Catalog 0.8 sends (`principal.email`, `privilege`, `resource`) and the answer `{"allow": bool}` |
| `deploy/helm/opa/files/authz.rego` | Package `system.authz`: the API of OPA accepts only `POST /v1/data/aml/uc/decision`, so no pod can add a policy or change the data |
| `deploy/helm/opa/files/data.json` | `grants` (Keycloak users or groups, catalogs, schema or `*`, tables, columns, privileges), `fixed_denies`, `bootstrap_admin` and `console_lookup`: the seed of the console's version 1 and what stays in Git (doc 14 s16.7, s16.8) |
| `deploy/helm/opa/tests/uc_test.rego` | 24 tests that read the real `data.json`; they include doc 06 T2 (`svc-detect` cannot see `aml_labels`) |

Run the tests: `docker run --rm -v "$PWD/deploy/helm/opa:/w:ro" openpolicyagent/opa:1.23.2 test /w/files /w/tests -v` (CI runs them in the workflow `deploy`).

How UC asks: for each privilege it needs, one call to `POST /v1/data/aml/uc/decision` with `{"input": {principal, privilege, resource}}`, and it takes `result.allow`.
A listing is one call per item. If OPA fails or times out, UC never falls back to its own grants (doc 06 test T20): a create or a read of one object answers 503, and a listing comes back empty (checked by stopping OPA).

What the rules say, in short:

- `svc-schema` (tables from the contracts) has `CREATE_TABLE`, `READ_METADATA` and, on the four storage locations (`location_grants`), `CREATE_EXTERNAL_TABLE`; no `SELECT`, no `MODIFY`.
- The bootstrap admin of Unity Catalog (`admin`) may do everything. Nobody else gets `OWNER`, `MANAGE`, `CREATE_CATALOG` or any right on the metastore.
- A user sees a catalog (`USE_CATALOG`) or a schema (`USE_SCHEMA`) only if some grant to them or to one of their groups reaches data below it. `BROWSE` and `READ_METADATA` alone do not.
- `SELECT`, `MODIFY` and the others need a grant that covers the catalog and the schema (`"schema": "*"` covers all of them).
- The grants are doc 06 section 4 at the level of a schema: `svc-detect` has `silver` read, `features` read and write, `gold` write, and nothing on `aml_labels`;
  `analyst` has `aml_labels` read; `admin` can only `BROWSE`; `investigator` has nothing here (all of their work is in Postgres).

**What is not here.** Column masks and row filters (UC cannot carry them; the Spark extension will, doc 06 section 6.6) and the 8-week holdout. `data.json` is kept by hand until
the generator of doc 06 section 7 writes it from `policy.yaml` and the Keycloak groups; the emails are those of the realm `aml` (`<user>@aml.local`, and `<identity>@aml.local` for the machines).
Anyone who reaches port 8181 can ask the one question and learn what a user may do; nobody can change the policy or the data through that port (`authz.rego`), only the ConfigMap, that is Git, can.

The decision log is written as JSON lines to the pod log (`kubectl -n aml logs deploy/opa`). With the console's bundle, OPA also sends every decision to the AML Access Console every 5 to 10 s (`POST /logs`, with the same bearer token as the bundle), and its status (`POST /status`: the revision it runs). The console keeps the decisions 90 days for its Decision audit page and for guard G2 (doc 14, phase 4a). When the console is down, OPA keeps up to 8 MiB of decisions and sends them later. The long-term copy in `aml-audit` comes later.
