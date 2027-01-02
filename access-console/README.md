# aml-access-console

The policy admin of OPA (doc 14). Phase 1: the versions of the policy data in Postgres `aml_access`, served to OPA as a
signed bundle at `/bundles/aml-policy.tar.gz`. Own dependencies and image, like `serving/`.

    uv run --package aml-access-console --extra dev pytest access-console
    ACCESS_CONSOLE_TEST_PG=postgresql://... uv run --package aml-access-console --extra dev pytest access-console   # also the Postgres tests

In the cluster nothing is run by hand (doc 14 s8): Argo CD applies `deploy/helm/access-console`. With `keycloak.identitySync` (on), the members of each role are read from Keycloak every 60 s (doc 14 s7), as the client `access-console` that the Keycloak chart's provisioner makes. Its hook Job fills the Secrets
(`init-secrets`), the Postgres chart's provisioner makes the database `aml_access`, and the console imports version 1 from
`data.json` of the ConfigMap `opa-policy` by itself when it has no version.

    uv run --package aml-access-console python access-console/e2e/opa_e2e.py        # real OPA containers; needs docker and PG* of a throwaway database
    uv run --package aml-access-console python access-console/e2e/keycloak_e2e.py   # plus a real Keycloak (the image of the chart)

OPA also sends its decision logs (`POST /logs`) and status (`POST /status`) to the console, with the bundle's bearer token;
the console keeps the decisions of Unity Catalog 90 days in `decision_log`, for the Decision audit page and guard G2 (phase 4a).
Every hour it copies the versions, the events and the decisions to the bucket `aml-audit` (object lock, GOVERNANCE, 5 years) as
its own MinIO user `access-console`, which may only put objects there (`audit_export.py`; doc 14 s8).

    uv run --package aml-access-console --extra dev python access-console/e2e/audit_e2e.py   # a real MinIO, the chart's image and policy

The pages (doc 14 s9): https://access.aml.localhost, signed in with Keycloak. Only `grp_admin` and `grp_auditor` get in, `grp_mlro` to the access review only (phase 4b), and `grp_validator` to the approval of models only (`/ui/models`, doc 07: `web/models.py`); the
Ingress opens only `/`, `/ui` and `/auth`.
