# PostgreSQL

The one instance of doc 08 section 4.1 ("one instance, several databases"). Chart `deploy/helm/postgres` (ours: one StatefulSet, 5 Gi volume on
`hostpath`), Application `deploy/argocd/apps/postgres.yaml` (wave 3), image `postgres:17-alpine`. Inside the cluster: `postgres.platform.svc:5432` (namespace `platform`). There is no Ingress.

| Database | Role | Used by | Password: key in Secret `postgres-users` |
|---|---|---|---|
| `keycloak` | `keycloak` | Keycloak | `keycloak` |
| `aml_access` | `aml_access` | AML Access Console (doc 14) | none: Secret `aml/access-console-db`, made by the console chart (provisioner Job) |
| `aml_ops` | `aml_ops`, without a login | The operational store of doc 03: the schema `model_gov`, the approval of models (doc 07 s4). The logins `model_developer`, `model_mlops` and `model_validator` (the access console) may take one role each | `aml/model-gov-db`, a key for each login |

The superuser is `postgres`; its password is the key `password` of the Secret `postgres-admin`. Both Secrets come from `deploy/helm/platform-secrets` and are not in Git.

- **Adding a database.** The init script runs only on an empty volume. For a database that MLflow, Airflow and the others need later, create the role and the database
  by hand once (`kubectl -n platform exec -it postgres-0 -- psql -U postgres`), and add the password to `postgres-users`; add the name to `databases` in `values.yaml` only so that a rebuilt volume creates it too.
- **The provisioner Job** (`templates/provisioner.yaml`, PostSync) makes every database listed under `provision` in `values.yaml`, after every sync and without touching the StatefulSet: a new database is a pull request, not psql by hand. Its password is read from a Secret of the owning application, which grants the ServiceAccount `postgres-provisioner` `get` on it. `aml_access` is made this way.
- **A schema in Git.** The same Job runs every `files/<database>.<schema>.sql` of the chart, before the logins, in one transaction and as the superuser: it makes the database, owned by a role of its name that cannot sign in. Each file must do nothing the second time. `aml_ops.model_gov.sql` is the first.
- **The volume** is a `hostpath` claim: its size is not enforced and it cannot be expanded. It is the only copy of the data; doc 08 s9 plans a daily `pg_dump` to a disk outside the cluster.
- **The pod starts as root** and drops to the `postgres` user after fixing the ownership of the volume, which a Docker Desktop hostPath volume needs.
