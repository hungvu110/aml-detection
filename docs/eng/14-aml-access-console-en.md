# AML Access Console — a policy admin UI for OPA

Status: **phase 1 built** (24 Dec 2026). The console (`access-console/`) keeps the versions in Postgres, and OPA takes `roles`, `grants` and `location_grants` from its signed bundle (`bundle.enabled` in `deploy/values/opa/values.yaml`). Version 1 is the former `data.json`. Phases 2 to 5 are still a design. Section 13 lists what changes in the repo and in other documents, and section 15 what was decided and verified.

OPA has no admin interface. Today the rights it decides (who may use which catalog, schema and table in Unity Catalog) are a JSON file that is edited by hand and reaches OPA through a pull request. This document designs a small web console, in the spirit of the Apache Ranger admin: an authorized person edits a right and it takes effect within seconds, without a pull request, and every change is versioned and audited. Users, groups and clients come from Keycloak.

Quick guide: section 1 says why, 2 the scope, 3 what exists today, 4 the requirements, 5–7 the architecture, how a change takes effect and where identities come from, 8 the data, 9 the screens, 10 the rights inside the console and its guards, 11 failure modes, 12 security, 13 the impact on other documents, 14 phases and acceptance tests, 15 decisions and open questions.

## 1. Why

Ranger gives an admin one screen to say who may do what on which resource, takes users and groups from the directory, pushes changes to every engine within about 30 seconds and keeps an audit of decisions. Open-source OPA has none of that: it is an engine that loads Rego rules and data and answers questions. Commercial products put a UI on top of OPA, but they are cloud services; OPAL only distributes data and has no policy editor. A small console of our own fits this project better.

| Ranger | AML Access Console |
|---|---|
| Admin UI: policies per service and resource | Policies page per catalog, schema and table (section 9) |
| Usersync from LDAP or AD | Identity sync from Keycloak: groups and clients (section 7) |
| Plugins poll the admin about every 30 s and cache the policy | OPA pulls a signed bundle every 5–10 s and keeps the last good one (section 6) |
| Policy versions and an audit of admin actions | Immutable versions, diff, rollback, change log with a reason (section 8) |
| Access audit (Solr) | OPA decision logs into the console (90 days) and `aml-audit` (5 years) |
| Delegated admin per resource | Phase 5, optional |
| Masking and row-filter policies | When the Spark extension exists (document 06, section 6.6); the data model leaves room |
| Deny and exception policies | Not in version 1: the Rego is default deny with allow grants only |

## 2. Scope

The console manages **the data that OPA uses to decide rights on the catalog**. It does not manage the other layers of document 06.

| In the console | Stays where it is | Why |
|---|---|---|
| Grants: role → catalogs → schema → privileges | | The part that changes most often and that people ask for |
| Location grants (external locations) | | Same decision point (OPA) |
| Role ↔ Keycloak group or client mapping | | Needed to turn a role into a list of users |
| | Rego rules (`uc.rego`, `authz.rego`): Git, pull request | They are code; a wrong rule opens everything |
| | The bootstrap (break-glass) admin: Git | The console must never be able to lock everyone out |
| | Group membership: edited in Keycloak | The console only reads Keycloak |
| | MinIO policies of machine identities: Git (document 06) | The hard barrier must stay reviewed code |
| | Postgres roles and RLS, four-eyes rules, Airflow and MLflow rights | Not decided by OPA |

## 3. Today

- OPA runs `uc.rego` and `authz.rego` and one data file, `deploy/helm/opa/files/data.json`, all from a ConfigMap. A change is a pull request; the ConfigMap checksum restarts OPA.
- `data.json` holds `bootstrap_admin`, `roles` (15 roles: 6 for people and 9 `svc-*`, each a list of e-mails), `grants` (38 rows) and `location_grants` (1 row).
- The e-mails in `roles` are written by hand. Adding a user to `grp_analyst` in Keycloak does not give them the `analyst` rights until someone edits `data.json`.
- Unity Catalog asks OPA one question per privilege (`POST /v1/data/aml/uc/decision`) and sends only the user's e-mail, never groups. `authz.rego` allows only that question, `/health` and `/metrics`: nobody can write into OPA through its API.
- Document 06 plans a generator from `access/policy.yaml` (section 7.1) and an `access_sync` DAG; neither exists yet.

## 4. Requirements

| # | Requirement |
|---|---|
| R1 | A change takes effect in OPA at most 10 s after Apply |
| R2 | Only `grp_admin` edits; `grp_auditor` sees everything but changes nothing; nobody else gets in |
| R3 | Users, groups and clients come from Keycloak; the console never writes to Keycloak |
| R4 | Every change records who, when, why and the diff; versions are immutable; rollback creates a new version |
| R5 | A change is checked before Apply: format, the golden questions (section 10) and the guards |
| R6 | OPA keeps deciding with the last good policy when the console, Postgres or Keycloak is down |
| R7 | No write path into OPA's API: OPA pulls, and the bundle is signed |
| R8 | Rego rules and the break-glass admin stay in Git and go through pull requests |
| R9 | An access checker answers "may user X do P on resource Y" on the live policy and on a draft |
| R10 | Decisions are searchable, and each records the policy version that made it |
| R11 | One pod, at most 200 MiB of RAM (the host is short of memory, document 08) |
| R12 | Works with Unity Catalog today and leaves room for the Spark extension's column and row rules |

## 5. Architecture

![console architecture](../images/console-01-architecture-en.png)

*Figure 1: the console holds the policy data in Postgres and serves it to OPA as a signed bundle; OPA pulls it, keeps the last good one, and sends its decision logs back. Rego and the break-glass admin still come from Git.*

| Component | Role |
|---|---|
| AML Access Console | One FastAPI service with server-rendered pages (HTMX): editor, checks, identity sync, bundle server, decision log receiver |
| Postgres, database `aml_access` | The policy data: versions, change log, role mapping, the identity snapshot, decision logs (90 days). On the shared Postgres, so `deploy/scripts/backup.sh` covers it |
| Keycloak, realm `aml` | Sign-in to the console (OIDC with PKCE) and the source of users, groups and clients, read by a client with read-only roles |
| Unity Catalog | Asks OPA, as today. The console also lists catalogs, schemas and tables from it for the resource picker (read only) |
| OPA | Loads Rego from the ConfigMap and the data from the bundle; answers Unity Catalog; sends decision logs to the console |
| MinIO `aml-audit` | Long-term copy of the change log and the decision logs (object lock, 5 years, as in document 06) |

Why the console serves a bundle rather than writing to OPA: OPA's API stays closed (`authz.rego` unchanged), OPA keeps working when the console is down, and every OPA replica gets the same version.

## 6. How a change takes effect

![how a change takes effect](../images/console-02-change-flow-en.png)

*Figure 2: from editing a grant to the first decision that uses it. Steps 4 to 8 take at most 10 s.*

1. The admin edits a grant. The draft records the version it is based on (41).
2. The console checks the draft: the format, the golden questions evaluated with `opa eval` against the draft, and the guards of section 10. If a check fails, Apply stays disabled.
3. It shows the diff and the impact in plain words, such as "2 users gain SELECT on `aml_ibm.gold`".
4. The admin presses Apply and gives a reason (required).
5. In one transaction the console writes version 42 and the change log. If version 42 already exists (another admin applied first), the Apply is refused and the admin re-opens the draft on the new version.
6. It builds the bundle, signs it and computes a new ETag.
7. OPA asks for the bundle every 5–10 s with `If-None-Match`; the console answers 304 while nothing changed.
8. OPA gets the new bundle, checks the signature and activates it. A bundle that fails the check is rejected, and OPA keeps version 41.
9. The next question from Unity Catalog is decided with version 42.
10. The decision log of that question carries the bundle revision `v42`.

**Rollback** applies an older version again; it becomes version 43, and nothing is deleted. **Faster than 5 s:** OPA supports long polling of bundles (`long_polling_timeout_seconds`); the console can add it later to bring the delay under a second.

## 7. Identities from Keycloak

![identity sync](../images/console-03-identity-sync-en.png)

*Figure 3: Keycloak groups and clients become the lists of e-mails per role that the Rego reads.*

- A role is mapped to one source: a Keycloak group (`analyst` ← `grp_analyst`) or a client whose service-account user stands for a machine identity (`svc-pipeline` ← client `svc-pipeline`, e-mail `svc-pipeline@aml.local`).
- The console reads Keycloak every 60 s and when someone presses "Sync now", through the client `svc-access-console` with the read-only roles `view-users`, `query-groups` and `view-clients` of the `realm-management` client.
- The result goes into the next bundle as `data.roles`, in the same shape as today, so the Rego does not change. A membership change reaches OPA at most about 70 s later.
- Disabled users are left out. A group with no mapping is listed and ignored. Changes to the mapping are versioned like grants.
- If Keycloak cannot be reached, the console keeps the last membership, shows its age in a banner and raises an alert after 30 minutes.

## 8. Data

Database `aml_access`, owned by the console's own Postgres role:

| Table | Holds |
|---|---|
| `policy_version` | `version` (integer, increasing), `created_at`, `created_by`, `reason`, `based_on`, `content` (JSONB: roles, grants, location grants), `content_sha256`. Triggers refuse UPDATE, DELETE and TRUNCATE (built in phase 1) |
| `change_event` | One row per Apply, rollback or sync: who, when, kind, diff, the warnings shown. Append-only too (built in phase 1) |
| `identity_snapshot` | The last membership read from Keycloak and when |
| `decision_log` | OPA decisions: time, principal, privilege, resource, result, bundle revision. Kept 90 days, then dropped (the copy in `aml-audit` stays) |

The bundle is a tar file with one `data.json` and a `.manifest`:

```json
{"revision": "v42", "roots": ["roles", "grants", "location_grants"]}
```

The roots name the three keys that the bundle owns; `bootstrap_admin` and the Rego stay outside them, in the ConfigMap. OPA's configuration (in `deploy/helm/opa`):

```yaml
services:
  console:
    url: http://access-console.aml.svc:8080
    credentials:
      bearer:
        token_path: /var/run/secrets/opa/console-token/token   # Secret access-console-opa-token, never in Git
bundles:
  aml-policy:
    service: console
    resource: bundles/aml-policy.tar.gz
    persist: true                    # reload the last bundle after a restart, even with the console down
    polling: {min_delay_seconds: 5, max_delay_seconds: 10}
    signing: {keyid: console}
keys:
  console: {algorithm: RS256}        # the key itself: --set-file=keys.console.key=<public_key.pem of Secret opa-bundle-key>
persistence_directory: /var/opa      # a small volume (PVC opa-bundles), so a new pod finds the last bundle
```

This is `deploy/helm/opa/files/bundle.yaml`, used when `bundle.enabled` is true in the chart's values. Decision logs stay in the pod log until phase 4, which sends them to the console. The private signing key is in the Secret `access-console-signing-key`, and its public half in `opa-bundle-key`, the only one that OPA mounts. Both are made inside the cluster, as described below, so the public key cannot be committed in advance.

**Everything goes through the charts.** Nothing is run by hand against the cluster; Argo CD applies these from Git:

- *Secrets.* The console chart creates its four Secrets empty: the signing key, the public key, the OPA token and the database password. A hook Job (`aml-access-console init-secrets`, before the Deployment) fills the keys that are missing and never replaces one. Its ServiceAccount may only get and patch those four Secrets: no `create`, so it cannot mint a token for another ServiceAccount. The Argo CD Application ignores their `data`, so a sync never empties them.
- *Database.* The Postgres chart has a provisioner Job (PostSync) for the databases listed under `provision` in `deploy/values/postgres/values.yaml`. It reads the password from the owning application's Secret; the console chart grants it `get` on that one Secret. It then makes the role and the database idempotently, without touching the StatefulSet.
- *Version 1.* The console imports it by itself at start, from `data.json` of the ConfigMap `opa-policy`, when it has no version yet.

## 9. Screens

![policy screen](../images/console-04-policy-screen-en.png)

*Figure 4: the Policies screen with a draft open. The rows and the draft are an illustration, not the live policy.*

| Page | Shows |
|---|---|
| Policies | Grants of the live version by catalog and schema, filters by role and privilege, a drawer to edit, the checks, the impact and Apply |
| Resources | Catalogs → schemas → tables from Unity Catalog, and for each: who has which right |
| Users & groups | Keycloak users, groups and clients, the role each maps to, the last sync and its age |
| Access check | User + privilege + resource → allow or deny, with the grant that allowed it; on the live version or on a draft |
| History | Versions, who and why, the diff between any two, Rollback |
| Decision audit | Decision logs, searchable by user, resource, result and time |

The top bar always shows the live version and whether OPA has it ("OPA in sync, 3 s ago"), read from OPA's bundle status in the decision logs.

## 10. Rights inside the console and guards

| Who | May |
|---|---|
| `grp_admin` | Everything below, and Apply |
| `grp_auditor` | Read every page; no draft, no Apply |
| Anyone else | Nothing (403 after sign-in) |

Guards run on every draft. G1–G4 block Apply; G5 warns.

| # | Guard | What it does |
|---|---|---|
| G1 | Golden questions | A list of questions with fixed answers, `deploy/helm/opa/tests/golden.json` (34 questions in phase 1, checked by `golden_test.rego` in CI) (for example "`svc-pipeline` may MODIFY `aml_ibm.silver`", "`svc-detect` may not SELECT `aml_labels`"). A draft that changes any answer is refused; changing the list itself goes through a pull request |
| G2 | Machine lockout | Refuses a draft that removes a right a `svc-*` identity used in the last 7 days (from the decision logs), unless the admin confirms the job no longer needs it |
| G3 | Self-grant | An admin cannot add a right to a role they belong to; another admin must do it (separation of duties, document 06 P3) |
| G4 | Break-glass admin | `bootstrap_admin` cannot be changed from the console |
| G5 | Sealed labels | A change that touches `aml_labels` or the holdout shows a red warning, needs a reason and alerts the auditor (Alertmanager → Telegram, document 13); it still takes effect at once |

## 11. Failure modes

| What fails | What happens | Alert |
|---|---|---|
| Console down | OPA keeps the last bundle and keeps answering; nobody can edit | Console down for 5 min |
| Postgres down | The console cannot save; it keeps serving the last built bundle from memory | Postgres alerts that already exist |
| Keycloak down | Membership stays at the last sync; a banner shows its age | Sync older than 30 min |
| Bad or unsigned bundle | OPA rejects it and keeps the previous one | OPA bundle failures (from OPA's metrics) |
| OPA restarts while the console is down | OPA reloads the persisted bundle from its volume | — |
| Cluster stopped abruptly | The console rebuilds the bundle from Postgres at start; OPA uses its persisted copy until then | — |

## 12. Security

- Sign-in with Keycloak (OIDC, PKCE). Session cookie `HttpOnly`, `Secure`, `SameSite=Strict`; a CSRF token on every form.
- The console reads Keycloak with read-only roles and Unity Catalog with a read-only identity; it writes only to its own database and to `aml-audit`.
- OPA authenticates to the console with a bearer token; the console checks it on the bundle and decision log endpoints.
- Bundles are signed (RS256). Someone who can reach the console's port still cannot make OPA load a policy that the console did not sign.
- A NetworkPolicy lets the console reach only Keycloak, Unity Catalog, Postgres and MinIO, and lets only OPA and the Ingress reach the console.
- No secret goes into Git (the repository is public): the private key, the token and the database password are made inside the cluster by the console chart's hook Job (section 8).

## 13. Changes to other documents and to the repo

Once phase 1 is built:

- **Document 06.** Principle P9 ("policy is code") becomes: the Rego, the break-glass admin and the hard barriers (MinIO) are code in Git; OPA's grant data is managed live in the console, with versions and audit. Section 7.1: `access/policy.yaml` no longer produces the OPA data. Section 8: test T17 (drift) compares OPA's active bundle revision with the console's live version.
- **Document 08.** The RAM budget gains the console (about 150 MiB).
- **Repo.** A new service under `access-console/`, a chart `deploy/helm/access-console`, an Argo CD application, an image workflow, the OPA configuration of section 8, a Keycloak client `svc-access-console`, and `data.json` reduced to test data for `opa test`.

## 14. Phases and acceptance tests

Each phase is one or two pull requests, each approved by the owner before merge. Phase 1 goes in two steps, so that OPA never runs without its roles. The first pull request deploys the console with `bundle.enabled: false`, so OPA does not change. The console fills its Secrets, the Postgres chart makes its database, and the console stores today's `data.json` as version 1 by itself. The second pull request sets `bundle.enabled: true`. The new OPA pod becomes ready only once it has activated the bundle, and the old pod answers until then.

| Phase | Content | Accepted when |
|---|---|---|
| 1 | Console core: database, import of today's `data.json` as version 1, signed bundle endpoint; OPA switched to the bundle | The golden questions give the same answers before and after; OPA's bundle revision is `v1`; with the console stopped, Unity Catalog still gets answers |
| 2 | Identity sync and the read-only pages | Adding `analyst3` to `grp_analyst` lets them SELECT `silver` within 70 s; removing them takes it away |
| 3 | Editing, checks, versions, diff, rollback, access check, guards G1–G5 | A new grant works within 10 s; rollback works; each guard has a negative test |
| 4 | Decision audit | A refused query shows up with user, privilege, resource and version within 15 s |
| 5 (optional) | Delegated admin per catalog | A delegated admin can edit only their catalog |

## 15. Decisions and open questions

To be decided by the owner (the recommended choice first):

1. Who may edit: only `grp_admin`, `grp_auditor` read only (recommended); or delegated admins per catalog from the start.
2. Changes that touch labels: take effect at once with a red warning, a reason and an alert to the auditor (recommended, as the owner asked); or need a second admin to approve, which is stricter (document 06 treats labels as a hard boundary, T15).
3. Bundle polling: every 5–10 s (recommended); or 30 s as in Ranger.
4. Guard G3 (self-grant): block (recommended, P3); or only warn.

To verify in phase 1:

- **Verified on 24 Dec 2026** with OPA 1.23 (`access-console/e2e/opa_e2e.py`, also in CI). OPA loads the Rego and `bootstrap_admin` from files and the rest from the bundle at the same time, with the roots of section 8. It accepts the bundle signed by the console. It refuses one signed by another key and then denies everything but the bootstrap admin. The 34 golden questions get the same answers as with `data.json`.
- Whether Unity Catalog caches OPA's answers; if it does, R1 has to count that cache.
- The exact Keycloak role needed to read service-account users of clients.
