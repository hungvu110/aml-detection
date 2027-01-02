# AML Access Console — a policy admin UI for OPA

Status: **phases 1 to 3 built** (24 Dec 2026). The console (`access-console/`) keeps the versions in Postgres, and OPA takes `roles`, `grants` and `location_grants` from its signed bundle (`bundle.enabled` in `deploy/values/opa/values.yaml`); version 1 is the former `data.json`. The members of each role come from Keycloak (phase 2a, section 7), and the pages are at https://access.aml.localhost (phase 2b, section 9). Denies and dated grants are in the Rego (phase 3a, section 16), and admins edit the policy in the console (phase 3b, sections 6 and 10). The Resources page shows the tree of Unity Catalog and who may do what on each node (phase 3c, section 9). The policies are shown and edited as Ranger does (phase 3d, section 9). Phases 4 to 8 are still a design. Section 13 lists what changes in the repo and in other documents, and section 15 what was decided and verified.

OPA has no admin interface. Today the rights it decides (who may use which catalog, schema and table in Unity Catalog) are a JSON file that is edited by hand and reaches OPA through a pull request. This document designs a small web console, in the spirit of the Apache Ranger admin: an authorized person edits a right and it takes effect within seconds, without a pull request, and every change is versioned and audited. Users, groups and clients come from Keycloak.

Quick guide: section 1 says why, 2 the scope, 3 what exists today, 4 the requirements, 5–7 the architecture, how a change takes effect and where identities come from, 8 the data, 9 the screens, 10 the rights inside the console and its guards, 11 failure modes, 12 security, 13 the impact on other documents, 14 phases and acceptance tests, 15 decisions and open questions, 16 the Ranger-like features after phase 1 (deny, end dates, classifications, row filters and column masks, access review).

## 1. Why

Ranger gives an admin one screen to say who may do what on which resource, takes users and groups from the directory, pushes changes to every engine within about 30 seconds and keeps an audit of decisions. Open-source OPA has none of that: it is an engine that loads Rego rules and data and answers questions. Commercial products put a UI on top of OPA, but they are cloud services; OPAL only distributes data and has no policy editor. A small console of our own fits this project better.

| Ranger | AML Access Console |
|---|---|
| Admin UI: policies per service and resource | Policies page per catalog, schema and table (section 9) |
| Usersync from LDAP or AD | Identity sync from Keycloak: groups and clients (section 7) |
| Plugins poll the admin about every 30 s and cache the policy | OPA pulls a signed bundle every 5–10 s and keeps the last good one (section 6) |
| Policy versions and an audit of admin actions | Immutable versions, diff, rollback, change log with a reason (section 8) |
| Access audit (Solr) | OPA decision logs into the console (90 days) and `aml-audit` (5 years) |
| Delegated admin per resource; security zones | Phase 8, optional (section 16.6) |
| Masking and row-filter policies | Phase 6: the Spark extension asking OPA (document 06, section 6.6; section 16.4) |
| Deny and exception policies | Phase 3: denies with exceptions, a deny beats any allow; the hard rules of document 06 are fixed denies in Git (section 16.1) |
| Tag-based policies (Atlas) | Phase 5: the classification of the ODCS contracts (C0 to C6), enforced by fixed denies in Git and a CI gate (section 16.3) |
| Policy validity period | Phase 3: grants with an end date (section 16.2) |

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
| R2 | Only `grp_admin` edits; `grp_auditor` sees everything but changes nothing; `grp_mlro` sees and signs the access review only (phase 4b); `grp_validator` sees the approval of models only, and concludes there (doc 07); nobody else gets in |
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
| R13 | A deny beats any allow; the fixed denies of document 06 cannot be removed from the console |
| R14 | A grant may have an end date and stops at that date without a new version |
| R15 | A policy may name a classification instead of a table; a new table is covered by its classification at once |
| R16 | Masks and row filters apply on every read path in Spark, and any error refuses the query (document 06, T20 to T24) |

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
| MinIO `aml-audit` | Long-term copy of the versions, the change log and the decision logs, written every hour by the console (object lock in GOVERNANCE mode, 5 years, as in document 06; built after phase 4b) |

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

**Built in phase 3b.** The draft is one row per admin in `policy_draft` (section 8): it survives a restart and never reaches OPA. Step 2 runs the official `opa` binary, copied into the console's image from `openpolicyagent/opa:1.23.2-static`, the same OPA as the cluster's. It evaluates `golden_test.rego` (in the image) on `uc.rego` and `bootstrap.json` of the ConfigMap `opa-policy`, mounted at `/policy`, with the draft's data. The questions name the test principals of `data.json`, so they are asked with the members written in the version, not with those read from Keycloak: a principal missing from its group would make a "may not" pass for nothing. They are asked now and again at each future `valid_from` and `valid_until` of the draft, so a grant that starts tomorrow is checked today. If the binary or those files are missing, Apply is refused. The checks run again when Apply is pressed, and Apply takes only the draft that the page showed (its SHA-256 is in the form): an edit made in another tab in between is refused. A date must be strict RFC 3339 (`2027-01-31T00:00:00+07:00`), the form that OPA parses; one that OPA cannot parse would make a grant that never ends. The event of the Apply keeps the reason, the golden result ("38/38"), the G5 flag and the impact lines. A Conflict names the version and the admin that came first.

**Rollback** applies an older version again; it becomes version 43, and nothing is deleted. In the console it is History → "Restore into a draft". The draft takes the grants, location grants and denies of the old version, but the roles and role sources of the live one, since those come from Keycloak. The draft then goes through the same checks and Apply. **Faster than 5 s:** OPA supports long polling of bundles (`long_polling_timeout_seconds`); the console can add it later to bring the delay under a second.

## 7. Identities from Keycloak

![identity sync](../images/console-03-identity-sync-en.png)

*Figure 3: Keycloak groups and clients become the lists of e-mails per role that the Rego reads.*

- **Since step C of s16.7 the policies name Keycloak users and groups**, and the bundle serves the last snapshot's
  `data.users` and `data.groups`, not roles. The role mapping below is how versions before it were read; their entries are
  kept for the history, OPA no longer reads them.
- A role is mapped to one source: a Keycloak group (`analyst` ← `grp_analyst`) or a client whose service-account user stands for a machine identity (`svc-pipeline` ← client `svc-pipeline`, e-mail `svc-pipeline@aml.local`).
- The mapping is `role_sources`, kept with the version but never sent to OPA. At its first start with the sync, the console writes it by the convention of the realm as version 2: role X is group `grp_X`, and `svc-X` is client `svc-X`.
- The console reads Keycloak every 60 s, and when someone presses "Sync now" (phase 2b). It uses its client `access-console`, made by the Keycloak chart's provisioner Job (`provisionClients` in `deploy/values/keycloak/values.yaml`, nothing by hand).
  - The service account of that client holds only the read-only roles `view-users`, `query-groups` and `view-clients` of `realm-management`.
  - It also has the client scope `kc-admin-api`: Keycloak 26.8 accepts a token on its admin API only with that audience.
  - The same client is the sign-in of the pages (phase 2b).
  - A failed read is shown in red on the Overview only while no read has worked since. After a restart of the cluster the console can come up before Keycloak: that first failure is then listed as past, with its time.
  - "Sign out" ends the Keycloak session and comes back to `/ui`, which the client lists in `postLogoutRedirectUris`; Keycloak refuses a page that is not listed.
- The members are kept apart from the versions, in `identity_snapshot`: one row each time they change, with a `sync` event that holds the diff. The history of versions therefore shows only what admins changed.
- Before step C the bundle served the last snapshot as `data.roles`; since step C it serves its users and groups (s16.7). Its revision names both: `v2.m1` is version 2 with snapshot 1. In the end-to-end test against a real Keycloak, a user put into `grp_analyst` got SELECT on `silver` from OPA 8 s later, and lost it 9 s after leaving the group.
- Guards, so that a mistake in Keycloak or a failed read cannot take rights away by itself:
  - If Keycloak cannot be read, nothing is written, and the alert `AccessConsoleSyncStale` fires after 30 minutes.
  - If a mapped group or client is not found, or a service account is disabled, that role keeps its last members, with a flag (`AccessConsoleSyncFlags`).
  - A disabled user, or a user without an e-mail, is left out, with a flag.
  - A result where every role taken from a group is empty, while some had members, is refused as a whole.
- `keycloak.identitySync: false` in the console chart turns the sync off: the bundle then serves the members written in the version.

## 8. Data

Database `aml_access`, owned by the console's own Postgres role:

| Table | Holds |
|---|---|
| `policy_version` | `version` (integer, increasing), `created_at`, `created_by`, `reason`, `based_on`, `content` (JSONB: roles, grants, location grants), `content_sha256`. Triggers refuse UPDATE, DELETE and TRUNCATE (built in phase 1) |
| `change_event` | One row per Apply, rollback or sync: who, when, kind, diff, the warnings shown. Append-only too (built in phase 1) |
| `identity_snapshot` | `seq`, `at`, `membership` (JSONB: role → e-mails), `flags`, `membership_sha256`, `directory` (JSONB: the Keycloak users and groups of s16.7, since step B1; NULL in older rows): one row each time the members, users or groups read from Keycloak change. Append-only (built in phase 2a) |
| `policy_draft` | `editor` (the admin's e-mail, primary key), `based_on`, `content` (JSONB), `updated_at`: one draft per admin, replaced at each edit, removed by Apply or Discard. Not append-only: a draft is not policy (built in phase 3b) |
| `decision_log` | OPA decisions: time, principal, privilege, resource, result, bundle revision. Kept 90 days, then dropped (the copy in `aml-audit` stays); rows are never updated (built in phase 4a) |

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

This is `deploy/helm/opa/files/bundle.yaml`, used when `bundle.enabled` is true in the chart's values. Since phase 4a the same file also sends OPA's decision logs (every 5 to 10 s, `POST /logs`) and its status (`POST /status`) to the console, with the same bearer token; the pod log keeps its copy. The private signing key is in the Secret `access-console-signing-key`, and its public half in `opa-bundle-key`, the only one that OPA mounts. Both are made inside the cluster, as described below, so the public key cannot be committed in advance.

**Everything goes through the charts.** Nothing is run by hand against the cluster; Argo CD applies these from Git:

- *Secrets.* The console chart creates its four Secrets empty: the signing key, the public key, the OPA token and the database password. A hook Job (`aml-access-console init-secrets`, before the Deployment) fills the keys that are missing and never replaces one. Its ServiceAccount may only get and patch those four Secrets: no `create`, so it cannot mint a token for another ServiceAccount. The Argo CD Application ignores their `data`, so a sync never empties them.
- *Database.* The Postgres chart has a provisioner Job (PostSync) for the databases listed under `provision` in `deploy/values/postgres/values.yaml`. It reads the password from the owning application's Secret; the console chart grants it `get` on that one Secret. It then makes the role and the database idempotently, without touching the StatefulSet.
- *Version 1.* The console imports it by itself at start, from `data.json` of the ConfigMap `opa-policy`, when it has no version yet.

**The copy to aml-audit** (built after phase 4b, `access-console/src/aml_access_console/audit_export.py`). Every hour the console writes what is new in three streams, one gzip JSON Lines object per stream and batch, under `aml-audit/access-console/<stream>/YYYY/MM/DD/`: `versions` (the policy versions with their content), `events` (apply, rollback, sync and review) and `decisions` (OPA's decisions, in the order they arrived).

- **The lock.** The bucket has object lock, and the MinIO chart sets a default retention of 5 years in GOVERNANCE mode (`retention set --default governance 5y`, the owner's choice): nobody can change or delete an object before then, except an identity allowed to bypass governance. Only root may; no policy of `deploy/values/minio/values.yaml` allows it (a test checks it).
- **The writer.** The console writes as its own MinIO user `access-console`, which may only put objects under `aml-audit/access-console/` and read the bucket's default retention: before each copy it checks that the lock is in place (at least 5 years), and writes nothing otherwise. An explicit Deny refuses it reading, listing, deleting, and changing the lock or the bucket. Its key is in the Secret `minio-users` (made by `platform-secrets`), and the pod runs as the ServiceAccount `access-console`, since the admission policy gives a pod only the key named like its account.
- **Nothing is lost.** Each object written is recorded in `audit_export` (append-only, with its rows and SHA-256), and `decision_log` drops a decision after its 90 days only once it is in the archive; once anything was archived this holds even if the copy is turned off later. Events are taken only when older than 5 minutes, and decisions are numbered in the order they commit, so a late commit is never passed. A stream that fails does not stop the others. If an object is written and the console stops before recording it, the next run writes those rows again, possibly in a larger object or under another day: a reader de-duplicates by the key of each line (`seq`, `id` or `version`).
- **Watched.** `AccessConsoleAuditExportStale` fires when the last copy is older than 3 hours, and `AccessConsoleAuditExportOff` when the console runs without the copy for an hour.
- **Tested** with a real MinIO, its image and the user's policy read from the values file (`access-console/e2e/audit_e2e.py`): the user writes, and is refused reading, listing, deleting, writing elsewhere and changing the lock; each object is locked for 5 years; root deletes a locked version only with the bypass.
- **Limits.** People have no MinIO key (document 06 T16), so reading the archive needs root through `mc` for now. No identity but root has MinIO admin rights: the user `access-sync`, which could have given itself the bypass, was removed on 25 Dec 2026 (its DAG was never written), and a test keeps any policy from getting admin rights again.

## 9. Screens

![policy screen](../images/console-04-policy-screen-en.png)

*Figure 4: the Policies screen with a draft open. The rows and the draft are an illustration, not the live policy.*

| Page | Shows |
|---|---|
| Policies | Grants of the live version by catalog and schema, filters by role and privilege, a drawer to edit, the checks, the impact and Apply |
| Resources | Catalogs → schemas → tables from Unity Catalog, and for each: who has which right (built in phase 3c) |
| Users & groups | Keycloak users, groups and clients, the role each maps to, the last sync and its age |
| Access check | User + privilege + resource → allow or deny, with the grant that allowed it; on the live version or on a draft |
| History | Versions, who and why, the diff between any two, Rollback |
| Decision audit | Decision logs, searchable by user, resource, result and time |
| Access review | Who can read C3, C4 and C5, through which grant and Keycloak group; the MLRO's quarterly sign-off, above the tables (others are told to sign in as the MLRO); CSV (built in phase 4b, s16.5) |
| Model approval (2 January 2027, doc 07) | What a developer submitted: the report, and whether the file in MLflow is still that one; the conclusion of a validator, with a reason. `grp_validator` sees only this page; administrators and auditors read it |

The top bar always shows the revision the console serves and when OPA last pulled it ("serving v2.m1 · OPA pulled 4 s ago"). The console sees each pull of OPA, and since phase 4a OPA's status report adds the revision it runs ("· runs v2.m1").

**Built in phase 2b:** Overview, Users & groups (with Sync now for admins), Policies (read-only, with filters), History (versions, events and the diff of two versions) and Access check. Resources comes with the editor in phase 3, and Decision audit in phase 4a. The pages are server-rendered (FastAPI and Jinja2) with GET forms only and no JavaScript. The sign-in is tested end to end: in CI, `admin1` signs in through Keycloak's own login form, and `analyst1` gets 403.

**Built in phase 3d:** the policy screens of Ranger, over the same grants and denies.

- **Policies** has a tab for Unity Catalog and one for storage locations. Each row is one resource (its catalogs and schema, or its buckets): the Allow rows (role → permissions as chips, with ⏳ dates) and the Deny rows (roles, except roles). A finder takes a catalog, schema, bucket, role or privilege. A permission that a deny takes back on the whole resource is struck through, with the deny's name: `svc-eval` MODIFY on `aml_labels` shows "⛔ labels-write", a fixed deny of Git.
- **Edit policy** is Ranger's form. The resource comes from the Unity Catalog tree: a list of the catalogs, or typed names, and a schema with suggestions. Then a table of Allow conditions (role, permission check boxes, valid from and until) and a table of Deny conditions (roles or `*`, except roles, permissions or `*`, name and why). Each table shows two empty rows, and "+ More rows" adds one, so no JavaScript is needed. Only the permissions that `uc.rego` reads at that level are offered.
- **Saving** writes into the admin's draft and opens one if needed. Every page then shows the bar "✎ Draft based on v3: N changes, not served to OPA yet · Review & Apply ›". Review & Apply is the page of phase 3b: the diff, the checks (G1–G5) and Apply. Its entry-by-entry forms are kept under "Advanced".
- The Resources page links each node to its policies (✎) and to "+ Add a policy on this schema", which opens the form with the resource filled in.

**Built in phase 3c:** the Resources page (admins and auditors), laid out as Ranger lays out the resources of a service. The tree of Unity Catalog is on the left, with a finder; catalogs, schemas and tables open in place. The chosen node is on the right, in two parts:

- **Who may do what:** one row per person (a Keycloak user, or a member of a role), with their Keycloak groups and roles, a ✓ per privilege of that level. Each answer is asked of the real Rego with the `opa` binary of the image, with what OPA serves now: roles, user and group grants add up and the denies apply (since step B2a of s16.7; before, one row per role); a schema shows what its tables allow.
- **Policies on this node:** the grants and denies that name it. The fixed denies of Git are marked 🔒 Git; an admin has a link to the draft.

The names are read as the console's **lookup identity**, Ranger's "lookup user". It is the service account of the Keycloak client `access-console`: the Keycloak chart's provisioner gives it the e-mail `access-console@aml.local`, which is a registered Unity Catalog user. `uc.rego` gives `data.console_lookup` BROWSE only, on any catalog, schema or table, above the denies, so that a deny never hides a name the page must show. That identity cannot read a row, use a catalog, or touch the metastore and the external locations. It lives in Git next to `bootstrap_admin`, so the console cannot widen it (three golden questions and three Rego tests hold this). The tree is kept for 5 minutes, and "refresh" reads it again. If Unity Catalog does not answer, the page keeps the last tree with its age, or shows the names written in the policy, marked as such.

**Built in phase 3b:** the Draft page (admins only) lists the draft's grants, location grants and denies, each with edit and remove, and has a form to add each kind. A bare date in a form means midnight in Hanoi (`+07:00`). The page then shows the diff with the live version, the impact, the golden result, the guards, and Apply with its reason. Policies also lists the denies and the dated grants that end within 7 days or have ended, and History has "Restore into a draft". The pages still need no JavaScript (plain POST forms with the session's CSRF token), so HTMX was not needed. The access check asks the live OPA only; asking it about a draft is left for later. In CI, `admin1` adds SELECT on `aml_labels` for `svc-eval` through these forms against a real Keycloak and OPA. Apply makes v3, OPA allows it, and a grant to `admin1`'s own role is refused.
**Built in phase 4a:** the Decision audit page (admins and auditors). OPA sends every decision to the console, which keeps the questions of Unity Catalog in `decision_log` for 90 days: when, the user, the privilege, the resource (`catalog.schema.table` or a location), the answer and the bundle revision. The page filters them by user, resource, privilege, answer and period, newest first, and each row has "ask again", the Access check of the same question with today's policy. In the end-to-end test a refused question reaches the table about 4 s after OPA answers it (the acceptance asks for 15 s). OPA retries an upload the console could not store and keeps up to 8 MiB meanwhile, and a decision is stored once by its `decision_id`. The questions that the console's own Access check asks are not stored: they are not accesses. A row says what was asked of OPA, not who asked: any pod of the cluster can reach OPA's port (there is no NetworkPolicy yet), so it could add questions under any name. The long-term copy in `aml-audit` came after phase 4b (section 8, "The copy to aml-audit").

## 10. Rights inside the console and guards

| Who | May |
|---|---|
| `grp_admin` | Everything below, and Apply |
| `grp_auditor` | Read every page; no draft, no Apply |
| `grp_mlro` | The access review only: read it, download it, sign it (phase 4b). Every other page answers 403. A member of `grp_admin` does not sign, even when also in `grp_mlro`: the people who change the rights do not certify them |
| `grp_validator` | The approval of models only: read what was submitted, conclude with a reason (doc 07). Who is also in `grp_admin`, `grp_auditor` or `grp_mlro` has that role and does not conclude |
| Anyone else | Nothing (403 after sign-in) |

Guards run on every draft. G1–G4 block Apply; G2 and G5 need a ticked confirmation. Built in phase 3b (`access-console/src/aml_access_console/web/checks.py`); each has a negative test in `tests/test_checks.py` and `tests/test_editor.py`.

| # | Guard | What it does |
|---|---|---|
| G1 | Golden questions | A list of questions with fixed answers, `deploy/helm/opa/tests/golden.json` (38 questions since phase 3a, checked by `golden_test.rego` in CI) (for example "`svc-pipeline` may MODIFY `aml_ibm.silver`", "`svc-detect` may not SELECT `aml_labels`"). A draft that changes any answer is refused; changing the list itself goes through a pull request |
| G2 | Machine lockout | A draft that takes away what a `svc-*` identity needs is applied only after the admin confirms the job no longer needs it. Every grant a `svc-*` identity loses needs the confirmation (phase 3b). Since phase 4a, every question a `svc-*` identity was allowed in the last 7 days (from `decision_log`) is also asked again of the real Rego, with live and with the draft, now and at each future date of the draft. Each one that live allows and the draft refuses is named and needs the confirmation too: a new deny, a narrowed schema, a grant that ends tomorrow. The replay adds to the confirmation of a lost grant and never replaces it, because the decision logs can miss decisions (OPA drops the oldest past its buffer, and loses its buffer when it restarts). When the replay cannot run, the page says why and asks the confirmation |
| G3 | Self-grant | An admin cannot add a right to a role they belong to; another admin must do it (separation of duties, document 06 P3). The same holds for adding their role to the exceptions of a deny, and for changing or removing a deny that names their role. A deny for `*` is not counted, or no admin could ever lift one |
| G4 | Break-glass admin | `bootstrap_admin` cannot be changed from the console. Neither can the fixed denies: both stay in Git, and the console refuses a content that holds them |
| G5 | Sealed labels | A change that touches `aml_labels` or the holdout shows a red warning, needs a reason and alerts the auditor (Alertmanager → Telegram, document 13); it still takes effect at once. Built: a ticked confirmation, the counter `access_console_sensitive_changes_total` and the alert `AccessConsoleSensitiveChange` |

## 11. Failure modes

| What fails | What happens | Alert |
|---|---|---|
| Console down | OPA keeps the last bundle and keeps answering; nobody can edit | Console down for 5 min |
| Postgres down | The console cannot save; it keeps serving the last built bundle from memory | Postgres alerts that already exist |
| Keycloak down | Membership stays at the last sync; a banner shows its age | Sync older than 30 min |
| Bad or unsigned bundle | OPA rejects it and keeps the previous one | OPA bundle failures (from OPA's metrics) |
| Decision logs cannot be stored (console or Postgres down) | OPA keeps up to 8 MiB of decisions and sends them again; past that it drops the oldest. Decisions are not affected | OPA's status reports the failed upload for 10 min (`AccessConsoleDecisionLogsFailing`) |
| OPA restarts while the console is down | OPA reloads the persisted bundle from its volume | — |
| Cluster stopped abruptly | The console rebuilds the bundle from Postgres at start; OPA uses its persisted copy until then | — |

## 12. Security

- Sign-in with Keycloak (OIDC, PKCE). Session cookie `HttpOnly`, `Secure`, `SameSite=Lax`; a CSRF token on every form. The ID token is checked: RS256 signature from the realm's keys, issuer, audience, expiry and nonce. `next` after the sign-in accepts only a path of the console, so it cannot be an open redirect.
- The Ingress opens only `/`, `/ui` and `/auth`. The bundle of OPA, `/metrics` and the probes have no route from outside the cluster. `Lax`, not `Strict`: the browser does not send a `Strict` cookie when Keycloak redirects back to the callback.
- The console reads Keycloak with read-only roles and Unity Catalog with its lookup identity, which may only BROWSE names (section 9, in Git); it writes only to its own database and to `aml-audit`.
- OPA authenticates to the console with a bearer token; the console checks it on the bundle and decision log endpoints.
- Bundles are signed (RS256). Someone who can reach the console's port still cannot make OPA load a policy that the console did not sign.
- A NetworkPolicy lets the console reach only Keycloak, Unity Catalog, Postgres and MinIO, and lets only OPA and the Ingress reach the console.
- No secret goes into Git (the repository is public): the private key, the token and the database password are made inside the cluster by the console chart's hook Job (section 8).

## 13. Changes to other documents and to the repo

Once phase 1 is built:

- **Document 06.** Principle P9 ("policy is code") becomes: the Rego, the break-glass admin and the hard barriers (MinIO) are code in Git; OPA's grant data is managed live in the console, with versions and audit. Section 7.1: `access/policy.yaml` no longer produces the OPA data. Section 8: test T17 (drift) compares OPA's active bundle revision with the console's live version.
- **Document 08.** The RAM budget gains the console (about 150 MiB).
- **Repo.** A new service under `access-console/`, a chart `deploy/helm/access-console`, an Argo CD application, an image workflow, the OPA configuration of section 8, a Keycloak client `access-console` made by the Keycloak chart's provisioner Job, and `data.json` reduced to test data for `opa test`.

## 14. Phases and acceptance tests

Each phase is one or two pull requests, each approved by the owner before merge. Phase 1 goes in two steps, so that OPA never runs without its roles. The first pull request deploys the console with `bundle.enabled: false`, so OPA does not change. The console fills its Secrets, the Postgres chart makes its database, and the console stores today's `data.json` as version 1 by itself. The second pull request sets `bundle.enabled: true`. The new OPA pod becomes ready only once it has activated the bundle, and the old pod answers until then.

| Phase | Content | Accepted when |
|---|---|---|
| 1 | Console core: database, import of today's `data.json` as version 1, signed bundle endpoint; OPA switched to the bundle | The golden questions give the same answers before and after; OPA's bundle revision is `v1`; with the console stopped, Unity Catalog still gets answers |
| 2 | Identity sync and the read-only pages | Adding `analyst3` to `grp_analyst` lets them SELECT `silver` within 70 s; removing them takes it away |
| 3 | Editing, checks, versions, diff, rollback, access check, guards G1–G5; denies with exceptions and fixed denies in Git (16.1); grants with an end date (16.2) | A new grant works within 10 s; rollback works; each guard has a negative test; a deny beats a matching grant; an expired grant stops at its end date without a new version |
| 4 | Decision audit (4a, built) and access review (16.5, 4b, built) | A refused query shows up with user, privilege, resource and version within 15 s; the review lists who can read C3, C4 and C5 and records the MLRO's sign-off |
| 5 (built) | The classification of the ODCS contracts: a fixed deny on the customer names and a CI gate (16.3) | A new table with a C3 or C5 column fails in CI until only its readers of document 06 can be granted it |
| 6 | Row filters and column masks: the Spark extension asking the shared OPA (16.4) | Tests T20 to T24 of document 06 pass; `analyst` sees `customer_name` hashed; the holdout rows are hidden from `analyst` |
| 7 | The query gateway for people: Kyuubi with the Spark settings locked (document 06) | A user cannot turn the extension off (T15) |
| 8 (optional) | Delegated admin per catalog, user attributes from Keycloak in row filters, a nightly export (16.6) | A delegated admin can edit only their catalog |

Phases 6 to 8 are not planned: they start only when a use case needs them.

Phase 3 goes in four pull requests. 3a holds the denies, the fixed denies and the dates in the Rego. 3b holds the editor, the checks, Apply, Restore and the guards. 3c holds the lookup identity and the Resources page. 3d holds the Ranger-like policy screens (section 15).

## 15. Decisions and open questions

Decided by the owner on 24 Dec 2026:

1. Who may edit: only `grp_admin`; `grp_auditor` reads only.
2. Changes that touch labels take effect at once, with a red warning, a reason and an alert to the auditor.
3. Bundle polling: every 5–10 s.
4. Guard G3 (self-grant): it blocks.
5. Row filters and column masks are enforced by the Spark extension asking OPA (document 06, section 6.6), not by Trino or by Ranger.
6. That extension asks the shared OPA first; an OPA next to each driver is a later option.
7. The query gateway for people is Kyuubi, built after the extension.
8. The order of the features is phases 3 to 8 of section 14.
9. The Resources page reads Unity Catalog with a lookup identity of its own, kept in Git with BROWSE only (`access-console@aml.local`). This was chosen over the signed-in user's own token, which would show an auditor no labels catalog, and over borrowing `svc-metadata`.
10. The pages are to be as easy as Ranger's, and policy-centric. Policies are listed by resource, with Allow rows (role → privileges, end date) and Deny rows with exceptions. The forms pick the resource from the Unity Catalog tree, and a "Draft: N changes · Review & Apply" bar stays on top. The data underneath stays grants and denies. This is phase 3d, after 3c.

To verify in phase 1:

- **Verified on 24 Dec 2026** with OPA 1.23 (`access-console/e2e/opa_e2e.py`, also in CI). OPA loads the Rego and `bootstrap_admin` from files and the rest from the bundle at the same time, with the roots of section 8. It accepts the bundle signed by the console. It refuses one signed by another key and then denies everything but the bootstrap admin. The 34 golden questions get the same answers as with `data.json`.
- Whether Unity Catalog caches OPA's answers; if it does, R1 has to count that cache.
- The exact Keycloak role needed to read service-account users of clients.

## 16. After phase 1: the Ranger-like features

Decided by the owner on 24 Dec 2026, after a comparison with Apache Ranger. Each part says what it adds, how it is enforced and in which phase (section 14).

![row filters and column masks](../images/console-05-row-filter-mask-en.png)

*Figure 5: row filters and column masks. The Spark extension asks the shared OPA once per table, then puts the masks and the row filters on top of the table scan, before the user's own query.*

### 16.1 Deny with exceptions (phase 3)

Today the Rego only allows: a right exists when a grant gives it. Ranger also has deny policies, evaluated first, each with exceptions. Its order is: a matching deny refuses, unless a deny-exception also matches; then a matching allow grants, unless an allow-exception matches; nothing else is granted.

- A new bundle root `denies`, with the same shape as a grant plus `except_roles`. The Rego refuses when a deny covers the request and its exceptions do not, whatever the grants say.
- The hard rules of document 06 become **fixed denies in Git**, next to `bootstrap_admin`, so the console cannot remove them. For example: no `svc-*` but `svc-pipeline`, `svc-eval` and `svc-mlops` reads `aml_labels`, and `svc-detect` never reads labels. The denies in the console are for everything else.
- The golden questions (G1) still run on every draft; a deny that changes one of their answers is refused like a grant.

**Built in phase 3a** (24 Dec 2026). `uc.rego` allows only when a grant covers the request and no deny does. The bootstrap admin stays above everything. Tests: `deploy/helm/opa/tests/denies_test.rego` and four more golden questions. The fixed denies are in `deploy/helm/opa/files/data.json`, which the chart turns into `bootstrap.json` next to `bootstrap_admin`:

| Name | Refuses | To | Except |
|---|---|---|---|
| `labels-read` | SELECT on `aml_labels.*` | everyone | `svc-pipeline`, `svc-eval`, `svc-mlops`, `analyst`, `validator` (P4) |
| `labels-write` | MODIFY on `aml_labels.*` | everyone | `svc-pipeline` (P4) |
| `bronze` | SELECT and MODIFY on `aml_ibm.bronze`, `aml_amlgentex.bronze` | everyone | `svc-pipeline` (bronze holds labels, s2.3) |
| `customer-names` (added in phase 5, 16.3) | SELECT on `silver.account_ext` of `aml_ibm` and `aml_amlgentex` | everyone | `svc-pipeline`, `svc-screen` (section 4.2 of document 06) |
| `investigator` | every privilege on every catalog | `investigator` | none (P7) |

`labels-write` takes away the MODIFY on `aml_labels` that version 1 gave `svc-eval`; the matrix of document 06 (s4.2) gives it only R on the labels, and no job runs as `svc-eval` yet. Its SELECT on the labels is a grant to add in the console: the first real change made with the editor of phase 3b.

### 16.2 Grants with an end date (phase 3)

- A grant may carry `valid_until` (and `valid_from`). The Rego compares it with the time of the decision, so the grant stops working at that moment **without a new version**.
- Typical use: an auditor or a validator gets a right for 7 days, with the reason required.
- The console shows the grants that end within 7 days. A daily check alerts on grants that ended and are still listed, so that someone removes them in a new version.

**Built in phase 3a:** `valid_from` and `valid_until` on grants and location grants, RFC 3339 with a time zone, checked by the console and read by the Rego with `time.parse_rfc3339_ns`. **Built in phase 3b:** Policies and the Draft page list the dated grants that end within 7 days and those that have ended. The gauges `access_console_grants_ending_soon` and `access_console_grants_ended` feed the alert `AccessConsoleGrantsEnded`, which fires when an ended grant is still listed after 24 h.

### 16.3 Policies by classification (phase 5, built 28 Dec 2026)

Ranger's tag-based policies name a tag, not a table, so that a new table is covered as soon as it is tagged. Here the tags already exist: the ODCS contracts give every table its classification of document 06 (C0 to C6), and a column where it differs from its table.

The first plan was to serve the tags in the bundle and to write tag policies in the console. It was replaced by something smaller that gives the same protection, with no new screen and no new bundle root: **fixed denies in Git, and a CI gate that ties them to the contracts**.

- **The fixed deny `customer-names`.** SELECT on `silver.account_ext` (customer and entity names, C3) is refused to everyone but `svc-pipeline` and `svc-screen`. The labels and bronze (C5) already had theirs (16.1). The console cannot remove a fixed deny.
- **The files.** The MinIO policy of `svc-detect` denies `aml-lake/silver/account_ext/`, because a hand-written job holds its own key and could read past Unity Catalog. The other job identities had no right on these files, or need them (`svc-screen`).
- **The gate** (`access-console/tests/test_classified_readers.py`). For every table a contract marks C3 or C5, it grants everything to every user of the realm and asks the real OPA binary who can read the table: only the readers of document 06 may come out. It then asks the same of the MinIO policies, at the location the contract gives the table. A new table with names or labels therefore fails in CI until it is closed, or until its readers are added to the gate in a reviewed pull request.

A column that nobody classifies in its contract is not seen by the gate: the classification of a new column stays part of the review of its contract. Masking a column instead of refusing its table needs the Spark extension (16.4).

### 16.4 Row filters and column masks: the Spark extension asking OPA (phase 6)

The enforcement point is the Spark extension designed in document 06, section 6.6. It is a rule in the Spark driver, registered through `spark.sql.extensions`, with Kyuubi Spark AuthZ as reference code. This is how Spark with Ranger works too: the Ranger plugin runs inside the driver and the Hive Metastore takes no part in it, because it never sees a query.

- **The decision.** For each table a query reads, the extension calls `POST /v1/data/aml/spark/decision` once, with `user`, `action`, `catalog`, `schema`, `table` and `columns[]`. OPA returns `allow`, `masks` (column → `HASH`, `NULL`, `LAST4` or `REDACT`) and `row_filters` (a list of `(column, operator, value)`).
- **The plan.** The masks go on top of the table scan first, then the row filter, then the user's query: masking before filtering, so that `WHERE customer_name = 'X'` cannot reveal a masked value.
- **A closed vocabulary.** A policy never holds free SQL: it uses four mask kinds and the operators `eq`, `ne`, `in`, `not_in`, `lt`, `le`, `gt` and `ge`. `HASH` is an HMAC with a secret salt.
- **Mandatory behaviour** (document 06 tests T20 to T24):
  - deny on any error or conflict;
  - every read path goes through the rule (CTE, join, view, DataFrame, streaming, old Delta versions);
  - no UPDATE, DELETE or MERGE on a table with a mask;
  - one OPA call per table.
- **Where OPA runs.** The shared OPA of today; an OPA next to each driver (sidecar) is a later option, as resilient as Ranger's cache, at a cost of about 30–60 MiB per job.
- **The data.** Two more bundle roots, `masks` and `row_filters`, edited on the Policies screen like grants, with the same versions, checks and audit.
- **The limit.** Until people query through Kyuubi (phase 7), the extension runs in the `svc-*` jobs only, and a hand-written job can turn it off. MinIO stays the barrier that counts (document 06, section 6.4).

### 16.5 Access review (phase 4, built in 4b)

- A report per classification, table by table: who can read C3, C4 and C5, through which grant and which Keycloak group. It is computed from the live version and the last sync.
- The MLRO signs it in the console every quarter, recorded as a `review` event, and it can be exported as CSV for the audit file.

**Built in phase 4b:** the Access review page (`/ui/review`, `access-console/src/aml_access_console/web/review.py`).

- **What is classified.** `access-console/src/aml_access_console/classification.json` lists the tables of C3, C4 and C5 from document 06 (section 3, and section 2.3 for the labels mixed into bronze), with their columns where only some are classified. A test checks that every column a data contract marks C3 or C5 is in it. `aml_labels` is C5 as a whole: its tables are read from Unity Catalog's tree. Postgres `case_mgmt.*` (C4) and the files in MinIO are outside Unity Catalog, so the page names them as not covered.
- **Who can read, now.** Each table is asked of the real Rego (uc.rego and the fixed denies), SELECT, for each real person: every e-mail of the Keycloak users and of the members of the roles, with the roles, users and groups OPA serves now (since step B2a of s16.7), so rights add up and denies and their exceptions apply as for Unity Catalog. The page then shows each reader with their username, their Keycloak groups and roles, and the grants active now that let them in; a dated grant that starts later is listed with its table. When Unity Catalog cannot be read, "every table" of an entry is asked as one probe, which can miss a reader whose grant names one schema: the report is marked incomplete and cannot be signed. The break-glass admin of Git is named apart, in the CSV and in the hash too.
- **The sign-off.** A member of `grp_mlro` who is not in `grp_admin` signs the report shown: the sign-off is bound to the report's SHA-256 (rows, readers, version and members), so a change of rights after the page was shown is refused. It is kept as a `review` event (append-only, with the quarter, the hash, the rows signed, a summary and a note) and shown in History, so an auditor can read later what was certified. The page says a review is due until the current quarter is signed.
- **The CSV** has one line per member and table, with the version, the identity snapshot and the report's hash; a cell never starts a spreadsheet formula.

### 16.6 Later (phase 8, optional)

- Delegated admin per catalog, as Ranger's security zones.
- User attributes from Keycloak (branch, region) in row filters, as Ranger's user attributes.
- A nightly export of the live version to `aml-audit`, for recovery and to map the policy to Databricks.

Conditions by IP or time of day, policy priority, policy labels and data sharing are left out: they bring little on a local cluster.

### 16.7 Subjects: Keycloak users and groups instead of roles (decided 25 Dec 2026)

A policy item of Ranger names users and groups. Here a grant named one role, and each role came from one Keycloak group or client
by convention (`analyst` from `grp_analyst`, `svc-x` from the client `svc-x`). The owner chose Ranger's form: a grant or a deny
names Keycloak **users by username** and Keycloak **groups**, any group of the realm `aml`. There is no third kind: roles go away.

- Unity Catalog sends only the e-mail of who asks, so the bundle carries two maps read from Keycloak (since step B1):
  `data.users` (username → e-mail, in lower case; a disabled account or one without an e-mail is left out, such as the
  service account of the client `airflow`) and `data.groups` (top-level group → usernames).
- A user or group grant or exception reaches one account: when two accounts share an e-mail, neither gets one. A deny reaches
  every account the e-mail could be. The role forms still go by e-mail until step C.
- A deny fails closed: when the maps cannot place who asks (no account with that e-mail, or no group map), a deny that names
  users or groups applies to them, and so does a deny whose subjects are not a list.
- A deny may name everyone with `"*"` in `users` or `groups`, and spares `except_users` and `except_groups`.
- Machine identities are the users of their clients' service accounts (`service-account-svc-pipeline`, e-mail
  `svc-pipeline@aml.local`).
- The sign-in of the console itself is unchanged: `grp_admin`, `grp_auditor` and `grp_mlro`.

Three pull requests, so that OPA never runs without the rights of today:

| Step | Content | Accepted when |
|---|---|---|
| A (built) | `uc.rego` accepts `users` and `groups` in grants, location grants and denies, next to `role`; `data.users` and `data.groups` are optional | Every golden question keeps its answer; `tests/subjects_test.rego` covers users, groups, a shared e-mail, denies on everyone and their exceptions |
| B1 (built) | Each sync keeps the Keycloak users (the service accounts read from their clients too) and groups in the snapshot, and the bundle serves them as `data.users` and `data.groups`. A version may name users and groups: Policies and History show them, and the forms keep such a policy as it is. B1 kept them out of Apply, of Resources and of the access review until B2a. A group named by the live version but absent from Keycloak is flagged. Subgroups are not counted in their parent | With a real Keycloak the bundle lists the realm's users and service accounts by username and its groups, and a user put into a group shows in `data.groups` |
| B2a (built) | Resources and the access review ask OPA about each real person (every e-mail of the Keycloak users and of the members of the roles) with what OPA serves now, so role, user and group grants and every deny count as they do for Unity Catalog; a reader is a person, with their Keycloak groups and roles. The guards read users and groups: the impact names whom an entry reaches, G3 refuses a grant to the editor's username or groups and a change to a deny that names them, G2 asks the confirmation when a service account (`service-account-svc-*`) or a group holding one loses a grant, and the replay of G2 runs with the maps. G1 gives the golden questions the users and groups of the realm file (`deploy/helm/opa/tests/golden_identities.json`, kept equal to it by a test) | Moving every role grant to its group or service account keeps every golden answer (with the real opa binary) |
| B2b (built) | Policies offers admins "Write the draft with users and groups": each role entry is replaced by its group, the service account of its client or the accounts of its members (refused when one is missing from Keycloak), and the draft goes through the checks and Apply. G3 and G2 count net gains and losses: an entry moved from a role to the same people is neither, so an admin can apply the move. The policy form is Ranger's: groups and users picked from Keycloak (`*` for everyone in a deny, with except groups and users), and the resource as catalogs, schema, tables and columns picked from Unity Catalog's tree; the role field shows only on a row that still has one | The golden questions keep their answers before and after the migration; with a real Keycloak a user put into a group gets the group's right and loses it when taken out |
| C (built, merged after the move) | The role path leaves the Rego (a grant that still names a role gives nothing, a deny that still names one refuses everyone it covers); the bundle serves no role; the seed and the fixed denies of Git (`data.json`) name users and groups; `golden_identities.json` is the users and groups `opa test` reads; the guards refuse a draft that adds a role entry; the Users & groups page lists Keycloak's groups and users; the Advanced forms of the Draft take users, groups, tables and columns | `opa test` with no role left; the golden questions keep their answers; the end-to-end tests run without roles |

**After step C, without Keycloak's users and groups.** OPA then knows no one but the bootstrap admin of Git (and the console's
lookup identity, BROWSE only): every grant and every exception names a user or a group. That is the state of a fresh install
until the first sync reads Keycloak, of `bundle.enabled: false` (the break-glass mode, which has no maps), and of a console
without the sync. It fails closed: no job, not even `svc-pipeline`, reads or writes until the maps are there. The sync keeps
the last maps when Keycloak cannot be read, refuses an answer with no user or with every group empty, and keeps the last members
of a group that a deny names (the console's or a fixed one of Git) when Keycloak loses it. The metric
`access_console_live_role_entries` counts the entries of the live version that still name a role, which OPA no longer reads;
the alert `AccessConsoleRoleEntriesLive` (critical) fires when it is above 0, and the Overview says so in red.

### 16.8 Resources down to the table and the column (decided 26 Dec 2026)

A Ranger policy names a resource down to the column: database, table, column. The owner asked the same: a grant or a deny
names catalogs and a schema as before, and may also name `tables` and, in them, `columns` (none: every one). Unity Catalog
asks OPA about a catalog, a schema or a table, never about a column, so `uc.rego`:

- gives a grant on some tables those tables only, and the way to them (USE_CATALOG, USE_SCHEMA), not a right on the schema;
- gives nothing through Unity Catalog for a grant limited to some columns: the Spark extension of phase 6 will read it;
- refuses the whole table for a deny limited to some columns, since it cannot refuse less;
- treats `tables` or `columns` that are not lists as limits: a grant then gives nothing, a deny refuses everything it covers.

The console keeps these fields in the version (absent when every table or column is meant, so older versions keep their
bytes; `["*"]` is stored as absent and `"*"` next to names is refused), shows them on Policies, the Draft, History and
Resources, and lists the columns of a table on Resources (read from Unity
Catalog with the tables). Since step B2b of s16.7 the policy form picks catalogs, schemas, tables and columns from the tree of
Unity Catalog (the lists follow the schema and tables chosen); the Advanced entry forms of the Draft page still edit role
entries only.

On Resources, the SELECT and MODIFY of a schema node are what a grant on every table of it gives ("every table"); a grant on some tables shows on each of those tables.
