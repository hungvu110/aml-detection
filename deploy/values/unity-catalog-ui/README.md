# Unity Catalog UI

https://unity-catalog.aml.localhost , sign in with a user of the Keycloak realm `aml` (the user must also be registered in UC, `../unity-catalog/values.yaml`).
What a user sees is decided by OPA (`../opa/README.md`).

| Part | Where |
|---|---|
| Image | `deploy/images/unity-catalog-ui`: the UI of UC v0.8.0 with our Keycloak sign-in (upstream's button is a stub), built by the workflow `uc-ui-image` |
| Chart and Application | `deploy/helm/unity-catalog-ui`, `deploy/argocd/apps/unity-catalog-ui.yaml` (project `aml`, wave 6) |
| Keycloak client | `unity-catalog-ui` in realm `aml`: public, authorization code with PKCE, redirect and post-logout redirect `https://unity-catalog.aml.localhost/*` |

The files are static and served by nginx. The API is on the same host under `/api` (Ingress of the server), so the session cookie that UC sets is sent with every call.

## What we change in the upstream UI

| Change | File | Why |
|---|---|---|
| Keycloak sign-in | `KeycloakAuthButton.tsx`, two `sed` edits of `App.tsx` and `Login.tsx` in the Dockerfile | upstream's Keycloak button does nothing |
| Every GET of catalogs, schemas, tables, volumes, functions and models asks `include_browse=true` | `aml-ui.patch` (`ui/src/context/client.ts`) | the admin role has only `BROWSE`; without it the UI shows that role nothing. Such objects come back marked `browse_only`, and their data stays closed |
| Sign-out also ends the Keycloak session | `aml-ui.patch` (`ui/src/context/auth-context.tsx`), `signOutOfKeycloak` in `KeycloakAuthButton.tsx` | so that the next sign-in asks for a user; Keycloak shows a confirmation page first |

## Single sign-on: one user per browser

A browser holds one Keycloak session for realm `aml`, shared by Airflow, this UI and the other apps. So:

- Signing in here reuses the session: the user signed in to Airflow is the user here. The UI does not send `prompt=login`: a forced login form
  offers **Restart login**, which ends the session, and Airflow then answers **403 on every page** (its token belongs to the dead session, and the Keycloak
  auth manager treats that as "no right", not as "not signed in"). This happened on 23 Dec 2026.
- Signing out here signs the browser out of every app of the realm. Airflow then shows 403 until you sign out and in there.
- To work as two users at once (an admin in Airflow, an analyst here), use two browser profiles or a private window.

**On a version bump** of Unity Catalog, change the tag in the Dockerfile; the build fails if the two edited lines of `App.tsx` and `Login.tsx` no longer match,
or if `aml-ui.patch` no longer applies.
The settings (Keycloak address, realm, client) are compiled into the files; changing them needs a new build.
**The realm is imported once**: on a running Keycloak, add the post-logout redirect to the client by hand (`../keycloak/README.md`).
