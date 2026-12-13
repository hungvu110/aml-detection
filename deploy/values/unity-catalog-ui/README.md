# Unity Catalog UI

https://unity-catalog.aml.localhost , sign in with a user of the Keycloak realm `aml` (the user must also be registered in UC, `../unity-catalog/values.yaml`).
What a user sees is decided by OPA (`../opa/README.md`).

| Part | Where |
|---|---|
| Image | `deploy/images/unity-catalog-ui`: the UI of UC v0.8.0 with our Keycloak sign-in (upstream's button is a stub), built by the workflow `uc-ui-image` |
| Chart and Application | `deploy/helm/unity-catalog-ui`, `deploy/argocd/apps/unity-catalog-ui.yaml` (project `aml`, wave 6) |
| Keycloak client | `unity-catalog-ui` in realm `aml`: public, authorization code with PKCE, redirect `https://unity-catalog.aml.localhost/*` |

The files are static and served by nginx. The API is on the same host under `/api` (Ingress of the server), so the session cookie that UC sets is sent with every call.

**On a version bump** of Unity Catalog, change the tag in the Dockerfile; the build fails if the two edited lines of `App.tsx` and `Login.tsx` no longer match.
The settings (Keycloak address, realm, client) are compiled into the files; changing them needs a new build.
