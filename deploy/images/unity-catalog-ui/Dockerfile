# The UI of Unity Catalog 0.8.0, built from its source with one thing added: sign-in through Keycloak. Upstream has a Keycloak
# button that does nothing (its code is commented out) and turns the sign-in page on only for Google.
# The settings are public values baked into the static files at build time (they are not secrets).
FROM oven/bun:1.3.14-slim AS bun

FROM node:18 AS build
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
RUN git clone --depth 1 --branch v0.8.0 https://github.com/unitycatalog/unitycatalog.git /src
WORKDIR /src/ui
COPY KeycloakAuthButton.tsx src/components/login/KeycloakAuthButton.tsx
# Two edits of upstream files; each must match exactly, so that a new upstream version fails the build instead of losing the sign-in.
RUN set -eu; \
    grep -q "^const authEnabled = process.env.REACT_APP_GOOGLE_AUTH_ENABLED === 'true';$" src/App.tsx; \
    sed -i "s/^const authEnabled = process.env.REACT_APP_GOOGLE_AUTH_ENABLED === 'true';$/const authEnabled = process.env.REACT_APP_KEYCLOAK_AUTH_ENABLED === 'true';/" src/App.tsx; \
    grep -q "{keycloakEnabled && <KeycloakAuthButton />}" src/pages/Login.tsx; \
    sed -i "s/{keycloakEnabled \&\& <KeycloakAuthButton \/>}/{keycloakEnabled \&\& <KeycloakAuthButton onSignIn={handleGoogleSignIn} \/>}/" src/pages/Login.tsx
# Two more edits, kept as a patch: show BROWSE-only objects (include_browse) and end the Keycloak session on sign-out.
COPY aml-ui.patch /tmp/aml-ui.patch
RUN git -C /src apply /tmp/aml-ui.patch
RUN bun install --frozen-lockfile
ENV REACT_APP_KEYCLOAK_AUTH_ENABLED=true \
    REACT_APP_KEYCLOAK_URL=https://keycloak.platform.localhost \
    REACT_APP_KEYCLOAK_REALM_ID=aml \
    REACT_APP_KEYCLOAK_CLIENT_ID=unity-catalog-ui \
    GENERATE_SOURCEMAP=false
RUN bun run build

FROM nginxinc/nginx-unprivileged:1.29-alpine
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /src/ui/build /usr/share/nginx/html
