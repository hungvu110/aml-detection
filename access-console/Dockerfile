# Build from the repo root: docker build -f access-console/Dockerfile -t aml-access-console .
# The official opa binary runs the golden questions of a draft before Apply (doc 14 guard G1): the same OPA as the cluster's.
FROM openpolicyagent/opa:1.23.2-static AS opa

FROM python:3.12-slim
WORKDIR /app
COPY --from=opa /opa /usr/local/bin/opa
# The golden questions and their Rego test (uc.rego and bootstrap.json come from the ConfigMap opa-policy, mounted at /policy).
COPY deploy/helm/opa/tests/golden.json deploy/helm/opa/tests/golden_test.rego \
     deploy/helm/opa/tests/golden_identities.json /app/golden/
COPY access-console/pyproject.toml ./
COPY access-console/src ./src
RUN pip install --no-cache-dir .
USER 10001
EXPOSE 8080
CMD ["aml-access-console", "serve"]
