# aml-access-console

The policy admin of OPA (doc 14). Phase 1: the versions of the policy data in Postgres `aml_access`, served to OPA as a
signed bundle at `/bundles/aml-policy.tar.gz`. Own dependencies and image, like `serving/`.

    uv run --package aml-access-console --extra dev pytest access-console
    ACCESS_CONSOLE_TEST_PG=postgresql://... uv run --package aml-access-console --extra dev pytest access-console   # also the Postgres tests

In the cluster (namespace `aml`), version 1 comes from the file that OPA used until then:

    kubectl -n aml exec -i deploy/access-console -- aml-access-console import --actor <you> --reason "import of data.json" \
      < deploy/helm/opa/files/data.json
    kubectl -n aml exec deploy/access-console -- aml-access-console live
