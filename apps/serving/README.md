# aml-serving

Case API (FastAPI) in front of Postgres `case_mgmt`. Own dependencies and image, separate from the `aml` package.

    uv run --package aml-serving aml-serving      # http://localhost:8000/healthz
    uv run --package aml-serving pytest apps/serving
