# aml-detection

Implementation of the AML platform described in `docs/` (Vietnamese in `docs/vi`, English in `docs/eng`).
One repo, one folder per component. Each Python component has its own `pyproject.toml`, `src/`, `tests/`
and (if deployed) `Dockerfile`; they share one `uv.lock` through a uv workspace declared in the root `pyproject.toml`.

## Layout

| Path | Role | Docs | State |
|---|---|---|---|
| `libs/common/` | `aml-common`: name normalisation and scoring, shared | 09 | done |
| `datagen/` | `aml-datagen`: source side, CLI `aml-gen`. `sources/`, `naming/`, `landing/`; its own `configs/` | 09 | done |
| `serving/` | `aml-serving`: Case API (FastAPI), own Docker image | 06, 08 s5 | health endpoint |
| `ingestion/` | `aml-ingestion`: landing to bronze and table maintenance (Spark jobs), built into the Spark image | 08 s2, s3.4 | `ibm/trans` (three variants), `amlgentex/tx_log` and the eight static sets are mapped, with a quality gate; the first two run daily from Airflow, the static sets by hand once (`bronze_static_datasets`) |
| `processing/` | Bronze to silver to gold, features (Spark jobs) | 03, 08 s3 | placeholder |
| `mlops/` | Feast, training, `model_gov`, scoring, monitoring | 07, 08 s6 | placeholder |
| `governance/` | Table definitions from the contracts (`ddl.py`); ODCS to GX converter, quality gate, DataHub | 08 s8 | `ddl.py` done; the rest not started |
| `dags/` | Airflow DAGs (thin wrappers around the components) | 08 s3 | `schema_apply`, `bronze_*` loads, `aml_weekly` (table maintenance) |
| `contracts/` | ODCS v3 data contracts | 08 s8 | two bronze tables; no quality rules yet |
| `deploy/` | `helm/` (own charts: `serving`), `values/` (`minio`, `traefik`, `argocd`, `serving`), `argocd/` (project, root and one Application per app; **Argo CD deploys everything**, see `deploy/argocd/README.md`), `scripts/` (bootstrap and `validate.py`), `k8s/` (manifests, Kustomize); CI in `.github/workflows/` | 08 | partly done |
| `docs/` | Documentation | | |

A placeholder becomes a workspace member when it gets code (add it to `members` in the root `pyproject.toml`).
Not in git: `dataset/` (IBM files, read-only), `_gen/` (everything generated), `AMLGentex/` (a separate checkout).
Data paths in `datagen/configs/datagen.yaml` are relative to the repo root.

## Working with the repo

```bash
uv sync --all-packages --all-extras      # one virtualenv for every component
uv run pytest                            # all components; or: uv run pytest datagen
uv run --package aml-serving aml-serving # run one component
```

## Data generation (`datagen/`)

```bash
git clone --depth 1 https://github.com/aidotse/AMLGentex.git AMLGentex && (cd AMLGentex && uv sync)

uv run aml-gen opensanctions pin --snapshot S0       # B1  (2.6 GB)
uv run aml-gen amlgentex run && uv run aml-gen amlgentex inspect   # B2, B3
uv run aml-gen ibm presplit --variant HI-Large       # B6 (repeat for LI-Large, HI-Small)
uv run aml-gen names build                           # B4 + B5 + B6b + B7  (about 5 minutes)
uv run aml-gen staging build                         # B8  (moves the B6 partitions into staging)
uv run aml-gen replay --date 2025-01-01              # B9  (needs MinIO; or add --endpoint file:///some/dir)
uv run aml-gen staging prune --before 2025-02-01 --dry-run   # B9b
uv run pytest datagen                                # B10  (D1-D12 on a small config)
```

MinIO keys come from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`.
