# aml-detection

Implementation of the AML platform described in `docs/` (Vietnamese in `docs/vi`, English in `docs/eng`).

## Layout

| Path | Role | Docs |
|---|---|---|
| `aml/common/` | Shared helpers (name normalisation and scoring) | 09 |
| `aml/datagen/` | Source side: AMLGentex, IBM presplit, name planting, staging, replayer. CLI `aml-gen` | 09 |
| `aml/ingestion/` | Landing to bronze | 08 s2 |
| `aml/processing/` | Bronze to silver to gold, features | 03, 08 s3 |
| `apps/serving/` | Case API (FastAPI), its own package and Docker image (`aml-serving`) | 06, 08 s5 |
| `aml/mlops/` | Feast, training, `model_gov`, scoring, monitoring | 07, 08 s6 |
| `aml/governance/` | ODCS to GX converter, quality gate, DataHub | 08 s8 |
| `dags/` | Airflow DAGs (thin wrappers around `aml/`) | 08 s3 |
| `contracts/` | ODCS v3 data contracts | 08 s8 |
| `deploy/` | Kubernetes, Argo CD manifests | 08 |
| `configs/` | `datagen.yaml` and the AMLGentex seed config (`configs/amlgentex/aml_demo`) | 09 |
| `tests/<module>/` | One test folder per module | |

Only `aml/common`, `aml/datagen` and `apps/serving` (a health endpoint) have code so far; the other packages are placeholders. `apps/*` are uv workspace members that share `uv.lock`. Not in git:
`dataset/` (IBM files, read-only), `_gen/` (everything generated), `AMLGentex/` (a separate checkout).

## Data generation

```bash
uv sync --extra dev
git clone --depth 1 https://github.com/aidotse/AMLGentex.git AMLGentex && (cd AMLGentex && uv sync)

uv run aml-gen opensanctions pin --snapshot S0       # B1  (2.6 GB)
uv run aml-gen amlgentex run && uv run aml-gen amlgentex inspect   # B2, B3
uv run aml-gen ibm presplit --variant HI-Large       # B6 (repeat for LI-Large, HI-Small)
uv run aml-gen names build                           # B4 + B5 + B6b + B7  (about 5 minutes)
uv run aml-gen staging build                         # B8  (moves the B6 partitions into staging)
uv run aml-gen replay --date 2025-01-01              # B9  (needs MinIO; or add --endpoint file:///some/dir)
uv run aml-gen staging prune --before 2025-02-01 --dry-run   # B9b
uv run pytest tests                                  # B10  (D1-D12 on a small config)
```

MinIO keys come from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`.
