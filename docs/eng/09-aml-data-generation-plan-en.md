# AML: Source Data Generation Plan (for a coding agent)

Document 09 (Vietnamese version: `vi/09-aml-data-generation-plan-vi.md`). It describes, step by step, how to build the **source side** of the system: generate AMLGentex data, prepare IBM AMLworld, download and pin an OpenSanctions snapshot, generate names and plant sanctions names into both sources, then replay each day into `aml-landing`. The output of this document is the input of the pipeline in document 08; everything after `aml-landing` (bronze, silver…) is **out of scope** here.

The document is written to be handed directly to a coding agent. Each step has: goal, input, output, how, and acceptance criteria. Where a step rests on something not yet verified, it says "**Check first**": the agent must check and report back before writing code that depends on that assumption.

## 0. General rules for the agent

1. **Do not change the data model.** Table names, column names, types and keys come exactly from document 03 and the file `AML_data_model_EN.xlsx`. If real data does not match (for example AMLGentex produces different columns from the documents), stop and report; do not change the schema yourself.
2. **Everything is reproducible.** One `master_seed` in the config file. Each step derives its own seed as `sha256(f"{master_seed}:{step_name}")`, so changing one step does not change the results of the others. Re-running with the same config must give **the same sha256** for every output file.
3. **Do not touch the original data.** The `dataset/ibm/` folder and the original OpenSanctions snapshot are read-only. Never write any file into `dataset/`. Everything generated goes into `_gen/` or into `aml-landing`. The repo's `.gitignore` must contain `dataset/` and `_gen/`; the agent checks this before running the first step.
4. **One name-normalisation function only,** in `aml/common/names.py`, shared by the Faker-name filter (step 5) and later by UC2. Do not write two versions.
5. **Stay within a laptop's resources.** IBM HI-Large has 179,702,229 transactions: read it as a stream or in chunks, never load the whole file into RAM.
6. **Use only the IBM variants in the config.** `dataset/ibm/` holds all 6 variants as a backup, but only the variants named in `ibm.variants` (HI-Large, LI-Large, HI-Small) are processed. Do not scan, split or read any other variant, even if its files are present.
7. **Language and libraries:** Python 3.11+, `pyarrow`, `duckdb` (splitting large files), `Faker`, `rapidfuzz` (Jaro-Winkler), `pyyaml`, `boto3` (MinIO through the S3 API), `pytest`. Give a reason for any other library.

## 1. Overview of the flow

![Overall data generation flow](../images/datagen-01-overview-en.png)

## 2. Suggested code layout (`aml-app` repo)

```
aml/common/names.py        # name normalisation + scoring, shared with UC2
aml/datagen/
  config.py                # reads and validates configs/datagen.yaml
  seeds.py                 # per-step seeds
  opensanctions.py         # S1, S4
  amlgentex.py             # S2, S3
  ibm_presplit.py          # S6
  names_faker.py           # S5
  plant.py                 # S6b, S7 (selection, alteration, writing the seeds)
  perturb.py               # the 6 alteration types
  staging.py               # S8
  manifest.py              # builds and checks _manifest.json
  replay.py                # S9
  cli.py                   # the aml-gen commands
tests/datagen/                # S10
configs/datagen.yaml
configs/amlgentex/aml_demo/    # seed config of AMLGentex
```

Command line (suggested):

```
aml-gen opensanctions pin --snapshot S0
aml-gen amlgentex run
aml-gen amlgentex inspect
aml-gen ibm presplit --variant HI-Large
aml-gen names build            # S4 + S5 + S6b + S7
aml-gen staging build          # S8
aml-gen staging prune --before 2025-02-01   # S9b, clean up days already dropped
aml-gen replay --date 2025-01-01
aml-gen replay --from 2025-01-01 --to 2025-01-31
```

## 3. Config file

```yaml
# configs/datagen.yaml
master_seed: 20261210
paths:
  work_dir: ./_gen                 # staging, not landing
  opensanctions_dir: ./_gen/opensanctions
landing:
  endpoint: http://localhost:9000   # on the laptop: kubectl port-forward svc/minio 9000:9000 -n aml
                                    # inside the source_replayer DAG: http://minio.aml.svc:9000
  bucket: aml-landing
  identity: svc-pipeline            # keys come from environment variables, never from this file
simulation:
  start_date: 2025-01-01            # business_date of step 0 (AMLGentex)
amlgentex:
  experiment_dir: configs/amlgentex/aml_demo
  shards: 1                         # increase for larger scale
ibm:
  raw_dir: ./dataset/ibm            # read-only; holds 6 variants but only those below are used
  variants:                         # variant name: subfolder
    HI-Large: large
    LI-Large: large
    HI-Small: small
staging:
  keep_after_drop: false            # if true, prune deletes nothing
opensanctions:
  dataset: default
  s0_date: null                     # filled in and locked by S1
  s1_date: null                     # demo snapshot, newer than S0
planting:
  n_amlgentex: 500                  # for the whole source, split by each shard's share of accounts
  n_ibm_per_variant: 500            # decided, see section 7, point 1
  topic_mix: {sanction: 0.6, pep: 0.4}
  perturbation_mix: {EXACT: 1, TYPO: 1, TOKEN_SWAP: 1, INITIAL: 1, TRANSLITERATION: 1, ALIAS: 1}
  collision_threshold: 0.85
faker:
  locales: [en_US, en_GB, sv_SE, de_DE]
```

## 4. Steps

### S1. Download and pin the OpenSanctions snapshot

- **Goal:** one fixed snapshot S0 used both for planting and for scoring, and a newer snapshot S1 used only to demonstrate re-screening.
- **Input:** the OpenSanctions bulk download, dataset `default` (sanctions, PEPs and other lists combined).
- **Output:** `work_dir/opensanctions/snapshot_date=<S0>/` with the original file, `sha256.txt` and `meta.json` (URL, download date, dataset); the same for S1. Write `s0_date` into the config.
- **How:** download the **FollowTheMoney JSON** export, because the `topics` field (sanction, PEP) is needed and the Simplified CSV does not have it. Store the file unchanged.
- **Check first:** the current file name and download URL on the OpenSanctions bulk page; the structure of one FollowTheMoney line (where `schema`, `properties.name`, `properties.alias`, `properties.topics`, `properties.country` are). OpenSanctions' free-use terms apply to non-commercial use; record them in `meta.json`.
- **Acceptance:** re-running S1 with the same `s0_date` does not download again; the sha256 of the S0 file matches `sha256.txt`.

### S2. Generate AMLGentex data

- **Goal:** generate a labelled transaction network over 365 days.
- **Input:** the config folder `configs/amlgentex/<name>/config/` (`data.yaml`, `accounts.csv`, `degree.csv`, `normalModels.csv`, `alertPatterns.csv`, `demographics.csv`); the seed from `seeds.py`.
- **Output:** per shard: `spatial/accounts.csv`, `spatial/alert_models.csv`, `spatial/normal_models.csv`, `temporal/tx_log.parquet`, plus a copy of the config used.
- **How:** run the generator as described in the AMLGentex README (a command of the form `uv run python scripts/generate.py --conf_file experiments/<name>/config/data.yaml`). Start with 10,000 accounts × 365 days, 1 shard. Record `random_seed`, `total_steps`, `start_date` and the config contents in the shard's `run_config.json` (the source of the bronze `run_config` table).
- **Check first:** the exact command and how the seed is passed in the AMLGentex version used; record the AMLGentex repo commit hash in `run_config.json`.
- **Acceptance:** two runs with the same seed give the same sha256 for `tx_log.parquet`. If the generator is not deterministic, stop and report.

### S3. Check the AMLGentex output schema

- **Goal:** confirm the generated files match document 03 before doing anything else.
- **Input:** the output of S2; the column tables in document 03, bronze `aml_amlgentex` section.
- **Output:** `work_dir/amlgentex/schema_report.md`: actual columns, actual types, row counts, the range of `step`, compared with the document.
- **How:** read the schemas with pyarrow and compare them with the expected column lists (`tx_log`: step, type, amount, nameOrig, nameDest, bankOrig, bankDest, daysInBankOrig/Dest, phoneChangesOrig/Dest, oldbalanceOrig/Dest, newbalanceOrig/Dest, isSAR, patternID, modelType; `accounts.csv`: ACCOUNT_ID, CUSTOMER_ID, INIT_BALANCE, SALARY, AGE, CITY, IS_SAR, BANK_ID; `alert_models`: modelID, type, accountID, isMain, sourceType, phase; `normal_models`: modelID, type, accountID, isMain).
- **Check first:** the current AMLGentex README lists only 5 columns for `accounts.csv` (ACCOUNT_ID, AGE, SALARY, CITY, INIT_BALANCE). This is the most likely mismatch.
- **Acceptance:** the report shows no missing columns. If a column is missing other than the three cases with a ready handling in section 7 point 3, **stop** and send the report; the data model must be changed and approved first.

### S4. Prepare the list of planting candidates

- **Goal:** extract from S0 the entities whose names can be planted.
- **Input:** snapshot S0 (S1).
- **Output:** `work_dir/names/candidates.parquet`: entity_id, entity_kind (`PERSON` or `ORG`), name, aliases (list), topics (list), countries (list), name_norm.
- **How:**
  - `PERSON` comes from `schema = Person`; `ORG` from `Organization`, `Company`, `LegalEntity`.
  - Keep only Latin-script names with at least 2 words and 5–60 characters (Faker names are Latin script; names in another script would never match and would distort the measurements).
  - Group by `topics`: `sanction` if a topic starts with `sanction`, `pep` if it has `role.pep`; drop entities in neither group.
  - Compute `name_norm` with `aml/common/names.py`: strip diacritics (NFKD), lower-case, drop characters that are not letters or digits, sort the words, collapse whitespace.
- **Acceptance:** each group (PERSON and ORG × sanction and pep) holds at least 5 times the number of names to plant; no empty `name_norm`.

### S5. Generate Faker names for AMLGentex and filter accidental matches

- **Goal:** every AMLGentex account has a name; no Faker name resembles the list.
- **Input:** `accounts.csv` of every shard; `candidates.parquet`; the locales in the config.
- **Output:** `work_dir/names/faker_names.parquet`: shard_id, account_id, customer_name, regen_count.
- **How:**
  - AMLGentex accounts have an age and a salary, so treat them as individuals: generate `first_name last_name` with Faker, picking the locale from each account's seed. Accounts with the same `CUSTOMER_ID` share one name, if that column exists (see S3).
  - Compare each name with **the whole** S0 list (not only the candidates): normalise, block on the first 2 characters of each sorted word, compute Jaro-Winkler with `rapidfuzz`. A score ≥ 0.85 means regenerate the name, up to 200 times; beyond 200, raise an error. **Filtering by score alone does not finish:** measured on the real S0 (about 1.9 million normalised names), 88% of plain Faker `first last` names score exactly 1.0 against some S0 name and only about 1% stay under 0.85. So every draw also goes through a pre-filter: **every word of the name must be absent from S0**; redraw from Faker (at most 50,000 times per round) until it holds, then compute the score. This lets about 15% of names through the 0.85 threshold per round. Work is parallel per customer; the result does not depend on the number of processes.
- **Acceptance:** no Faker name scores ≥ 0.85 against any S0 entity; the number of names equals the number of accounts.

### S6. Pre-split IBM data by day (staging)

- **Goal:** so that the replayer only copies files instead of re-reading a 179-million-row file every day.
- **Input:** `dataset/ibm/<subfolder>/<variant>_Trans.csv`, `<variant>_Patterns.txt`, `<variant>_accounts.csv` for each variant in `ibm.variants` (for example `dataset/ibm/large/HI-Large_Trans.csv`). Run this step on the laptop, where the data is; do not run it as a k8s Job.
- **Output:** `work_dir/ibm/<variant>/trans/business_date=D/part-*.parquet`; `patterns` and `accounts` copied as they are, converted to Parquet.
- **How:** stream the CSV with DuckDB, rename the two columns both named `Account` to `from_account_raw` and `to_account_raw` at read time, and write Parquet partitioned by the date of `Timestamp`. Change no other value (bronze keeps the source structure). Add a `variant` column.
- **Acceptance:** the partitions' row counts add up to the original file's row count. On the number of days: HI-Large has **165 calendar days** (2022-08-01 to 2023-01-12), of which the first 97 (to 2022-11-05) hold 99.98% of the rows; the 68 later days are the tails of laundering chains, a few thousand rows a day or fewer. The 97 in document 02 is the number of days with full volume. Every row is kept; nothing is trimmed. LI-Large has 164 days, HI-Small 18.

### S6b. Choose the IBM entities to plant

- **Goal:** choose about 500 entities per variant to rename.
- **Input:** the variant's `accounts` (S6); `candidates.parquet`.
- **Output:** a list of (variant, entity_id, entity_type, entity_kind to plant).
- **How:** derive `entity_type` from the prefix of `Entity Name` (of the form `<legal type> #<n>`). Mapping: `Individual`, `Sole Proprietorship` → plant a `PERSON` name; `Corporation`, `Partnership` → plant an `ORG` name; `Direct`, `Country` → never planted. Choose at random from the seed, **without looking at the label** (`Is Laundering`).
- **Check first:** there are very few `Individual` entities (document 03 lists it as rare); print the counts per legal type before choosing. Planting person names into `Sole Proprietorship` is decided (section 7, point 2); if there are not enough, take all that exist and report, do not block.
- **Acceptance:** every chosen entity exists in `accounts`; no entity is chosen twice.

### S7. Plant names and apply alterations

![Name planting flow](../images/datagen-02-planting-en.png)


- **Goal:** build the planted-name tables for both sources, with the answer key.
- **Input:** the chosen accounts (AMLGentex: `n_amlgentex` accounts chosen at random, split by each shard's share of accounts, without looking at `isSAR` or `IS_SAR`); the IBM entities from S6b; `candidates.parquet`; `faker_names.parquet`.
- **Output:**
  - `work_dir/names/customer_name_seed.parquet` (AMLGentex, every account): shard_id, ACCOUNT_ID, customer_name, planted_entity_id, planted_snapshot_date, perturbation_type. Accounts that are not planted keep their Faker name and have NULL in the last three columns.
  - `work_dir/names/entity_name_seed.parquet` (IBM, planted entities only): variant, entity_id, entity_name, planted_entity_id, planted_snapshot_date, perturbation_type.
- **How:**
  - Each chosen account or entity gets a different candidate (never reuse an OpenSanctions entity twice within one source), with the same `entity_kind`, following `topic_mix`.
  - Split the 6 alteration types evenly following `perturbation_mix`, applied to the candidate's main name:

| Type | How | Example |
|---|---|---|
| `EXACT` | Unchanged | Ivan Petrov |
| `TYPO` | 1–2 edits: swap two adjacent characters, replace, insert or delete one character; never the first character | Ivan Petorv |
| `TOKEN_SWAP` | Reverse the word order | Petrov Ivan |
| `INITIAL` | Shorten the middle name (or the first name if there are only 2 words) to its initial and a dot | Ivan S. Petrov |
| `TRANSLITERATION` | Apply a fixed table: ü→ue, ö→oe, ä→ae, ß→ss, é→e, and transliteration pairs such as v↔w, ph↔f, y↔j; if nothing applies, strip diacritics | Müller → Mueller |
| `ALIAS` | Use one of the candidate's Latin-script aliases; if it has none, pick another candidate | Another name in `aliases` |

  - Except for `EXACT`, the altered name must differ from the original.
- **Acceptance:** exactly `n_*` rows with a `planted_entity_id` per source; each alteration type holds 1/6 ± 1 rows; the SAR rate among planted accounts lies within the 95% confidence interval of the overall SAR rate (independence from the label).

### S8. Write the static source files to staging

- **Goal:** gather every file that will be dropped into landing, in the right layout.
- **Input:** the outputs of S2, S6, S7.
- **Output:** `work_dir/staging/<src>/<dataset>/...` with these datasets:

| Source | Dataset | Kind | When it is dropped into landing |
|---|---|---|---|
| amlgentex | `tx_log` | Daily | Each day D: rows with `start_date + step = D` |
| amlgentex | `accounts`, `alert_models`, `normal_models`, `customer_name_seed`, `run_config` | Static | Once, on the first simulated day |
| ibm | `trans` | Daily | Each day D: the partition from S6 |
| ibm | `patterns`, `accounts`, `entity_name_seed` | Static | Once, on the variant's first day |
| opensanctions | `snapshot` | Per snapshot | S0 on the first day; S1 when running the re-screening demo |

- **How:** split `tx_log` by day as in S6. Write Parquet (except the original OpenSanctions files, which keep their format).
- **Acceptance:** the daily `tx_log` row counts add up to the row count of `tx_log.parquet`.

### S9. Replayer: drop day D into `aml-landing`

- **Goal:** simulate a source system sending end-of-day files (document 08, section 2.2).
- **Input:** staging (S8), day D.
- **Output:** `s3://aml-landing/<src>/<dataset>/business_date=D/part-*.parquet` and `_manifest.json`.
- **How:**
  - Copy day D's files (plus the static files if D is the first day). Write `_manifest.json` **last**:

```json
{
  "source": "amlgentex",
  "dataset": "tx_log",
  "business_date": "2025-01-01",
  "drop_id": "20261210T091500Z",
  "schema_version": "1",
  "files": [{"path": "part-00000.parquet", "rows": 2731, "sha256": "…"}],
  "total_rows": 2731,
  "dropped_at": "2026-12-10T09:15:00Z"
}
```

  - Landing is immutable: if day D already has a manifest, do not overwrite; with `--redrop`, write into `business_date=D/drop_id=<new>/` and point a new manifest at it.
  - Use the `svc-pipeline` identity; MinIO keys come from environment variables.
  - On the laptop: start `kubectl port-forward svc/minio 9000:9000 -n aml` first; the endpoint is `http://localhost:9000`. If MinIO cannot be reached, stop with a clear message; do not retry forever.
  - Later this command is wrapped in the `source_replayer` DAG (document 08); here only the CLI is needed.
- **Acceptance:** row counts and sha256 in the manifest match the written files; re-running the same day changes nothing in landing.

### S9b. Clean up staging after dropping

- **Goal:** do not keep two copies of the same day (local staging and MinIO), to save disk space.
- **Input:** `work_dir/staging/`, a cut-off date `--before D`.
- **Output:** the `business_date < D` partitions in staging are deleted; `work_dir/staging/_pruned.log` records the date, dataset and number of files deleted.
- **How:**
  - Delete a partition only when the `_manifest.json` for exactly that day and dataset exists on `aml-landing`, and its row counts and sha256 match the staging files. If they do not match, keep the partition and report it.
  - Never delete static files (accounts, patterns, the two seed tables, run_config), OpenSanctions snapshots, or anything in `dataset/`.
  - Provide a `--dry-run` flag that prints what would be deleted without deleting it.
  - With `keep_after_drop: true` the command deletes nothing.
- **Note:** after cleaning up, re-dropping a deleted day means re-running S6 or S8 for that day. Because every step is deterministic (rule 2), the regenerated files are identical.
- **Acceptance:** after `prune --before D`, staging holds no day < D that has a matching manifest; all those days are still readable in landing; `--dry-run` changes nothing.

### S10. Acceptance tests

Written with `pytest` in `tests/datagen/`, runnable on a small config (500 AMLGentex accounts, a small slice of HI-Small) in CI.

| # | Check | Step |
|---|---|---|
| D1 | Two runs of the same config give the same sha256 for every file in staging | All |
| D2 | The AMLGentex schema matches document 03 | S3 |
| D3 | No Faker name matches S0 with a score ≥ 0.85 | S5 |
| D4 | The number of planted names per source matches the config; no OpenSanctions entity reused | S7 |
| D5 | The 6 alteration types are evenly distributed | S7 |
| D6 | The SAR rate of planted accounts does not differ from the overall rate (proportion test, 5% level) | S7 |
| D7 | Every `EXACT` name scores 1.0 against the original; every non-`EXACT` name differs from it | S7 |
| D8 | IBM: the `entity_type` of each planted entity matches the `entity_kind` of the planted name | S6b, S7 |
| D9 | Daily row counts add up to the source row counts, for both `tx_log` and `trans` | S6, S8 |
| D10 | The manifest matches the files; re-running does not overwrite landing | S9 |
| D11 | No file in staging or landing carries label columns except the datasets that are answer keys by nature (`tx_log`, `alert_models`, `normal_models`, `trans`, `patterns`, the two seed tables, and the AMLGentex `accounts` because its `IS_SAR` column is part of the source file, see document 03) | S8, S9 |
| D12 | `prune` deletes only days with a matching manifest in landing; never deletes static files; `--dry-run` changes nothing | S9b |

## 5. Boundary with what comes next

Work that is **not** part of this plan, so the agent does not overreach:

- Loading bronze, splitting labels into `aml_labels`, building `screening_truth` by `account_key`: that is the silver job (document 03). For IBM, `screening_truth` has one row for **every account** of a planted entity.
- Normalising `watchlist_entity` from a snapshot: that is the OpenSanctions DAG (document 08, section 2.1), but it must use **the same** `aml/common/names.py`.
- UC2 and UC6.

## 6. Order of work and milestones

| Milestone | Contains | Done when |
|---|---|---|
| M1 | S1, S2, S3 | S0 is pinned; AMLGentex is deterministic; the schema report shows no mismatch (or the mismatch was reported) |
| M2 | S4, S5 | The candidate list and clean Faker names exist |
| M3 | S6, S6b, S7 | Both seed tables exist; D4–D8 pass |
| M4 | S8, S9, S9b | One day can be dropped into MinIO and its staging cleaned up; D9, D10, D12 pass |
| M5 | S10 in CI | All of D1–D12 run in GitHub Actions on the small config |

## 7. Decisions made

The points that were open are settled below. The criteria: downstream UC2 measurements need enough samples in every group, and the agent must never be blocked by an open question.

1. **Names planted into IBM: 500 per variant** (`n_ibm_per_variant: 500`), 1,500 for IBM in total, plus 500 for AMLGentex. The three variants are separate universes, each measured on its own; 500 split over 6 alteration types gives about 83 samples per type, enough to compute recall per alteration type in UC2.
2. **Person names are planted into `Sole Proprietorship`** together with `Individual`. If the eligible entities (`Individual` + `Sole Proprietorship`) are fewer than the person names to plant, take all that exist, report the shortfall in the S6b report, and do **not** block the pipeline; never plant person names into `Corporation` or `Partnership`. The number of `ORG` names follows the share of eligible entities, and whatever remains of `n_ibm_per_variant` goes to the group that still has room.
3. **Things to check at run time (S1, S3) do not block all work:**
   - S3 allows three mismatches with a fixed handling, each recorded in `schema_report.md` together with a data-model change proposal for later approval: if `CUSTOMER_ID` is missing, treat each `ACCOUNT_ID` as one customer (one name per account); if `IS_SAR` is missing, derive it from `tx_log` (an account with at least one `isSAR = 1` transaction as `nameOrig` or `nameDest`); if `BANK_ID` is missing, derive it from the first `bankOrig` or `bankDest` seen in `tx_log`. Any other missing column means **stop**, as before.
   - S1: if the FollowTheMoney JSON structure differs from the description, change only the file reader and record the real structure in `meta.json`; do not change the meaning of the S4 output.
4. **Checked on real data (2026-12-11):** `entities.ftm.json` has the structure described (JSON lines, `schema`, `properties.name/alias/topics/country`). The AMLGentex `accounts.csv` (commit `4b9a69d`) **has all 8 columns**; their README is out of date, so S3 passes without any fallback. After the S4 filters: 675,310 `PERSON/pep`, 36,854 `PERSON/sanction`, 23,197 `ORG/sanction`. OpenSanctions has no PEP organisations, so `topic_mix` splits only the `PERSON` units; every planted `ORG` is a `sanction`.
5. **`HI-Large_Patterns.txt` is cut off** at exactly 4 MiB (4,194,304 bytes), in the middle of a `SCATTER-GATHER` case. S6 drops the final case that has no `END` line (14 rows) and records it in `patterns_report.json`; the other 5,042 cases are complete. Download the original again if the full file is needed.
6. **Unit of planting:** the customer (`CUSTOMER_ID`) for AMLGentex, the entity (`Entity ID`) for IBM; `n_*` counts units, not account rows. `perturbation_mix` and `topic_mix` are split exactly over the units (off by at most 1). An OpenSanctions entity is used once in the whole IBM source (not reused across variants).
7. **Landing layout for IBM:** `ibm/<dataset>/variant=<V>/business_date=D/part-*.parquet`, the manifest sits in the same folder and carries a `variant` field. `business_date` is the real date of `Timestamp` (2022-…), while AMLGentex runs on the simulated calendar starting at `simulation.start_date`; `aml-gen replay --date D` drops every source that has day D. IBM static files are dropped on the variant's first day; snapshot S0 on `start_date`. S1 can be pinned only once OpenSanctions has a newer export than S0, with `aml-gen opensanctions pin --snapshot S1`, then `aml-gen replay --date D --snapshot S1`.

## Sources

- AMLGentex: https://github.com/aidotse/AMLGentex
- OpenSanctions bulk data: https://www.opensanctions.org/docs/bulk/
- OpenSanctions Simplified CSV format: https://www.opensanctions.org/docs/bulk/csv/
- OpenSanctions free-use terms: https://www.opensanctions.org/docs/commercial/exemption/
