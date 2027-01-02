# MinIO

MinIO for the AML lakehouse on the local Docker Desktop cluster. It is installed straight from the upstream
`minio/minio` chart (5.4.0): `values.yaml` holds only our overrides and `upstream-values.yaml` is the untouched
defaults of that chart (`helm show values minio/minio --version 5.4.0`), same shape, so the two can be compared key by key. One `helm upgrade --install` creates the buckets, the machine identities and their
policies defined in docs 06 and 08, plus the ingress.

|                              |                                                                                                  |
| ---------------------------- | ------------------------------------------------------------------------------------------------ |
| Release / namespace          | `minio` in `aml`                                                                                 |
| Chart                        | `minio/minio` 5.4.0 from `https://charts.min.io/` (no wrapper chart) |
| Server image                 | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z`                                                       |
| Client image (bootstrap job) | `pgsty/mc:RELEASE.2026-12-07T07-00-00Z`                                                          |
| Mode                         | `distributed`, 3 pods (StatefulSet `minio`) x 2 drives, parity EC:0 (each byte stored once; EC:3 until 23 Dec 2026), 60 Gi raw |
| Ingress controller           | Traefik, values in `../traefik` (namespace `ingress`)                                             |

## Install

Argo CD deploys MinIO from this folder (`deploy/argocd/apps/minio.yaml`), so change `values.yaml` through a pull request, not with
`helm upgrade`. The Secrets are made inside the cluster by `deploy/helm/platform-secrets` (none is in Git). The two `helm` lines are the manual path for a
cluster that has no Argo CD yet; see `deploy/argocd/README.md` for the flow and for how a running release is adopted.

```bash
deploy/scripts/create-tls.sh                          # local CA and wildcard certificate, Secret aml-local-tls (see HTTPS below)
helm upgrade --install traefik traefik/traefik --version 43.2.0 -n ingress --create-namespace -f deploy/values/traefik/values.yaml   # once
helm upgrade --install minio minio/minio --version 5.4.0 -n aml -f deploy/values/minio/values.yaml --wait
```

On a new machine run `helm repo add minio https://charts.min.io/` and `helm repo add traefik https://traefik.github.io/charts` first.

- Re-running `helm upgrade` is safe: the bootstrap job is idempotent (users and policies are re-applied, the lifecycle rule is cleared and re-added, so there is always exactly one).
- `helm uninstall minio -n aml` keeps the PVC and the Secrets. Deleting namespace `aml` deletes the data as well.
- Rotating the root password: patch `rootPassword` in the Secret `minio-root`, then delete the three pods **together** (`kubectl -n aml delete pod minio-0 minio-1 minio-2`).
  The nodes authenticate each other with the root credentials, so a rolling restart does not work. Data and the other users are not affected.
- Adding a machine identity: add its key to `minio-users` in `deploy/helm/platform-secrets/values.yaml` (the Job adds the missing key and never rotates existing ones), then to `users` and `policies` in `values.yaml`.

## Endpoints

| Use                                                                | URL                                                       |
| ------------------------------------------------------------------ | --------------------------------------------------------- |
| S3 API from the laptop (`aml-gen`, `datagen/configs/datagen.yaml`) | `https://minio.aml.localhost`                             |
| Web console                                                        | `https://minio-console.aml.localhost` (user `minio-admin`) |
| S3 API from pods (Spark, Airflow, the replayer DAG)                | `http://minio.aml.svc:9000`                               |
| Console from pods                                                  | `http://minio.aml.svc:9001`                               |

`*.localhost` resolves to the loopback address without any `/etc/hosts` entry, and Traefik publishes ports 80 and 443 on `localhost`, so no
`kubectl port-forward` is needed. These names only work on the machine that runs the cluster. Plain HTTP on port 80 is redirected (301) to HTTPS.
Pods talk to MinIO over plain HTTP inside the cluster; only the laptop-to-ingress hop is encrypted. Path-style addressing is used (the default of boto3 and
S3A with a custom endpoint).

## HTTPS

Traefik terminates TLS with a wildcard certificate for `*.aml.localhost` and `aml.localhost`, signed by a private CA. `deploy/scripts/create-tls.sh` creates
both and stores the certificate in the Secret `aml-local-tls` (namespace `aml`), which both ingresses use. It is idempotent: the CA (10 years) is created once and the
certificate (1 year) is re-issued only when it is missing or has less than 30 days left; re-run it, then `helm upgrade`, to renew.

The CA and the keys live **outside the repo**, in `~/.config/aml/tls/` (mode 700): `ca.crt`, `ca.key`, `tls.crt`, `tls.key`. Never commit them. Only `ca.crt` is meant to be
shared; anyone who trusts it accepts certificates signed by `ca.key`, so keep that key private.

Clients must trust the CA, otherwise they reject the certificate:

| Client | How |
|---|---|
| Brave / Chrome (Linux) | `certutil -d sql:$HOME/.pki/nssdb -A -t "C,," -n "AML local CA" -i ~/.config/aml/tls/ca.crt`, then restart the browser |
| Firefox | Settings, Privacy and Security, Certificates, View Certificates, Authorities, Import `ca.crt`, tick "trust to identify websites" |
| System tools (`curl`, `requests`, `mc`) | `sudo cp ~/.config/aml/tls/ca.crt /usr/local/share/ca-certificates/aml-local-ca.crt && sudo update-ca-certificates` |
| `aml-gen` | `landing.ca_bundle: ~/.config/aml/tls/ca.crt` in `datagen/configs/datagen.yaml` (already set); not needed once the CA is in the system store |
| boto3 / AWS CLI | `export AWS_CA_BUNDLE=~/.config/aml/tls/ca.crt` |
| Spark and other pods | Not needed: pods use `http://minio.aml.svc:9000` inside the cluster |

## Configuration

Everything below is set in `values.yaml` (top-level keys of the upstream chart; compare with `upstream-values.yaml`).

| Area              | Setting                      | Value                                                         | Reason                                                                                                                   |
| ----------------- | ---------------------------- | ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| Naming            | `fullnameOverride`           | `minio`                                                       | Service is `minio.aml.svc`, as in docs 08 and 09                                                                         |
| Root login        | `existingSecret`             | `minio-root` (keys `rootUser`, `rootPassword`)                | No password in Git                                                                                                       |
| Topology          | `mode`, `replicas`, `drivesPerNode` | `distributed`, 3, 2                                    | MinIO needs at least 4 drives, so 3 pods need 2 drives each. Parity EC:0 (`MINIO_STORAGE_CLASS_STANDARD`): no copy, so MinIO stops while any pod is down; all drives share one VM disk, so parity never covered that disk |
| Resources         | requests / limits (per pod)  | 150m CPU, 768 Mi / 1 CPU, 1.5 Gi                              | 3 pods: 2.25 Gi guaranteed, 4.5 Gi at most (doc 08 s10 budgets 3-4 Gi for Postgres, MinIO, Keycloak, UC and OPA together) |
| Bootstrap job     | requests                     | 128 Mi per step (chart default)                               | Runs on every install and upgrade                                                                                        |
| Storage           | `persistence`                | 10 Gi per drive x 6 drives = 60 Gi raw, `hostpath`, `ReadWriteOnce` | `size` is per drive. EC:3 leaves about 30 Gi usable: landing 13 Gi now, bronze about 15 later; the host has 92 Gi free |
| Services          | `service`, `consoleService`  | `ClusterIP`, ports 9000 and 9001                              | Reached through the ingress or inside the cluster                                                                        |
| Ingress (API)     | `ingress`                    | class `traefik`, host `minio.aml.localhost`, TLS `aml-local-tls`, entrypoint `websecure` | HTTPS only; Traefik has no request-size limit by default, so large Parquet uploads work |
| Ingress (console) | `consoleIngress`             | class `traefik`, host `minio-console.aml.localhost`, TLS `aml-local-tls`, entrypoint `websecure` | |
| Environment       | `MINIO_BROWSER`              | `on`                                                          | Console enabled                                                                                                          |
|                   | `MINIO_BROWSER_REDIRECT_URL` | `https://minio-console.aml.localhost` | Console redirects and login work behind the ingress |
|                   | `MINIO_SERVER_URL`           | not set | Setting it to the public name breaks console login: the console backend calls this URL from inside the pod, where `*.localhost` is the pod's own loopback |
| Lifecycle         | `customCommands`             | `aml-landing`: expire after 30 days; `aml-sparklogs`: 14 days on `events/eventlog_v2_*`                           | Doc 08 s4.4                                                                                                              |

`hostpath` does not enforce the size and cannot be expanded. If 30 Gi usable is not enough, raise `persistence.size`, delete the six claims (`export-N-minio-M`) and replay.
Switching from `standalone` to `distributed` is not an in-place migration: the old claim is removed, so the buckets start empty and landing must be replayed (`aml-gen replay`, about 2 minutes).
Traefik (`../traefik/values.yaml`, see `../traefik/README.md`) is requested at 100m CPU / 128 Mi and limited to 500m / 256 Mi; the chart defaults give a
`LoadBalancer` on ports 80 and 443 and make `traefik` the default `IngressClass`. The values add a permanent redirect from the `web` entrypoint to `websecure`.

## Buckets (doc 08 s4.2, doc 06 s6.2)

One bucket per security group, so that policies stay simple to write and verify.

| Bucket         | Contents                                           | Settings                               | Written by                                   |
| -------------- | -------------------------------------------------- | -------------------------------------- | -------------------------------------------- |
| `aml-landing`  | Raw source files, immutable                        | Lifecycle: expire after 30 days        | `svc-pipeline` (replayer, OpenSanctions DAG) |
| `aml-bronze`   | `bronze` schema of both source catalogs            |                                        | `svc-pipeline`                               |
| `aml-lake`     | `silver`, `features`, `gold`, `ml`, `aml_analysis` |                                        | Per the matrix in doc 06                     |
| `aml-labels`   | `aml_labels.*`, including the 8-week holdout       |                                        | `svc-pipeline`                               |
| `aml-config`   | `aml_shared.*`                                     |                                        | none yet (empty: the fx rates ship in the image) |
| `aml-audit`    | Access logs                                        | Object lock on (versioning is implied), default retention GOVERNANCE 5 years | `access-console` (put only, under `access-console/`) |
| `aml-mlflow`   | MLflow artifacts                                   |                                        | `mlflow-server`                              |
| `aml-evidence` | The conclusions of the validators (doc 07)                          | Versioning on                          | `access-console`; `validator-app` is not used                             |
| `aml-sparklogs` | Spark event logs, folder `events/` (doc 08 s3.6) | Unversioned on purpose (`versioning: unchanged`, see the note in `values.yaml`); lifecycle: expire after 14 days (only `events/eventlog_v2_*`); marker `events/.keep` | The six job identities (below) |

Prefix layout follows the sample of doc 06 s7.2: `aml-lake/{silver,features,ml,aml_analysis}/...`, `aml-lake/gold/<table>/...`
and `aml-labels/<table>/...`.

## Accounts

The access key is the user name. Humans have no MinIO key (doc 06 T16). Secret keys are generated inside the cluster by `deploy/helm/platform-secrets`, stored in the Secret
`minio-users` (one key per account) and never printed:

```bash
kubectl -n aml get secret minio-users -o jsonpath="{.data['svc-pipeline']}" | base64 -d     # any account below
kubectl -n aml get secret minio-root  -o jsonpath="{.data.rootPassword}" | base64 -d         # root, user minio-admin
```

Each account has one policy with the same name. Deny always beats Allow. In the tables below, **R** is read (`GetObject`), **W** is write
(put, delete, abort multipart upload) and **RW** is both; Delta tables need RW on the prefixes a job writes, because it also reads the
transaction log. Every policy also grants `ListBucket` on the buckets it touches.

### Defined in the documents (doc 06 s2.2: eight machine identities)

| Account        | Role                                                      | Read                                                                                                                | Write                                                                                         | Explicit deny                                                                                                                                                                 |
| -------------- | --------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `svc-pipeline` | Ingestion, label separation, bronze to silver to features | `aml-config`                                                                                                        | RW `aml-landing`, `aml-bronze`, `aml-labels`, `aml-lake/silver`, `aml-lake/features`          | none                                                                                                                                                                          |
| `svc-detect`   | UC1, UC3, UC4 (doc 06 s7.2)                               | `aml-lake/silver`, `features`; `aml-config`                                                                         | W `aml-lake/features`, `gold/alert_raw`, `gold/graph_pattern_hit`, `gold/customer_risk_daily` | all actions on `aml-labels`, `aml-bronze`                                                                                                                                     |
| `svc-screen`   | UC2 screening                                             | `aml-lake/silver`; `aml-config`                                                                                     | RW `aml-lake/gold/screening_hit`                                                              | all actions on `aml-labels`, `aml-bronze`                                                                                                                                     |
| `svc-case`     | UC5 case grouping                                         | `aml-lake/silver/transaction`; `gold/{alert_raw,graph_pattern_hit,customer_risk_daily,screening_hit}`; `aml-config` | RW `aml-lake/gold/aml_case`, `gold/case_alert`                                                | all actions on `aml-labels`, `aml-bronze`                                                                                                                                     |
| `svc-eval`     | UC6 measurement                                           | `aml-lake/features`; `aml-lake/silver/transaction` and `account_edge_daily`; `aml-labels`; `aml-config`                                                                     | RW `aml-lake/gold/*` and `aml-lake/aml_analysis/*`                                            | writes on the six detection and case tables (`alert_raw`, `graph_pattern_hit`, `customer_risk_daily`, `screening_hit`, `aml_case`, `case_alert`); all actions on `aml-bronze` |
| `svc-mlops`    | Training sets, training, monitoring (doc 07)              | `aml-lake/features`; `aml-labels`; `aml-config`; list only on `aml-evidence`                                        | RW `aml-lake/ml`, `gold/model_monitoring`, `aml_analysis/dq`                                  | read and write on `aml-labels/laundering_pattern`, `aml-labels/screening_truth`; all actions on `aml-bronze`                                                                  |
| `svc-metadata` | Pushes metadata to DataHub                                | `aml-lake/aml_analysis/dq` only                                                                                     | none                                                                                          | all actions on `aml-labels`, `aml-bronze`                                                                                                                                     |
| `svc-history`  | Serves the Spark History Server (doc 08 s3.6)             | `aml-sparklogs/events` only; explicit Deny on `aml-labels`, `aml-bronze`, `aml-lake` | none |

**Event logs.** The six job identities above (`svc-pipeline` to `svc-mlops`) also hold `PutObject`, `GetObject`, `DeleteObject`, `AbortMultipartUpload` and a prefix-limited
`ListBucket` on `aml-sparklogs/events/`, so each Spark job can write its own event log. `GetObject` is needed because S3A checks a path with HEAD before it writes, and `DeleteObject` because Spark renames its `.inprogress` marker when the
job ends (on S3 a rename is a copy plus a delete). So a job identity can read and delete another job's log (doc 06 s6.2 accepts this: logs are monitoring data;
test G18 checks they hold no secrets). `svc-history` is read-only. The 14-day clean-up is still a lifecycle rule.

### Derived from the documents (the role exists, the account name is mine; rename in `values.yaml` if you prefer)

| Account         | Source                                                                           | Read                                | Write                 | Explicit deny                                                                                                                              |
| --------------- | -------------------------------------------------------------------------------- | ----------------------------------- | --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `mlflow-server` | Doc 06 s6.2: the MLflow server has its own key limited to `aml-mlflow`           | `aml-mlflow`                        | RW `aml-mlflow`       | none                                                                                                                                       |
| `validator-app` | Doc 06 s6.2: the validator stores reports through an app                         | `aml-evidence` (including versions) | put on `aml-evidence` | delete of objects and versions                                                                                                             |
| `access-console` | Doc 14 s8: the console's hourly copy to `aml-audit` (locked 5 years, GOVERNANCE) | `aml-evidence/model-validation/*`, and the default retention of `aml-audit` | put on `aml-audit/access-console/*` and `aml-evidence/model-validation/*` | reading `aml-audit`, list, delete, and changing the lock or the bucket |
| `minio-admin`   | Root (doc 06 `infraAdmin`/`iamAdmin`), used by the console and the bootstrap job | everything                          | everything            | none                                                                                                                                       |

The AML Access Console writes `aml-audit` as `access-console` (doc 14 s8). Not created yet: accounts for the other log sources of doc 06 s8.2 (MinIO audit, Keycloak), and none for the `auditor` role
(people have no keys; they go through Kyuubi).

## What is on the server now

After the replay of 12 Dec 2026, `aml-landing` holds 727 unit-days: 1,454 objects (727 data files and 727 `_manifest.json`), 13 GiB.

| Source                    | Unit-days                                     | Layout under `aml-landing/`                                                                                                                                                         |
| ------------------------- | --------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| AMLGentex `tx_log`        | 365                                           | `amlgentex/tx_log/business_date=D/`                                                                                                                                                 |
| AMLGentex static tables   | 5                                             | `amlgentex/{accounts,alert_models,normal_models,customer_name_seed,run_config}/business_date=2025-01-01/`                                                                           |
| IBM `trans`               | 165 (HI-Large), 164 (LI-Large), 18 (HI-Small) | `ibm/trans/variant=V/business_date=D/`                                                                                                                                              |
| IBM static tables         | 9                                             | `ibm/{accounts,patterns,entity_name_seed}/variant=V/business_date=D0/`, where `D0` is the first day of that variant (2022-08-01 for HI-Large and LI-Large, 2022-09-01 for HI-Small) |
| OpenSanctions snapshot S0 | 1                                             | `opensanctions/snapshot/business_date=2025-01-01/` (`entities.ftm.json`, 2.4 GiB, plus the manifest)                                                                                |

Static tables and the snapshot are dropped once, on the first day of their source; there is no separate `static/` folder on landing.
All other buckets are empty.

## Verification (12 Dec 2026)

- **Server, through the ingress (35 checks):** S3 and console reachable; 8 buckets; versioning on `aml-evidence`; object lock on `aml-audit`; one 30-day rule on
  `aml-landing` (also after two repeated upgrades); 29 allow and deny cases, including doc 06 T1 and T3 (`svc-detect` is refused on `aml-labels`
  and `aml-bronze`).
- **Landing data (13 checks):** one manifest per unit-day and no extras; manifests match the staged files (rows, sha256); every manifest was written after its data
  files; all 727 objects re-downloaded and hashed equal their manifest; row totals equal the source tables; the snapshot has the pinned sha256; landed bytes equal
  staged bytes. A second replay skipped all 727, and `staging prune --dry-run` planned a delete for all 712 staged days without touching them.
- **HTTPS (12 Dec 2026):** HTTP answers 301 to HTTPS; both hosts verify against the AML CA and are rejected without it; console login returns 204 (it failed
  with 503 "network error" while `MINIO_SERVER_URL` was set); boto3 lists the 8 buckets over HTTPS; `aml-gen replay` over HTTPS with `landing.ca_bundle` skipped the landed days.
  The plain-HTTP checks above were run before HTTPS was enabled and would now need the CA and `https://`.
- **Spark event logs (12 Dec 2026).** A real `SparkPi` job run as `svc-pipeline` and as `svc-detect` wrote its event log through S3A and finished cleanly once `DeleteObject` and the key `events` were in the
  policies (the first run failed on both, see doc 08 s3.6). `svc-history` is refused on `aml-lake`, `aml-labels` and `aml-bronze`, cannot write or delete, and reads only `aml-sparklogs/events`. The History Server listed
  both jobs as completed within a minute; no MinIO secret key appears in an event log.
- The test scripts are not in the repo yet.

## Notes and open points

- **Image.** `quay.io/minio/minio` and `minio/minio` on Docker Hub no longer exist (MinIO stopped publishing images). The chart uses the community
  fork `pgsty/minio` and `pgsty/mc`, pinned by tag. Check the fork before using it outside a lab, or build the image from source.
- **Holdout.** The Deny on the 8-week holdout partitions for `svc-mlops` is a TODO until `holdout_start` is set (doc 06 s7.1).
- **Prefix assumption.** If the Delta table paths differ from the layout above, update the policies.
- **No identity has MinIO admin rights** but root. The user `access-sync` (IAM admin, for an `access_sync` DAG that was never written) was removed on 25 Dec 2026: the chart only creates users, so `customCommands` removes it and its policy, idempotently (tested in `access-console/e2e/audit_e2e.py`). Its old key stays in the Secret `minio-users`, unused (platform-secrets adds keys, it never deletes one). When `aml_shared` gets data, a loader identity that writes only `aml-config` comes with it.
- **Lifecycle.** `aml-landing` expires after 30 days by object age (about 11 Jan 2027 for the current data). Doc 08 says 30 days after bronze loads successfully, which MinIO cannot express.
- **Config changes restart the whole cluster.** The chart hashes the policies, users and buckets into the pod template (`checksum/config`) and the StatefulSet has `podManagementPolicy: Parallel`, so a change to any of them replaces all three pods at once. Data is not affected, but MinIO is unavailable for a short while (not measured). A change to a Service or an Ingress, such as an annotation, restarts nothing.
- **Landing is immutable.** A day with a manifest is skipped on replay; `aml-gen replay --redrop` writes into a `drop_id=` folder instead.
