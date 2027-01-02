# MLflow

Where the models and their versions are kept (document 08, section 7). **https://mlflow.aml.localhost**, sign in through Keycloak (realm `aml`).

MLflow says where a model is. Whether a version may run is not said here but in Postgres, `model_gov` (document 07): an alias `champion` that was not preceded by `VALIDATED`
there means nothing.

- Chart: `deploy/helm/mlflow` (ours). Application: `deploy/argocd/apps/mlflow.yaml` (wave 5). Image: `deploy/images/mlflow`, built and checked by CI.
- Records: the databases `mlflow` and `mlflow_auth` (`../postgres`). Files: the bucket `aml-mlflow`, only through MLflow, which alone has the key `mlflow-server` (`../minio`).
- Memory: about 0.5 GB, limit 1 GB. Its job workers are off (`MLFLOW_SERVER_ENABLE_JOB_EXECUTION`): they serve features for language models and take 2 GB more.

## Who may do what

The list is `rights` in `deploy/helm/mlflow/values.yaml`, and a change is a pull request. At every start the rights become exactly those of the list. Nobody is an administrator
of MLflow, so nobody can change them in its pages.

| Who | Experiments | Models |
|---|---|---|
| `grp_analyst` | start runs | read |
| `grp_validator`, `grp_mlro`, `grp_auditor` | read | read |
| `svc-mlops` | start runs | register versions, set aliases |
| `grp_investigator`, `grp_admin` | cannot sign in | |

MLflow has one right, `EDIT`, for registering a version and for setting an alias. An analyst with `EDIT` on models could make any version the `champion`, so only `svc-mlops`
has it: an analyst submits a model through the DAG.

An analyst can still write files into a run, also into one of `svc-mlops`. So a job that loads a model compares the file with the hash in `model_gov`, and takes nothing else.

## A job signs in

With the token of its Keycloak client, the one it has for Unity Catalog. Its audience `mlflow` comes from `../keycloak/values.yaml`.

```
MLFLOW_TRACKING_URI=http://mlflow.aml.svc.cluster.local:5000
MLFLOW_TRACKING_TOKEN=<access token of svc-mlops>
```

## Upgrade

MLflow and the plugin change every few days, and the plugin depends on the names of MLflow's calls. Change both versions in `deploy/images/mlflow/requirements.txt` in one pull
request: the end-to-end check tries every line of the table above with a real Keycloak. Both move their tables at the start, and only forward, so take a backup first
(`deploy/scripts/backup.sh`).
