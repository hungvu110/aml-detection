# MLflow

Where the models and their versions are kept (document 08, section 7). **https://mlflow.aml.localhost**, sign in through Keycloak (realm `aml`).

MLflow says where a model is. Whether a version may run is not said here but in Postgres, `model_gov` (document 07): an alias `champion` that was not preceded by `VALIDATED`
there means nothing.

- Chart: `deploy/helm/mlflow` (ours). Application: `deploy/argocd/apps/mlflow.yaml` (wave 5). Image: `deploy/images/mlflow`, built and checked by CI.
- Records: the databases `mlflow` and `mlflow_auth` (`../postgres`). Files: the bucket `aml-mlflow`, only through MLflow, which alone has the key `mlflow-server` (`../minio`).
- Memory: about 0.5 GB, limit 1 GB. Its job workers are off (`MLFLOW_SERVER_ENABLE_JOB_EXECUTION`): they serve features for language models and take 2 GB more.

## Who may do what

The list is `rights` in `deploy/helm/mlflow/values.yaml`, and a change is a pull request, which starts the pod again. At every start the groups and machines get what the list
says and nothing else, and what somebody got on a model because they made it is taken back. Nobody is an administrator of MLflow, so nobody can change the list in its pages.

| Who | Experiments | Models |
|---|---|---|
| `grp_analyst` | make their own, start runs; those of `svc-mlops` (`svc-mlops/...`) only read | read |
| `grp_validator`, `grp_mlro`, `grp_auditor` | read | read |
| `svc-mlops` | start runs | register versions, set aliases |
| `access-console` | read, for the page on which a validator concludes | read |
| `svc-detect` | read, to score with the `champion` (DAG `score_transfers_ibm`) | read |
| `grp_investigator`, `grp_admin` | cannot sign in | |

MLflow has one right, `EDIT`, for registering a version and for setting an alias. An analyst with `EDIT` on models could make any version the `champion`, so only `svc-mlops`
has it: a model is submitted by the DAG `model_train_submit`, which an administrator of Airflow starts for an analyst.

The files of the registered versions are in the experiments of `svc-mlops`, so no person can replace them. The DAG `model_promote` compares the
file with the hash in `model_gov` before it moves `champion`. The scoring job cannot read `model_gov`: it compares the file with the hash that the version was registered with, which
only `svc-mlops` can write.

**When a person leaves:** take them out in Keycloak, and start the pod again. Their page ends with the session of Keycloak, but whoever signed in may have asked MLflow for an
access token, which lives up to a year. The start takes back every access token of everybody; who still needs one asks again.

**Sign out** ends the session of Keycloak too, except before the first sign-in after a start of the pod: until then the plugin does not know the address, and only MLflow forgets
the person.

**If the client `svc-mlops` is made again in Keycloak,** MLflow refuses it: its account belongs to the first one. The account must then be removed from the database `mlflow_auth`.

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
