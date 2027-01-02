# AML: Minimal Model Governance

Document 07, following document 06 (access control). The goal: enough to show that **the person who builds a model is not the person who validates it**, and that **a model only runs after it has been validated**, without adding any new system. The changes this implies for other documents were approved and applied on 10 Dec 2026 (section 7).

## 1. Decisions

| # | Question | Decision |
|---|---|---|
| Q1 | Which models are governed | M1 to M4 |
| Q2 | What happens when revalidation is overdue | Flag only, never block |
| Q3 | Out-of-time validation set (holdout) | The last 8 weeks of data, readable only by the validator |
| Q4 | Rules and thresholds (R1…) | Not part of this process yet |

On the framework: the idea of "effective challenge" (a validator independent of the developer) comes from the SR 11-7 guidance. According to summaries by EY and IBM, SR 11-7 was replaced by SR 26-2 in April 2026; **I have not read the original text**, so this document only uses the principles common to both: independent validation and ongoing monitoring. The rules of the State Bank of Vietnam (NHNN) **have not been checked**.

## 2. Roles: one new role, one new machine identity

| Role | What it does | In document 06 | Notes |
|---|---|---|---|
| Developer | Builds features, trains and submits models | `analyst` (existing) | Cannot read the holdout |
| Validator | Validates independently; concludes pass or fail | **New group `validator`** | Can read the holdout; the validator's conclusion **is also the approval** |
| `svc-mlops` | Scheduled training, runs the gate, activates validated versions, monitors | **New machine identity** | The only identity allowed to set the `champion` alias |
| `auditor` | Reads the whole trail | `auditor` (existing) | Unchanged |

Two things were dropped from the first draft: a separate **approver** role (the validator's conclusion already is the approval) and an **owner** role (one accountable person, named in the documentation, needs no technical rights). What is lost: there is no second, business-side signature. If one is needed later, it comes back as one `APPROVED` state and one role, without redesigning anything.

The row "model to `champion`: `analyst` proposes, `mlro` approves" in table 4.3 of document 06 becomes "`analyst` submits, `validator` validates, `svc-mlops` activates" (section 7).

## 3. Lifecycle

![model lifecycle](../images/governance-01-model-lifecycle-en.png)

*Figure: the lifecycle of one model version · who may make each transition*

| Step | State | Who | Conditions |
|---|---|---|---|
| 1 | `DRAFT` | Developer | Training; `trainset_manifest` records the inputs |
| 2 | `SUBMITTED` | Developer | Automatic tests pass (including the label-leak check, T13); the artifact hash and MLflow `run_id` are frozen from here on |
| 3 | `VALIDATED` or `REJECTED` | Validator (not the developer) | Reproduces results from the frozen hash; scores on the 8-week holdout; writes a report to MinIO, whose path is stored in `report_uri` (required) |
| 4 | `ACTIVE` | `svc-mlops` | Only from `VALIDATED`; the hash must match the frozen one; sets the `champion` alias; the previous version becomes `RETIRED` |
| 5 | Monitoring | `svc-mlops` | Writes `gold.model_monitoring` as today; 12 months after validation, a flag appears in the view |
| 6 | Rollback | `svc-mlops` | Moves a `RETIRED` version back to `ACTIVE`; since `RETIRED` can only be reached from `ACTIVE`, that version was certainly validated |

**The 8-week holdout** (Q3): the last 8 weeks, never used for training or threshold selection; it holds labels, so it belongs to the most sensitive class (C5), lives in the labels catalog and is readable only by the validator. Each revalidation cycle takes a fresh holdout, because a holdout used repeatedly slowly "leaks".

**One model runs in shadow (2 January 2027).** The transfer model of IBM did not pass its look at the holdout (78 percent of the cases, where 85 were needed), and the owner chose to run it beside the rules all the same. It is `ACTIVE`, because only an approved file may score, but every alert it makes is marked `is_shadow` and nobody works on it. That is fixed in the code of the scoring job, and there is no new state for it. To let its alerts count is another decision, with days that nobody has looked at yet.

**Deliberately left out:** shadow runs as a state of their own, automatic demotion on drift, risk tiers, separate findings and approval tables, object lock for evidence. Each one is another state or another table; add it when there is a real need.

## 4. One table, one function on Postgres (tested)

The same pattern as the case lifecycle in document 06 (section 7.3): roles only have `SELECT`, and every state change goes through one `SECURITY DEFINER` function.

**In the repository since 2 January 2027:** `deploy/helm/postgres/files/aml_ops.model_gov.sql`, run by the provisioner Job of the Postgres chart, in a database of its own, `aml_ops`. That file is the one that counts; the sample below is the idea. What to know about it:

- **A missing hash is refused.** In the first sample `svc-mlops` could activate a `VALIDATED` version without giving a hash: the comparison with a missing value is NULL, and `IF NOT (NULL)` raises nothing. G1 to G10 had tried a wrong hash, not a missing one. The sample is corrected too (`IS NOT TRUE`).
- **`model_gov.draft(model_id)`** makes the next version as a `DRAFT`, for `role_developer` only. The roles may only read the table, so without it no version could begin.
- **Forms are checked:** a hash is 64 hexadecimal digits, a report is not empty, and every step says who makes it.
- **The MLflow `run_id`** is frozen with the hash (`mlflow_run_id`), and a run is submitted once. So is a file, until it is `REJECTED`.

**The logins** are `model_developer` and `model_mlops`, each a member of one role (`deploy/values/postgres/values.yaml`), and `model_validator`, which only the AML Access Console has. Only the file that `report_uri` names is a conclusion: another one in `aml-evidence` was an attempt that Postgres refused. A login of one side must never be a member of the role of the other: `app.user_id` is what the login says, so the separation of developer and validator rests on the two logins.

```sql
CREATE SCHEMA IF NOT EXISTS model_gov;

CREATE TABLE model_gov.model_version (
    model_id        text NOT NULL,
    version         int  NOT NULL,
    status          text NOT NULL DEFAULT 'DRAFT'
        CHECK (status IN ('DRAFT','SUBMITTED','VALIDATED','REJECTED','ACTIVE','RETIRED')),
    developer       text NOT NULL,
    validator       text,
    artifact_sha256 text,          -- artifact hash, frozen on submission
    mlflow_run_id   text UNIQUE,   -- where the artifact is, frozen with it
    report_uri      text,          -- validation report (a file in MinIO)
    validated_at    date,
    PRIMARY KEY (model_id, version),
    CONSTRAINT validator_not_developer CHECK (validator IS NULL OR validator <> developer)
);
CREATE UNIQUE INDEX one_active_per_model ON model_gov.model_version (model_id) WHERE status = 'ACTIVE';

ALTER TABLE model_gov.model_version ENABLE ROW LEVEL SECURITY;
CREATE POLICY see_all ON model_gov.model_version FOR SELECT USING (true);

CREATE ROLE role_developer NOLOGIN;
CREATE ROLE role_validator NOLOGIN;
CREATE ROLE role_mlops     NOLOGIN;
CREATE ROLE role_auditor   NOLOGIN;
GRANT USAGE  ON SCHEMA model_gov TO role_developer, role_validator, role_mlops, role_auditor;
GRANT SELECT ON model_gov.model_version TO role_developer, role_validator, role_mlops, role_auditor;

-- Flag only, never block: an ACTIVE version validated more than 12 months ago shows up in this view.
CREATE VIEW model_gov.v_revalidation_overdue AS
SELECT model_id, version, validated_at,
       validated_at + interval '12 months' AS due_on,
       validated_at + interval '12 months' < current_date AS overdue
FROM model_gov.model_version WHERE status = 'ACTIVE';
GRANT SELECT ON model_gov.v_revalidation_overdue TO role_developer, role_validator, role_mlops, role_auditor;

CREATE OR REPLACE FUNCTION model_gov.transition(p_model text, p_version int, p_to text,
                                                p_sha text DEFAULT NULL, p_report text DEFAULT NULL, p_run text DEFAULT NULL)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = model_gov, pg_temp
AS $$
DECLARE
    v model_version%ROWTYPE;
    a text := current_setting('app.user_id');
    r text := replace(current_setting('role'), 'role_', '');
BEGIN
    SELECT * INTO v FROM model_version WHERE model_id = p_model AND version = p_version FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'model % v% not found', p_model, p_version; END IF;

    IF (
        (r = 'developer' AND v.status = 'DRAFT'     AND p_to = 'SUBMITTED' AND a = v.developer
                         AND p_sha IS NOT NULL AND p_run IS NOT NULL) OR
        (r = 'validator' AND v.status = 'SUBMITTED' AND p_to IN ('VALIDATED','REJECTED')
                         AND a <> v.developer AND p_report IS NOT NULL) OR
        (r = 'mlops'     AND v.status = 'VALIDATED' AND p_to = 'ACTIVE'  AND p_sha = v.artifact_sha256) OR
        (r = 'mlops'     AND v.status = 'RETIRED'   AND p_to = 'ACTIVE'  AND p_sha = v.artifact_sha256) OR  -- rollback
        (r = 'mlops'     AND v.status = 'ACTIVE'    AND p_to = 'RETIRED')
    ) IS NOT TRUE THEN      -- NOT (...) would let a missing hash pass
        RAISE EXCEPTION 'transition % -> % not allowed for role % (actor %)', v.status, p_to, r, a;
    END IF;

    IF p_to = 'ACTIVE' THEN  -- the previous ACTIVE version steps down
        UPDATE model_version SET status = 'RETIRED' WHERE model_id = p_model AND status = 'ACTIVE';
    END IF;

    UPDATE model_version SET
        status          = p_to,
        artifact_sha256 = CASE WHEN p_to = 'SUBMITTED' THEN p_sha ELSE artifact_sha256 END,
        mlflow_run_id   = CASE WHEN p_to = 'SUBMITTED' THEN p_run ELSE mlflow_run_id END,
        validator       = CASE WHEN v.status = 'SUBMITTED' THEN a ELSE validator END,
        report_uri      = CASE WHEN v.status = 'SUBMITTED' THEN p_report ELSE report_uri END,
        validated_at    = CASE WHEN v.status = 'SUBMITTED' THEN current_date ELSE validated_at END
     WHERE model_id = p_model AND version = p_version;
END $$;

REVOKE ALL ON FUNCTION model_gov.transition(text,int,text,text,text,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION model_gov.transition(text,int,text,text,text,text)
      TO role_developer, role_validator, role_mlops;
```

The constraints live in `CHECK validator <> developer`, in the function's conditions, and in the unique index that allows one `ACTIVE` version per model. Overdue revalidation is **not** in the function, as decided in Q2. Limitation: the sample has no audit log of its own; it relies on the general Postgres logging of document 06.

## 5. Mapping to components

| Component | What to do |
|---|---|
| Keycloak | Add the `validator` group; add the `svc-mlops` machine client |
| OPA / MinIO | Holdout only for `validator`: OPA filters rows for `analyst`, MinIO blocks prefixes for `svc-mlops` (document 06, section 6.5); the evidence bucket has versioning on |
| MLflow | Only `svc-mlops` sets the `champion` alias. MLflow has no right for aliases alone: who may register a version may set one. So only `svc-mlops` may edit models, and an `analyst` submits through the DAG (checked on 2 January 2027, `deploy/images/mlflow/e2e`) |
| Airflow | Two new DAGs: `model_train_submit` (train, gate, submit; for the transfer model of IBM since 2 January 2027, with a report beside the file in MLflow) and `model_promote` (activates a `VALIDATED` version; since 2 January 2027, started by hand, so that no model runs before a person says when). It takes the hash of the file in MLflow again, because Postgres cannot see the file, and moves `champion` after Postgres agreed. The champion scores in `score_transfers_ibm` (`svc-detect`, which may only read in MLflow). Monitoring uses the existing DAG |
| Postgres | The `model_gov` schema from section 4 |

## 6. Negative tests

Since 2 January 2027 CI runs G1 to G10 on Postgres 17 (`deploy/helm/postgres/tests/test_model_gov.py`). Before, G1 to G10 **ran for real on Postgres 16** against the sample in section 4 (19 checks including the happy paths; all passed). G12 runs in CI since 2 January 2027 (`deploy/images/mlflow/e2e/mlflow_e2e.py`). G11 has not run yet.

| # | Identity | Action | Correct result | Ran |
|---|---|---|---|---|
| G1 | Developer | Validate the model they submitted | `transition` error | Yes |
| G2 | Developer | `UPDATE` the status directly | Denied | Yes |
| G3 | Validator | Validate a version not yet submitted (`DRAFT`) | `transition` error | Yes |
| G4 | `svc-mlops` | Activate with a hash different from the submitted one | `transition` error, also without a hash | Yes |
| G5 | `svc-mlops` | Activate a version that was not validated | `transition` error | Yes |
| G6 | Validator | Conclude without a report | `transition` error | Yes |
| G7 | Validator | Activate the model themselves | `transition` error | Yes |
| G8 | `svc-mlops` | Roll back to a validated version | Succeeds | Yes |
| G9 | `svc-mlops` | Activate a `DRAFT` or `REJECTED` version | `transition` error | Yes |
| G10 | `svc-mlops` | Retire a version overdue for revalidation | Succeeds; the flag only shows in the view | Yes |
| G11 | `analyst`, `svc-mlops` | Read labels inside the 8-week holdout | `analyst`: 0 rows (OPA row filter); `svc-mlops`: 403 (MinIO) | No |
| G12 | Regular user | Set the `champion` alias in MLflow | Denied | Yes |

## 7. Applied to other documents (approved on 10 Dec 2026)

- **Document 06 (both languages):** added the `validator` role (section 2.1, matrix 4.1, 9 Keycloak users) and the `svc-mlops` identity; changed the "to `champion`" row in 4.3 and the four-eyes rule in `policy.yaml`; `mlro` no longer approves models; placed the 8-week holdout in C5 and added how the holdout is blocked in 6.5 (OPA row filter for `analyst`, MinIO Deny for `svc-mlops`); added G1–G12 to 8.1.
- **Data model:** the `model_gov` schema lives in the Postgres operational store, next to `case_mgmt`; documents 03 and 04 have a section pointing here. It is not added to the lakehouse ERD file. `gold.model_monitoring` is unchanged.

## 8. Not verified

The input shape of the OPA provider in UC OSS 0.8; NHNN regulations. In a one-person project, "independent" means independent in identity and rights, not in people; say so plainly when presenting the project.
