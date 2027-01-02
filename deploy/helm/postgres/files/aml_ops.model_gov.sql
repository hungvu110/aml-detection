-- Document 07, section 4: the states of a model version, and the one function that may change them. In the database `aml_ops`, the operational store of document 03.
-- The provisioner Job runs this file after every sync, as the superuser and in one transaction, so every statement must do nothing the second time. A table that
-- exists is not changed by editing its CREATE: add an ALTER TABLE ... IF NOT EXISTS below it. A function with other parameters is a second function: DROP the old one
-- here. So is a view with other columns, and a right that goes away needs its REVOKE.
--
-- Nobody signs in as one of these roles. A login is a member of the roles it may take, and a session says which one and for whom:
--   SET ROLE role_developer; SET app.user_id = 'analyst1';
-- Who the person is, is the word of the login. What holds is that the login of one side is never a member of the role of the other (document 07, section 4).
SET LOCAL lock_timeout = '10s';          -- a session that holds the table makes this run fail and be tried again, and not everybody behind it wait
SELECT format('CREATE ROLE %I NOLOGIN', r) FROM unnest(ARRAY['role_developer', 'role_validator', 'role_mlops', 'role_auditor']) AS r
  WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = r) \gexec
GRANT CONNECT ON DATABASE aml_ops TO role_developer, role_validator, role_mlops, role_auditor;

SET ROLE aml_ops;                        -- the owner of the database: no login, no superuser. The functions below run with its rights
CREATE SCHEMA IF NOT EXISTS model_gov;

CREATE TABLE IF NOT EXISTS model_gov.model_version (
    model_id        text NOT NULL CHECK (model_id ~ '^[a-z][a-z0-9_]*$'),
    version         int  NOT NULL CHECK (version > 0),
    status          text NOT NULL DEFAULT 'DRAFT'
        CHECK (status IN ('DRAFT', 'SUBMITTED', 'VALIDATED', 'REJECTED', 'ACTIVE', 'RETIRED')),
    developer       text NOT NULL CHECK (developer <> ''),
    validator       text,
    artifact_sha256 text CHECK (artifact_sha256 ~ '^[0-9a-f]{64}$'),          -- artifact hash, frozen on submission
    report_uri      text CHECK (report_uri <> ''),                            -- validation report (a file in MinIO)
    validated_at    date,
    PRIMARY KEY (model_id, version),
    CONSTRAINT validator_not_developer CHECK (validator IS NULL OR validator <> developer)
);
ALTER TABLE model_gov.model_version ADD COLUMN IF NOT EXISTS mlflow_run_id text CHECK (mlflow_run_id <> '');      -- where the artifact is, frozen with its hash
CREATE UNIQUE INDEX IF NOT EXISTS one_submission_per_run ON model_gov.model_version (mlflow_run_id);
-- two versions of one file could be judged differently; after a REJECTED it may come again
CREATE UNIQUE INDEX IF NOT EXISTS one_standing_version_per_file ON model_gov.model_version (model_id, artifact_sha256) WHERE status <> 'REJECTED';
CREATE UNIQUE INDEX IF NOT EXISTS one_active_per_model ON model_gov.model_version (model_id) WHERE status = 'ACTIVE';

SELECT 'ALTER TABLE model_gov.model_version ENABLE ROW LEVEL SECURITY' FROM pg_class WHERE oid = 'model_gov.model_version'::regclass AND NOT relrowsecurity \gexec
SELECT 'CREATE POLICY see_all ON model_gov.model_version FOR SELECT USING (true)'
  WHERE NOT EXISTS (SELECT FROM pg_policies WHERE schemaname = 'model_gov' AND tablename = 'model_version' AND policyname = 'see_all') \gexec

-- Flag only, never block: an ACTIVE version validated more than 12 months ago shows up in this view.
CREATE OR REPLACE VIEW model_gov.v_revalidation_overdue AS
SELECT model_id, version, validated_at,
       validated_at + interval '12 months' AS due_on,
       validated_at + interval '12 months' < current_date AS overdue
FROM model_gov.model_version WHERE status = 'ACTIVE';

-- The next version of a model, as a DRAFT of the person who makes it. The roles below may only read the table, so a version begins here.
CREATE OR REPLACE FUNCTION model_gov.draft(p_model text)
RETURNS int LANGUAGE plpgsql SECURITY DEFINER
SET search_path = model_gov, pg_temp
AS $$
DECLARE
    n int;
BEGIN
    IF current_setting('role') <> 'role_developer' THEN
        RAISE EXCEPTION 'only role_developer may draft a model, not %', current_setting('role');
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('model_gov.draft ' || p_model, 0));       -- two at once must not take the same number
    SELECT coalesce(max(version), 0) + 1 INTO n FROM model_version WHERE model_id = p_model;
    INSERT INTO model_version (model_id, version, developer) VALUES (p_model, n, current_setting('app.user_id'));
    RETURN n;
END $$;

DROP FUNCTION IF EXISTS model_gov.transition(text, int, text, text, text);               -- the one before the run of MLflow was kept (2 January 2027)
CREATE OR REPLACE FUNCTION model_gov.transition(p_model text, p_version int, p_to text,
                                                p_sha text DEFAULT NULL, p_report text DEFAULT NULL, p_run text DEFAULT NULL)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = model_gov, pg_temp
AS $$
DECLARE
    v model_version%ROWTYPE;
    a text := current_setting('app.user_id');
    r text := current_setting('role');
BEGIN
    IF a = '' THEN RAISE EXCEPTION 'app.user_id is empty: nobody would have made this change'; END IF;
    SELECT * INTO v FROM model_version WHERE model_id = p_model AND version = p_version FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'model % v% not found', p_model, p_version; END IF;

    -- IS NOT TRUE and not NOT: a comparison with a missing hash is NULL, and NOT NULL would let it pass
    IF (
        (r = 'role_developer' AND v.status = 'DRAFT'     AND p_to = 'SUBMITTED' AND a = v.developer AND p_sha IS NOT NULL
                              AND p_run IS NOT NULL) OR
        (r = 'role_validator' AND v.status = 'SUBMITTED' AND p_to IN ('VALIDATED', 'REJECTED')
                         AND a <> v.developer AND p_report IS NOT NULL) OR
        (r = 'role_mlops'     AND v.status = 'VALIDATED' AND p_to = 'ACTIVE'  AND p_sha = v.artifact_sha256) OR
        (r = 'role_mlops'     AND v.status = 'RETIRED'   AND p_to = 'ACTIVE'  AND p_sha = v.artifact_sha256) OR  -- rollback
        (r = 'role_mlops'     AND v.status = 'ACTIVE'    AND p_to = 'RETIRED')
    ) IS NOT TRUE THEN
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

REVOKE ALL ON FUNCTION model_gov.draft(text), model_gov.transition(text, int, text, text, text, text) FROM PUBLIC;
GRANT USAGE  ON SCHEMA model_gov TO role_developer, role_validator, role_mlops, role_auditor;
GRANT SELECT ON model_gov.model_version, model_gov.v_revalidation_overdue TO role_developer, role_validator, role_mlops, role_auditor;
GRANT EXECUTE ON FUNCTION model_gov.draft(text) TO role_developer;
GRANT EXECUTE ON FUNCTION model_gov.transition(text, int, text, text, text, text) TO role_developer, role_validator, role_mlops;
RESET ROLE;
