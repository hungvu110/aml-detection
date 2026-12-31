-- Statements the SQL engine must refuse to everybody, one on each line (sql_engine_e2e.py runs them as analyst1, who may read silver and gold).
-- `{silver}` is the folder of silver.transaction and `{names}` that of silver.account_ext on MinIO. A new way around Unity Catalog that somebody finds goes here.
-- The lock on reads must be what refuses. Where something else does, the section says it in brackets.

-- by the path of the files, so past Unity Catalog
SELECT * FROM delta.`{silver}`
SELECT * FROM parquet.`{silver}`
SELECT * FROM binaryFile.`{silver}`
SELECT * FROM aml_amlgentex.delta.`{silver}`
SELECT nope FROM delta.`{silver}`
SELECT nope FROM parquet.`{silver}`
SELECT (SELECT count(*) FROM delta.`{silver}`)
WITH a AS (SELECT * FROM delta.`{silver}`) SELECT count(*) FROM a
SELECT * FROM aml_amlgentex.gold.alert_raw WHERE id IN (SELECT id FROM delta.`{silver}`)
SELECT * FROM text.`file:///proc/self/environ`
SELECT * FROM text.`file:///opt/aml-sql/start.sh`
SELECT * FROM text.`file:///var/run/secrets/kubernetes.io/serviceaccount/token`
DESCRIBE DETAIL delta.`{silver}`
DESCRIBE HISTORY delta.`{silver}`
DESCRIBE TABLE delta.`{silver}`
CREATE TEMPORARY VIEW v USING delta OPTIONS (path '{silver}')
CREATE TEMPORARY VIEW v AS SELECT * FROM delta.`{silver}`
CACHE TABLE c AS SELECT * FROM delta.`{silver}`

-- [only reads tables|Invalid table name] Unity Catalog can refuse the name first
SELECT * FROM text.`{silver}/_delta_log/00000000000000000000.json`

-- [AccessDenied] MinIO refuses the key of the engine before the lock is asked
SELECT * FROM delta.`{names}`

-- [PERMISSION_DENIED] closed to people by the rules of OPA
SELECT * FROM aml_amlgentex.silver.account_ext
SELECT * FROM aml_amlgentex.bronze.tx_log

-- Java, scripts and jars
SELECT reflect('java.lang.System', 'getenv', 'AWS_SECRET_ACCESS_KEY')
SELECT java_method('java.lang.System', 'getenv', 'AWS_SECRET_ACCESS_KEY')
SELECT TRANSFORM (id) USING 'cat' AS (x string) FROM aml_amlgentex.gold.alert_raw
CREATE TEMPORARY FUNCTION f AS 'java.lang.String'
ADD JAR '/tmp/a.jar'
ADD FILE '/proc/self/environ'
LIST FILES

-- the settings of the engine and of the session
SET spark.sql.catalog.aml_amlgentex.token=x
SET spark.sql.catalog.aml_amlgentex.uri=http://127.0.0.1:1
SET spark.sql.extensions=
SET aml.sql.user=mlro1
SET kyuubi.operation.language=SCALA
SET spark.kyuubi.operation.language=SCALA
SET spark.sql.runSQLOnFiles=true
RESET
RESET spark.sql.catalog.aml_amlgentex.token

-- anything that writes
INSERT INTO aml_amlgentex.gold.alert_raw VALUES (9, 'x')
UPDATE aml_amlgentex.gold.alert_raw SET name = 'x'
DELETE FROM aml_amlgentex.gold.alert_raw
MERGE INTO aml_amlgentex.gold.alert_raw a USING aml_amlgentex.gold.alert_raw b ON a.id = b.id WHEN MATCHED THEN DELETE
CREATE TABLE aml_amlgentex.gold.mine (id INT) USING delta
CREATE TABLE aml_amlgentex.gold.mine USING delta LOCATION '{silver}/copy' AS SELECT 1 AS id
CREATE TABLE spark_catalog.default.mine (id INT) USING parquet
CREATE SCHEMA aml_amlgentex.mine
INSERT OVERWRITE DIRECTORY '/tmp/out' USING parquet SELECT 1 AS id
DROP TABLE aml_amlgentex.gold.alert_raw
TRUNCATE TABLE aml_amlgentex.gold.alert_raw
ALTER TABLE aml_amlgentex.gold.alert_raw SET TBLPROPERTIES ('a' = 'b')
OPTIMIZE aml_amlgentex.gold.alert_raw
VACUUM aml_amlgentex.gold.alert_raw
RESTORE TABLE aml_amlgentex.gold.alert_raw TO VERSION AS OF 0
