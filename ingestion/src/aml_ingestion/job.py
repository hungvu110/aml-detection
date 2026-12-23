"""Landing to bronze for one day of one dataset (doc 08 s2.3).

    landing_to_bronze.py <source> <dataset> <business_date> --run-id <id> [--variant V]

Reads exactly the files that the newest manifest of the day lists, with the schema declared in `datasets.py`; opens the bronze gate
(schema, row counts, sha256, dates); and only then replaces the partition(s) of that day in the bronze table. Re-running a day gives the
same table. Run as the identity svc-pipeline (the DAG and `dags/aml_common/spark_app.py` see to that).
"""
import argparse
import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

from aml_governance import contracts as contract_rules, gate as quality, results as dq
from aml_ingestion import datasets, manifest as gate
from aml_ingestion.log import Log
from aml_ingestion.transform import check_file_schema, file_stats, to_bronze, with_source_file

MANIFEST = "_manifest.json"


def _fs(spark, uri):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return path, path.getFileSystem(spark._jsc.hadoopConfiguration())


def find_manifests(spark, day_uri: str) -> list[tuple[str, dict]]:
    """[(folder, manifest)]: the day folder itself and every `drop_id=*` folder under it that holds a finished drop."""
    folder, fs = _fs(spark, day_uri)
    if not fs.exists(folder):
        return []
    candidates = [folder] + [s.getPath() for s in fs.listStatus(folder) if s.isDirectory() and s.getPath().getName().startswith("drop_id=")]
    found = []
    for candidate in candidates:
        file = spark._jvm.org.apache.hadoop.fs.Path(candidate, MANIFEST)
        if fs.exists(file):
            stream = fs.open(file)  # not spark.read.text: Spark hides files that start with an underscore
            try:
                found.append((candidate.toString(), json.loads(bytes(spark._jvm.org.apache.hadoop.io.IOUtils.readFullyToByteArray(stream)))))
            finally:
                stream.close()
    return found


def sha256_of(spark, uri: str) -> str:
    """Hashed inside the JVM, so a large file never passes through Python."""
    jvm = spark._jvm
    path, fs = _fs(spark, uri)
    digest = jvm.java.security.MessageDigest.getInstance("SHA-256")
    with_digest = jvm.java.security.DigestInputStream(fs.open(path), digest)
    try:
        jvm.org.apache.hadoop.io.IOUtils.copyBytes(with_digest, jvm.java.io.OutputStream.nullOutputStream(), 1 << 16, False)
    finally:
        with_digest.close()
    return "".join(f"{b & 0xFF:02x}" for b in digest.digest())


def write_delta(bronze, dataset: datasets.Dataset, business_date: str, variant: str | None) -> None:
    """Replace the partition(s) of the day (an overwrite by condition). It never creates, drops or replaces the table:
    `saveAsTable(mode="overwrite")` would replace it, which Unity Catalog refuses to this identity and which is wrong anyway.
    The rows go in the dataset's `sort_within_files` order inside each file (no shuffle: each file is sorted on its own)."""
    ordered = bronze.sortWithinPartitions(*dataset.sort_within_files) if dataset.sort_within_files else bronze
    ordered.writeTo(dataset.table).overwrite(F.expr(dataset.replace_where(business_date, variant)))


def contracts_dir() -> str:
    return os.environ.get("AML_CONTRACTS_DIR", "/opt/aml/contracts")


def write_dq(rows: list[tuple], table: str = dq.TABLE) -> None:
    """Record the results of one run of one table: the rows of that table, day and run are replaced, so a retry of a task does not duplicate them."""
    if not rows:
        return
    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession()
    first = dict(zip(dq.COLUMNS, rows[0]))
    condition = f"table_name = '{first['table_name']}' AND business_date = DATE'{first['business_date']}' AND run_id = '{first['run_id']}'"
    # one file: createDataFrame splits the list over the executor cores, which gave up to 4 files of a few KB for each run
    df = spark.createDataFrame(rows, dq.schema()).coalesce(1)
    df.writeTo(table).overwrite(F.expr(condition))


def run(spark, dataset: datasets.Dataset, business_date: str, variant: str | None, run_id: str, write=write_delta, record=write_dq,
        log: Log | None = None) -> int:
    log = log or Log(spark)
    started = time.monotonic()
    if dataset.has_variant != (variant is not None):
        raise SystemExit(f"{dataset.source}/{dataset.name} {'needs' if dataset.has_variant else 'does not take'} --variant")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    day_uri = dataset.landing_path(business_date, variant)
    log.section("1/7 job")
    log.info("landing to bronze started", dataset=f"{dataset.source}/{dataset.name}", business_date=business_date, variant=variant,
             run_id=run_id, landing=day_uri, table=dataset.table)

    log.section("2/7 find the manifest")
    found = find_manifests(spark, day_uri)
    log.info("manifests found", count=len(found), drops=",".join(m["drop_id"] for _, m in found) or "none")
    folder, chosen = max(found, key=lambda f: f[1]["dropped_at"], default=(None, None))
    try:
        chosen = gate.pick_manifest([chosen] if chosen else [])
    except gate.ManifestError as error:
        log.section("result: failed, nothing written")
        log.error("no manifest for the day, nothing written", landing=day_uri, reason=error)
        raise
    uris = [f"{folder}/{entry['path']}" for entry in chosen["files"]]
    log.info("manifest chosen", drop_id=chosen["drop_id"], dropped_at=chosen["dropped_at"], files=len(uris),
             total_rows=chosen.get("total_rows"), folder=folder)

    log.section("3/7 check the file schema")
    check_file_schema(spark.read.parquet(*uris).schema, dataset)
    log.info("file schema matches the declared one", columns=len(dataset.file_schema.fields))
    log.section("4/7 read and hash the files")
    df = with_source_file(spark.read.schema(dataset.file_schema).parquet(*uris))
    stats = file_stats(df, business_date, dataset.date_column)
    facts = {}
    for entry, uri in zip(chosen["files"], uris):
        rows, bad = next((v for k, v in stats.items() if k.endswith(f"/{entry['path']}")), (0, 0))
        facts[entry["path"]] = gate.FileFacts(rows=rows, sha256=sha256_of(spark, uri), bad_dates=bad)
        log.info("file read", path=entry["path"], rows=rows, manifest_rows=entry["rows"], other_day_rows=bad, sha256=facts[entry["path"]].sha256[:12])
    log.section("5/7 bronze gate")
    problems = gate.verify(chosen, facts, source=dataset.source, dataset=dataset.name, business_date=business_date, variant=variant)
    if problems:
        for problem in problems:
            log.error("bronze gate problem", problem=problem)
        log.section("result: failed, nothing written")
        log.error("bronze gate closed, nothing written", problems=len(problems), drop_id=chosen["drop_id"], seconds=round(time.monotonic() - started, 1))
        return 1
    rows_total = sum(f.rows for f in facts.values())
    log.info("bronze gate open", rows=rows_total, files=len(facts))

    bronze = to_bronze(df, dataset, business_date=business_date, run_id=run_id, loaded_at=datetime.now(timezone.utc).replace(tzinfo=None)).persist()
    try:
        return _quality_gate_and_write(spark, bronze, dataset, business_date, variant, run_id, chosen, rows_total, write, record, log, started)
    finally:
        bronze.unpersist()


def _quality_gate_and_write(spark, bronze, dataset, business_date, variant, run_id, chosen, rows_total, write, record, log, started) -> int:
    log.section("6/7 quality gate")
    checks = contract_rules.checks_of(contract_rules.load(os.path.join(contracts_dir(), dataset.contract_file)))
    log.info("checks of the contract", contract=checks[0].contract_id, version=checks[0].contract_version, checks=len(checks), file=dataset.contract_file)
    results = quality.run_checks(bronze, checks, manifest_rows=sum(entry["rows"] for entry in chosen["files"]))
    for result in results:
        if not result.success:
            log.error("quality check failed", rule=result.check.rule_id, level=result.check.level.upper(), observed=result.observed,
                      expected=result.expected, unexpected_rows=result.unexpected_count)
    checked_at = datetime.now(timezone.utc).replace(tzinfo=None)
    day = datetime.strptime(business_date, "%Y-%m-%d").date()

    def recorded(published: bool) -> None:
        record(dq.to_rows(results, table_name=dataset.table, business_date=day, run_id=run_id, source_system=dataset.source_system,
                          published=published, checked_at=checked_at))

    if quality.blocked(results):
        recorded(published=False)
        log.section("result: failed, nothing written")
        log.error("quality gate closed, nothing written", failed=sum(not r.success for r in results), checks=len(results), drop_id=chosen["drop_id"],
                  seconds=round(time.monotonic() - started, 1))
        return 1
    log.info("quality gate open", checks=len(results), warnings=sum(not r.success for r in results))

    log.section("7/7 write to bronze")
    log.info("replacing the partition", table=dataset.table, condition=dataset.replace_where(business_date, variant))
    try:
        write(bronze, dataset, business_date, variant)
    except Exception:
        recorded(published=False)  # the gate was open, but nothing was published: say so, then let the error through
        raise
    recorded(published=True)
    log.section("result: finished")
    log.info("landing to bronze finished", rows=rows_total, table=dataset.table, drop_id=chosen["drop_id"], seconds=round(time.monotonic() - started, 1))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source")
    parser.add_argument("dataset")
    parser.add_argument("business_date")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--variant")
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark)
    try:
        return run(spark, datasets.get(args.source, args.dataset), args.business_date, args.variant, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("landing to bronze failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
