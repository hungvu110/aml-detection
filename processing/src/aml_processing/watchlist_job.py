"""Landing to `aml_shared.reference.watchlist_entity`: one download of the OpenSanctions list (UC2, doc 08 s2.1).

    load_watchlist.py <business_date> --run-id <id>

Reads the snapshot that the manifest of the day names, checks its SHA-256, keeps the people and organisations under sanctions or politically exposed,
opens the quality gate, and replaces the partition of that snapshot. The downloads before stay: a hit says with which one it was found. The original file is
not copied (2.4 GiB for 0.7 million useful entities): it is in landing for 30 days, and pinned where the data is generated (doc 09, S1). Run as svc-pipeline.
"""
import argparse
import os
import time
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

from aml_governance import contracts as contract_rules, gate as quality, results as dq
from aml_ingestion.job import contracts_dir, find_manifests, sha256_of, write_dq
from aml_ingestion.log import Log
from aml_processing import watchlist as W

TABLE = "aml_shared.reference.watchlist_entity"
CONTRACT = "reference/watchlist_entity.odcs.yaml"
LANDING = "s3a://aml-landing/opensanctions/snapshot/business_date={day}"
FILES = 2       # about 60 MB


def replace_snapshot(df: DataFrame, table: str, snapshot: str) -> None:
    df.writeTo(table).overwrite(F.expr(f"snapshot_date = DATE'{snapshot}'"))


def run(spark, business_date: str, run_id: str, landing: str = LANDING, write=replace_snapshot, record=write_dq, log: Log | None = None) -> int:
    log = log or Log(spark, name="aml.processing")
    started = time.monotonic()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    folder_uri = landing.format(day=business_date)
    log.section("1/5 job")
    log.info("the watchlist load started", business_date=business_date, run_id=run_id, landing=folder_uri)
    log.section("2/5 check the file")
    folder, manifest = max(find_manifests(spark, folder_uri), key=lambda found: found[1]["dropped_at"], default=(None, None))
    if manifest is None:
        raise SystemExit(f"no manifest in {folder_uri}: the snapshot is not there, or it is older than the 30 days of landing")
    snapshot, [entry] = date.fromisoformat(manifest["snapshot_date"]), manifest["files"]
    uri = f"{folder}/{entry['path']}"
    digest = sha256_of(spark, uri)
    if digest != entry["sha256"]:
        raise SystemExit(f"{uri} is not the file of its manifest (SHA-256 {digest[:12]}, expected {entry['sha256'][:12]})")
    log.info("the file is the one of the manifest", snapshot_date=snapshot, sha256=digest[:12])

    log.section("3/5 build the watchlist")
    contract = contract_rules.load(os.path.join(contracts_dir(), CONTRACT))
    columns = [p["name"] for p in contract["schema"][0]["properties"]]
    built = (W.entities(spark.read.schema(W.LINE).json(uri)).withColumn("snapshot_date", F.lit(snapshot)).withColumn("run_id", F.lit(run_id))
             .withColumn("loaded_at", F.lit(datetime.now(timezone.utc).replace(tzinfo=None)).cast("timestamp"))
             .withColumn("schema_version", F.lit(str(contract["version"]))).select(*columns).repartition(FILES, "entity_id").persist())
    try:
        kinds = {r["entity_type"]: r["count"] for r in built.groupBy("entity_type").count().collect()}
        log.info("watchlist built", table=TABLE, people=kinds.get("PERSON", 0), organisations=kinds.get("ORGANISATION", 0))
        log.section("4/5 quality gate")
        results = quality.run_checks(built, contract_rules.checks_of(contract))
        for result in results:
            if not result.success:
                log.error("quality check failed", table=TABLE, rule=result.check.rule_id, level=result.check.level.upper(), observed=result.observed)

        def recorded(published: bool) -> None:
            record(dq.to_rows(results, table_name=TABLE, business_date=date.fromisoformat(business_date), run_id=run_id, source_system=None,
                              published=published, checked_at=datetime.now(timezone.utc).replace(tzinfo=None)))

        if quality.blocked(results):
            recorded(published=False)
            log.section("result: failed, nothing written")
            return 1
        log.section("5/5 write the snapshot")
        try:
            write(built, TABLE, str(snapshot))
        except Exception:
            recorded(published=False)
            raise
        recorded(published=True)
        log.section("result: finished")
        log.info("the watchlist load finished", snapshot_date=snapshot, seconds=round(time.monotonic() - started, 1))
        return 0
    finally:
        built.unpersist()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("business_date", help="the day of landing that holds the snapshot")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        return run(spark, args.business_date, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error("the watchlist load failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
