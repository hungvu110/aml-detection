"""Table maintenance: OPTIMIZE and VACUUM (doc 08 s3.4).

    maintain_tables.py <catalog.schema.table> [<catalog.schema.table> ...]

OPTIMIZE compacts only the small files (below COMPACT_BELOW_BYTES) into files of at most TARGET_BYTES. The disk of this laptop is narrow and
Delta's own default (compact everything below 1 GB) would rewrite almost a whole table, keeping the old copy for the 7 days of VACUUM.
VACUUM keeps 7 days, so time travel reaches back 7 days (doc 08). A table that fails is logged and the others still run; the exit code says so.
"""
import sys
import time

from pyspark.sql import SparkSession

from aml_ingestion.log import Log

COMPACT_BELOW_BYTES = 8 * 1024 * 1024
TARGET_BYTES = 128 * 1024 * 1024
RETAIN_HOURS = 168


def maintain_table(spark, table: str) -> dict[str, int]:
    """OPTIMIZE then VACUUM one table. Returns how many files OPTIMIZE replaced and wrote."""
    spark.conf.set("spark.databricks.delta.optimize.minFileSize", str(COMPACT_BELOW_BYTES))
    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(TARGET_BYTES))
    metrics = spark.sql(f"OPTIMIZE {table}").first()["metrics"]
    spark.sql(f"VACUUM {table} RETAIN {RETAIN_HOURS} HOURS")
    return {"files_removed": metrics["numFilesRemoved"], "files_added": metrics["numFilesAdded"]}


def run(spark, tables: list[str], log: Log | None = None) -> int:
    log = log or Log(spark, "aml.maintenance")
    failed = []
    for number, table in enumerate(tables, 1):
        log.section(f"{number}/{len(tables)} {table}")
        started = time.monotonic()
        try:
            summary = maintain_table(spark, table)
        except Exception as error:  # one broken table must not leave the others unmaintained
            failed.append(table)
            log.error("maintenance failed", table=table, error_type=type(error).__name__, error=error)
            continue
        log.info("maintenance finished", table=table, seconds=round(time.monotonic() - started, 1), **summary)
    log.section("result: failed" if failed else "result: finished")
    log.info("tables maintained", ok=len(tables) - len(failed), failed=len(failed), failed_tables=",".join(failed) or "none")
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    tables = sys.argv[1:] if argv is None else argv
    if not tables:
        raise SystemExit("usage: maintain_tables.py <catalog.schema.table> [...]")
    spark = SparkSession.builder.getOrCreate()
    try:
        return run(spark, tables)
    finally:
        spark.stop()
