"""Table maintenance: OPTIMIZE and VACUUM (doc 08 s3.4).

    maintain_tables.py <catalog.schema.table> [<catalog.schema.table> ...]

OPTIMIZE compacts only the small files (below COMPACT_BELOW_BYTES) into files of at most TARGET_BYTES. The disk of this laptop is narrow and
Delta's own default (compact everything below 1 GB) would rewrite almost a whole table, keeping the old copy for the 7 days of VACUUM.
VACUUM keeps 7 days, so time travel reaches back 7 days (doc 08). A table that fails is logged and the others still run; the exit code says so.

OPTIMIZE has a budget, because the rewrite is kept for the 7 days of VACUUM too: on 22 Dec 2026 one weekly run compacted the two big IBM label tables
(24 000 small files) and cost about 30 GB of a laptop disk that was already nearly full. The budget (MAX_REWRITE_BYTES) is for the whole run, shared by its
tables. A table with one partition column (the business day) is compacted BATCH_PARTITIONS days at a time, oldest first, and the run stops after the batch
that crosses the budget; the days that are already compacted cost nothing, so the next run goes on where this one stopped. A table that cannot be split
(no partition column, or several) is compacted whole only if its small files fit in what is left; else it waits (`optimize_deferred`). A deferred table is
not a failure and still gets its VACUUM.
"""
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime

from pyspark.sql import SparkSession

from aml_ingestion.log import Log

COMPACT_BELOW_BYTES = 8 * 1024 * 1024
TARGET_BYTES = 128 * 1024 * 1024
RETAIN_HOURS = 168
# What one run of the job may rewrite in all its tables. The old copy stays for RETAIN_HOURS, so the disk pays twice for this long.
MAX_REWRITE_BYTES = 2 * 1024 ** 3
# How many days (partitions) one OPTIMIZE takes; the run can overshoot the budget by one batch.
BATCH_PARTITIONS = 5


@dataclass
class RewriteBudget:
    left: int

    def spend(self, size: int) -> None:
        self.left -= size

    @property
    def spent(self) -> bool:
        return self.left <= 0


def rewrite_estimate(spark, table: str) -> int:
    """Bytes that OPTIMIZE would rewrite. `DESCRIBE DETAIL` gives only the number of files and the size of the table, so: all of it when the
    files are small on average (below COMPACT_BELOW_BYTES), nothing when they are not. Errs on the high side, which is the safe side for a disk."""
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    files, size = detail["numFiles"], detail["sizeInBytes"]
    return int(size) if files and size / files < COMPACT_BELOW_BYTES else 0


def _literal(value) -> str | None:
    """A partition value as a SQL literal; None for a type that is not handled (the table is then compacted whole or deferred)."""
    if isinstance(value, datetime):
        return None
    if isinstance(value, date):
        return f"DATE'{value.isoformat()}'"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return None


def _optimize(spark, table: str, where: str = "") -> tuple[int, int, int]:
    """(files removed, files added, bytes removed) of one OPTIMIZE, optionally of the partitions that `where` names."""
    spark.conf.set("spark.databricks.delta.optimize.minFileSize", str(COMPACT_BELOW_BYTES))
    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(TARGET_BYTES))
    metrics = spark.sql(f"OPTIMIZE {table}{' WHERE ' + where if where else ''}").first()["metrics"]
    return metrics["numFilesRemoved"], metrics["numFilesAdded"], int(metrics["filesRemoved"]["totalSize"])


def _optimize_by_day(spark, table: str, column: str, budget: RewriteBudget) -> tuple[int, int, int, int] | None:
    """Compact the days of a table, oldest first, until the budget is spent. None when the partition values are of a type that cannot be written as a literal."""
    values = sorted(r[0] for r in spark.sql(f"SELECT DISTINCT {column} FROM {table}").collect() if r[0] is not None)
    removed = added = rewritten = 0
    for start in range(0, len(values), BATCH_PARTITIONS):
        if budget.spent:
            return removed, added, rewritten, len(values) - start
        batch = values[start:start + BATCH_PARTITIONS]
        low, high = _literal(batch[0]), _literal(batch[-1])
        if low is None or high is None:
            return None
        files_removed, files_added, size = _optimize(spark, table, f"{column} >= {low} AND {column} <= {high}")
        budget.spend(size)
        removed, added, rewritten = removed + files_removed, added + files_added, rewritten + size
    return removed, added, rewritten, 0


def maintain_table(spark, table: str, budget: RewriteBudget | None = None) -> dict[str, int]:
    """OPTIMIZE (within the budget of the run) then VACUUM one table. Returns the files OPTIMIZE replaced and wrote, the bytes it rewrote, and how many
    days (or 1 for a whole table) it left for a later run."""
    budget = budget or RewriteBudget(MAX_REWRITE_BYTES)
    columns = spark.sql(f"DESCRIBE DETAIL {table}").first()["partitionColumns"]
    result = _optimize_by_day(spark, table, columns[0], budget) if len(columns) == 1 else None
    if result is None:  # cannot be split: compact it whole if its small files fit in what is left
        if rewrite_estimate(spark, table) > min(budget.left, MAX_REWRITE_BYTES):
            result = (0, 0, 0, 1)
        else:
            removed, added, size = _optimize(spark, table)
            budget.spend(size)
            result = (removed, added, size, 0)
    spark.sql(f"VACUUM {table} RETAIN {RETAIN_HOURS} HOURS")
    removed, added, rewritten, deferred = result
    return {"files_removed": removed, "files_added": added, "optimize_rewritten_bytes": rewritten, "optimize_deferred": deferred}


def run(spark, tables: list[str], log: Log | None = None) -> int:
    log = log or Log(spark, "aml.maintenance")
    failed = []
    budget = RewriteBudget(MAX_REWRITE_BYTES)
    for number, table in enumerate(tables, 1):
        log.section(f"{number}/{len(tables)} {table}")
        started = time.monotonic()
        try:
            summary = maintain_table(spark, table, budget)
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
