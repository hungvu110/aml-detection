"""The rows of `aml_analysis.dq.dq_result` (doc 08 s8.6; the columns are those of aml_unity_catalog_ddl.sql)."""
import datetime as dt

from aml_governance.gate import Result

TABLE = "aml_analysis.dq.dq_result"
COLUMNS = ["table_name", "business_date", "run_id", "rule_id", "source_system", "contract_id", "contract_version", "check_type", "engine",
           "level", "success", "observed_value", "expected", "unexpected_count", "published", "checked_at"]


def schema():
    """The Spark schema of dq_result. Built when called, so that importing this module needs no Spark."""
    from pyspark.sql import types as T

    types = {"business_date": T.DateType(), "success": T.BooleanType(), "published": T.BooleanType(), "unexpected_count": T.LongType(), "checked_at": T.TimestampType()}
    required = {"source_system", "observed_value", "expected", "unexpected_count"}  # the columns that may be NULL (the table says so)
    return T.StructType([T.StructField(name, types.get(name, T.StringType()), nullable=name in required) for name in COLUMNS])


def to_rows(results: list[Result], *, table_name: str, business_date: dt.date, run_id: str, source_system: str | None, published: bool,
            checked_at: dt.datetime) -> list[tuple]:
    """One row for each check. `published` says whether the partition was written after the gate."""
    return [(table_name, business_date, run_id, r.check.rule_id, source_system, r.check.contract_id, r.check.contract_version, r.check.check_type,
             r.check.engine, r.check.level.upper(), r.success, r.observed, r.expected, r.unexpected_count, published, checked_at) for r in results]
