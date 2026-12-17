import datetime as dt

from aml_governance.contracts import Check
from aml_governance.gate import Result
from aml_governance.results import COLUMNS, to_rows

WHEN = dt.datetime(2026, 12, 17, 10, 0, 0)


def result(rule_id="required_a", success=True, level="block", engine="gx", unexpected=None):
    check = Check(rule_id, "not_null", "completeness", level, engine, {}, "bronze.trans", "1.2.0")
    return Result(check, success, observed="x", expected="y", unexpected_count=unexpected)


def rows(results, **over):
    args = dict(table_name="aml_ibm.bronze.trans", business_date=dt.date(2022, 9, 1), run_id="run-1", source_system="IBM", published=True, checked_at=WHEN)
    return to_rows(results, **{**args, **over})


def test_one_row_for_each_check_with_the_columns_of_the_table():
    out = rows([result("a"), result("b", success=False, unexpected=3)])
    assert len(out) == 2 and all(len(r) == len(COLUMNS) for r in out)
    first = dict(zip(COLUMNS, out[0]))
    assert (first["table_name"], first["business_date"], first["run_id"], first["rule_id"]) == ("aml_ibm.bronze.trans", dt.date(2022, 9, 1), "run-1", "a")
    assert (first["contract_id"], first["contract_version"], first["check_type"], first["engine"]) == ("bronze.trans", "1.2.0", "completeness", "gx")
    assert (first["success"], first["published"], first["source_system"], first["checked_at"]) == (True, True, "IBM", WHEN)
    assert dict(zip(COLUMNS, out[1]))["unexpected_count"] == 3


def test_the_level_is_written_in_capitals_as_the_table_requires():
    out = rows([result(level="block"), result("w", level="warn")])
    assert [dict(zip(COLUMNS, r))["level"] for r in out] == ["BLOCK", "WARN"]


def test_a_blocked_day_is_recorded_as_not_published():
    assert all(dict(zip(COLUMNS, r))["published"] is False for r in rows([result()], published=False))


def test_the_columns_are_those_of_the_dq_result_ddl_of_document_03():
    assert COLUMNS == ["table_name", "business_date", "run_id", "rule_id", "source_system", "contract_id", "contract_version", "check_type", "engine",
                       "level", "success", "observed_value", "expected", "unexpected_count", "published", "checked_at"]
