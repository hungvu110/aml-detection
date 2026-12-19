import os

import pytest

from aml_governance.contracts import Check
from aml_governance.gate import blocked, run_checks


@pytest.fixture()
def frame(spark):
    return spark.createDataFrame(
        [(1, "ACH", 10.0, "2022-09-01"), (2, "Wire", 20.5, "2022-09-01"), (3, "Bitcoin", 5.0, "2022-09-01")],
        "id int, fmt string, amount double, day string").selectExpr("id", "fmt", "amount", "cast(day as date) as day")


def check(kind, level="block", engine="gx", **params):
    return Check(rule_id=f"r_{kind}", kind=kind, check_type="validity", level=level, engine=engine, params=params, contract_id="bronze.t", contract_version="1.0.0")


def one(frame, c, **kwargs):
    return run_checks(frame, [c], **kwargs)[0]


def test_columns_match_passes_for_the_exact_columns_and_fails_for_an_extra_one(frame):
    assert one(frame, check("columns_match", columns=["id", "fmt", "amount", "day"])).success
    failing = one(frame, check("columns_match", columns=["id", "fmt", "amount"]))
    assert not failing.success and "day" in failing.observed


def test_type_check_compares_with_the_spark_type(frame):
    assert one(frame, check("type", column="amount", type="DoubleType")).success
    assert one(frame, check("type", column="day", type="DateType")).success
    assert not one(frame, check("type", column="id", type="StringType")).success


def test_not_null_counts_the_nulls(spark):
    df = spark.createDataFrame([(1,), (None,), (None,)], "a int")
    result = one(df, check("not_null", column="a"))
    assert not result.success and result.unexpected_count == 2


def test_unique_and_unique_together(spark):
    df = spark.createDataFrame([(1, "x"), (1, "y"), (2, "x")], "a int, b string")
    assert not one(df, check("unique", column="a")).success
    assert one(df, check("unique_together", columns=["a", "b"])).success
    df2 = spark.createDataFrame([(1, "x"), (1, "x")], "a int, b string")
    assert not one(df2, check("unique_together", columns=["a", "b"])).success


def test_in_set_counts_the_values_outside_the_set(frame):
    result = one(frame, check("in_set", column="fmt", values=["ACH", "Wire"]))
    assert not result.success and result.unexpected_count == 1


def test_row_count_between(frame):
    assert one(frame, check("row_count_between", min=1, max=3)).success
    assert not one(frame, check("row_count_between", min=4, max=10)).success


def test_unexpected_rows_query_counts_the_bad_rows(frame):
    result = one(frame, check("unexpected_rows", query="SELECT * FROM {batch} WHERE amount < 6"))
    assert not result.success and result.unexpected_count == 1


def test_manifest_reconciliation_is_checked_by_our_own_code(frame):
    c = check("row_count_vs_manifest", engine="aml", tolerance=0)
    assert one(frame, c, manifest_rows=3).success
    miss = one(frame, c, manifest_rows=4)
    assert not miss.success and miss.observed == "3" and miss.expected == "4"


def test_the_manifest_check_without_a_manifest_fails_loudly(frame):
    with pytest.raises(ValueError, match="manifest"):
        one(frame, check("row_count_vs_manifest", engine="aml", tolerance=0))


def test_a_silver_table_is_reconciled_with_the_rows_of_its_bronze_source(frame):
    c = check("row_count_vs_source", engine="aml", tolerance=0)
    assert one(frame, c, source_rows=3).success
    miss = one(frame, c, source_rows=5)
    assert not miss.success and miss.observed == "3" and miss.expected == "5"


def test_the_source_check_without_a_source_count_fails_loudly(frame):
    with pytest.raises(ValueError, match="source"):
        one(frame, check("row_count_vs_source", engine="aml", tolerance=0))


def test_every_key_must_exist_in_the_parent_table_and_a_null_is_not_a_key(spark):
    child = spark.createDataFrame([("a", "b"), ("a", None), (None, "z")], "x string, y string")
    parent = spark.createDataFrame([("a",), ("b",)], "k string")
    c = check("keys_in_parent", engine="aml", columns=["x", "y"], parent="account", parent_column="k")
    assert run_checks(child.where("y != 'z' or y is null").where("x is not null"), [c], parents={"account": parent})[0].success
    failed = run_checks(child, [c], parents={"account": parent})[0]
    assert not failed.success and failed.unexpected_count == 1


def test_the_parent_check_without_the_parent_fails_loudly(spark):
    c = check("keys_in_parent", engine="aml", columns=["x"], parent="account", parent_column="k")
    with pytest.raises(ValueError, match="parent"):
        run_checks(spark.createDataFrame([("a",)], "x string"), [c])


def test_a_blocking_failure_blocks_and_a_warning_does_not(frame):
    results = run_checks(frame, [check("in_set", level="warn", column="fmt", values=["ACH"]), check("row_count_between", min=1, max=9)])
    assert [r.success for r in results] == [False, True] and not blocked(results)
    results = run_checks(frame, [check("row_count_between", min=9, max=10)])
    assert blocked(results)


def test_great_expectations_sends_nothing_out_and_stays_quiet(frame):
    one(frame, check("row_count_between", min=1, max=9))
    assert os.environ.get("GX_ANALYTICS_ENABLED") == "false"
