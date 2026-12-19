"""The quality gate: run the checks of a contract on the DataFrame of a day, before anything is written (doc 08 s8.4, s8.5).

Great Expectations runs what has an expectation; the checks of engine `aml` are plain code. Nothing here writes: the job decides what to
do with the results (`blocked`) and records them (`results.py`).
"""
import os
from dataclasses import dataclass

from aml_governance.contracts import Check

# Must be set before Great Expectations is imported: it would send usage statistics to the outside otherwise.
os.environ["GX_ANALYTICS_ENABLED"] = "false"


@dataclass(frozen=True)
class Result:
    check: Check
    success: bool
    observed: str
    expected: str
    unexpected_count: int | None = None


def _context():
    import great_expectations as gx
    from great_expectations.data_context.types.base import ProgressBarsConfig

    context = gx.get_context(mode="ephemeral")
    context.variables.progress_bars = ProgressBarsConfig(globally=False, metric_calculations=False)  # the bars fill the log of a job
    return context


def _expectation(check: Check):
    from great_expectations import expectations as E

    p = check.params
    kinds = {
        "columns_match": lambda: E.ExpectTableColumnsToMatchSet(column_set=p["columns"], exact_match=True),
        "type": lambda: E.ExpectColumnValuesToBeOfType(column=p["column"], type_=p["type"]),
        "not_null": lambda: E.ExpectColumnValuesToNotBeNull(column=p["column"]),
        "unique": lambda: E.ExpectColumnValuesToBeUnique(column=p["column"]),
        "unique_together": lambda: E.ExpectCompoundColumnsToBeUnique(column_list=p["columns"]),
        "in_set": lambda: E.ExpectColumnValuesToBeInSet(column=p["column"], value_set=p["values"]),
        "row_count_between": lambda: E.ExpectTableRowCountToBeBetween(min_value=p["min"], max_value=p["max"]),
        "unexpected_rows": lambda: E.UnexpectedRowsExpectation(unexpected_rows_query=p["query"]),
    }
    if check.kind not in kinds:
        raise ValueError(f"no expectation for the check kind {check.kind!r}")
    return kinds[check.kind]()


def _from_gx(check: Check, outcome) -> Result:
    result = outcome.result or {}
    unexpected = result.get("unexpected_count")
    if check.kind == "unexpected_rows" and unexpected is None and result.get("observed_value") is not None:
        unexpected = result["observed_value"]  # this expectation reports the number of bad rows as its observed value
    if "observed_value" in result:
        observed = str(result["observed_value"])
        if check.kind == "columns_match":
            observed = ",".join(sorted(result["observed_value"])) if isinstance(result["observed_value"], (list, set, tuple)) else observed
    else:
        observed = f"{unexpected} of {result.get('element_count')} rows" if unexpected is not None else ""
    expected = {"columns_match": ",".join(sorted(check.params.get("columns", []))), "row_count_between": f"{check.params.get('min')}..{check.params.get('max')}"}.get(
        check.kind, "0 unexpected rows" if unexpected is not None else "")
    return Result(check, bool(outcome.success), observed, expected, None if unexpected is None else int(unexpected))


def _manifest_check(check: Check, rows: int, manifest_rows: int | None) -> Result:
    if manifest_rows is None:
        raise ValueError("the check row_count_vs_manifest needs the row count of the manifest (manifest_rows=...)")
    ok = abs(rows - manifest_rows) <= check.params.get("tolerance", 0)
    return Result(check, ok, str(rows), str(manifest_rows))


def _source_check(check: Check, rows: int, source_rows: int | None) -> Result:
    if source_rows is None:
        raise ValueError("the check row_count_vs_source needs the row count of the source (source_rows=...)")
    ok = abs(rows - source_rows) <= check.params.get("tolerance", 0)
    return Result(check, ok, str(rows), str(source_rows))


def _parent_check(check: Check, df, parents: dict | None) -> Result:
    """Every key of the listed columns (NULL is not a key) exists in the column of the parent table: the rows that do not are counted."""
    from pyspark.sql import functions as F

    p = check.params
    if not parents or p["parent"] not in parents:
        raise ValueError(f"the check keys_in_parent needs the parent table {p['parent']!r} (parents=...)")
    keys = parents[p["parent"]].select(F.col(p["parent_column"]).alias("_parent_key")).distinct()
    missing = 0
    for column in p["columns"]:
        missing += df.where(F.col(column).isNotNull()).join(keys, F.col(column) == F.col("_parent_key"), "left_anti").count()
    return Result(check, missing == 0, f"{missing} keys not in {p['parent']}", "0 keys missing", missing)


def run_checks(df, checks: list[Check], *, manifest_rows: int | None = None, source_rows: int | None = None, parents: dict | None = None) -> list[Result]:
    """One Result for each check, in order. `df` should be persisted by the caller: every check reads it.

    `manifest_rows` is for a bronze table (rows of the manifest), `source_rows` for a silver table (rows of the bronze data it is built from),
    `parents` ({name: DataFrame}) for the checks that look a key up in another table."""
    context = _context()
    batch = context.data_sources.add_spark("gate").add_dataframe_asset("day").add_batch_definition_whole_dataframe("whole").get_batch(
        batch_parameters={"dataframe": df})
    results = []
    for check in checks:
        if check.engine == "aml":
            if check.kind == "row_count_vs_manifest":
                results.append(_manifest_check(check, df.count(), manifest_rows))
            elif check.kind == "row_count_vs_source":
                results.append(_source_check(check, df.count(), source_rows))
            elif check.kind == "keys_in_parent":
                results.append(_parent_check(check, df, parents))
            else:
                raise ValueError(f"unknown aml check {check.kind!r}")
        else:
            results.append(_from_gx(check, batch.validate(_expectation(check))))
    return results


def blocked(results: list[Result]) -> bool:
    """True when a check of level `block` failed: the partition must not be written."""
    return any(not r.success and r.check.level == "block" for r in results)
