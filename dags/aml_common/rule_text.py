"""A quality rule in words, for the people who read DataHub: its sentence, its logic as SQL, why it is there, what happens when it fails, and how many rows
passed. Pure functions, used by metadata_sync.py. The sentence comes from the contract; a rule written in SQL has its own in governance/rule_notes.yaml.

The SQL says what the check does, it is not what runs: Great Expectations and the code of the gate do (governance/src/aml_governance/gate.py), on
the rows of one load, before they are written.
"""
import re

ENGINES = {"columns_match": "ExpectTableColumnsToMatchSet", "type": "ExpectColumnValuesToBeOfType", "not_null": "ExpectColumnValuesToNotBeNull",
           "unique": "ExpectColumnValuesToBeUnique", "unique_together": "ExpectCompoundColumnsToBeUnique", "in_set": "ExpectColumnValuesToBeInSet",
           "row_count_between": "ExpectTableRowCountToBeBetween", "unexpected_rows": "UnexpectedRowsExpectation"}
WHY = {
    "columns_match": "The readers of the table use these names. A column that is missing or added means that the job and the contract no longer agree.",
    "type": "A changed type breaks the readers, or changes the numbers without a word (money as a floating point number loses cents).",
    "not_null": "The contract promises a value in every row. An empty one would drop out of joins, filters and sums without an error.",
    "unique": "One row for each key. A key that appears twice doubles every total that is made from the table.",
    "unique_together": "One row for each key. A key that appears twice doubles every total that is made from the table.",
    "in_set": "The rules and the models compare with these exact values. An unknown one would match none of them, and its rows would not be looked at.",
    "row_count_between": "Far too few or far too many rows is the first sign of a load that went wrong.",
}
IF_IT_FAILS = {"block": "It blocks: nothing of that load is written, the rows of before stay, and the task in Airflow fails.",
               "warn": "It only warns: the load is still written, and the failure is recorded."}
ROWS_SEEN = re.compile(r"\d+ of (\d+) rows")


def _and(names: list[str]) -> str:
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"


def _literal(value) -> str:
    return str(value) if isinstance(value, int | float) else "'" + str(value).replace("'", "''") + "'"


def _failing(where: str) -> str:
    return f"SELECT COUNT(*) AS rows_failing\nFROM new_rows\nWHERE {where}"


def _sentence_and_logic(check, table: str, types: dict[str, str]) -> tuple[str, str]:
    p, kind = check.params, check.kind
    if kind == "not_null":
        return f"{p['column']} is never empty", _failing(f"{p['column']} IS NULL")
    if kind == "type":
        kind_of = {"DecimalType": "a decimal", "ArrayType": "an array", "MapType": "a map"}.get(p["type"], f"of type {types[p['column']]}")
        return (f"{p['column']} is {kind_of}", "-- Compares the kind of type in the schema and reads no row. The digits of a decimal, and what an array holds, are not "
                                               f"compared.\n{p['column']}: {p['type']}      (contract: {types[p['column']]})")
    if kind == "columns_match":
        return (f"The table has exactly the {len(p['columns'])} columns of its contract",
                f"-- Compares the names in the schema, in any order, and reads no row.\n{', '.join(p['columns'])}")
    if kind in ("unique", "unique_together"):
        columns = p.get("columns") or [p["column"]]
        key = ", ".join(columns)
        title = f"{_and(columns)} together appear only once" if len(columns) > 1 else f"{key} appears only once"
        return title, _failing(f"({key}) IN (\n  SELECT {key} FROM new_rows\n  GROUP BY {key}\n  HAVING COUNT(*) > 1\n)")
    if kind == "in_set":
        values = p["values"]
        title = f"{p['column']} is always {values[0]}" if len(values) == 1 else f"{p['column']} is one of {len(values)} allowed values"
        return title, "-- An empty value is not looked at here, and counts as passed.\n" + _failing(f"{p['column']} NOT IN ({', '.join(_literal(v) for v in values)})")
    if kind == "unexpected_rows":
        return "", _failing(p["query"].split(" WHERE ", 1)[1])
    if kind == "keys_in_parent":
        parent = f"{table.split('.')[0]}.silver.{p['parent']}"
        if table.startswith("aml_labels."):
            parent = f"aml_{table.split('.')[1]}.silver.{p['parent']}"
        counts = [f"(SELECT COUNT(*) FROM new_rows AS n\n   WHERE n.{c} IS NOT NULL\n     AND NOT EXISTS (SELECT 1 FROM {parent} AS a WHERE a.{p['parent_column']} = n.{c}))"
                  for c in p["columns"]]
        verb = "exists" if len(p["columns"]) == 1 else "exist"
        return f"{_and(p['columns'])} {verb} in silver.{p['parent']}", "SELECT\n  " + "\n  + ".join(counts) + "\n  AS keys_missing"
    if kind in ("row_count_vs_manifest", "row_count_vs_source"):
        manifest = kind.endswith("manifest")
        other = "the total of the manifest that came with the files" if manifest else "the number that the job counted on its bronze source"
        title = "As many rows as the manifest of the source announced" if manifest else "As many rows as the bronze data it is made from"
        allowed = f", with a difference of at most {p['tolerance']}" if p.get("tolerance") else ""
        return title, f"SELECT COUNT(*) FROM new_rows\n-- must equal {other}{allowed}"
    if kind == "row_count_between":
        return f"The load has {p['min']:,} to {p['max']:,} rows", f"SELECT COUNT(*) BETWEEN {p['min']} AND {p['max']}\nFROM new_rows"
    raise ValueError(f"no words for the check kind {kind!r}")


def explain(check, table: str, contract: dict, notes: dict[str, dict], defined_in: str) -> dict:
    """contract: {"columns": {name: {"type", "description"}}}. A rule written in SQL without a note keeps its id as its sentence."""
    note = notes.get(f"{check.contract_id} {check.rule_id}") or notes.get(check.rule_id, {})
    columns = check.params.get("columns") or ([check.params["column"]] if "column" in check.params else [])
    if check.kind == "unexpected_rows":
        columns = [c for c in contract["columns"] if re.search(rf"\b{re.escape(c)}\b", check.params["query"])]
    title, logic = _sentence_and_logic(check, table, {name: c["type"] for name, c in contract["columns"].items()})
    shown = [] if check.kind == "columns_match" else columns
    return {
        "title": note.get("says") or title or check.rule_id, "why": note.get("why") or WHY.get(check.kind, ""), "columns": shown,
        "logic": f"-- new_rows: the rows of one load of {table}, before they are written.\n"
                 + ("-- The rule passes when the count is 0.\n" if "rows_failing" in logic or "keys_missing" in logic else "") + logic,
        "column_meaning": "; ".join(f"{c}: {contract['columns'][c]['description']}" for c in shown),
        "if_it_fails": IF_IT_FAILS[check.level],
        "checked_by": f"Great Expectations, {ENGINES[check.kind]}" if check.engine == "gx" else f"the quality gate of the project, {check.kind}",
        "defined_in": defined_in,
    }


# --- how many rows ---------------------------------------------------------------------------------------------------------------------

def rows_seen(observed: str | None) -> int | None:
    """The number of rows a check looked at, from `0 of 5432 rows`. Any other text may hold a value of the data and gives nothing (test G13)."""
    found = ROWS_SEEN.fullmatch(observed or "")
    return int(found[1]) if found else None


def number(observed: str | None) -> int | None:
    return int(observed) if observed and observed.isascii() and observed.isdigit() else None


def share(failed: int, total: int, hide: bool = False) -> str:
    """`5,431 of 5,432 (99.98%)`, never rounded up to 100%. `hide` keeps the percentage only: the number of rows of a label table tells how many labels there are."""
    percent = f"{(total - failed) * 10_000 // total / 100:g}%" if total else ""
    if hide:
        return percent or "100%"            # "no row" would say that there is no label
    return f"{total - failed:,} of {total:,}" + (f" ({percent})" if percent else "")
