"""An ODCS v3 data contract to the list of checks that the quality gate runs (doc 08 s8.2, s8.3).

Pure Python: no Spark, no Great Expectations. `gate.py` runs the checks. The rule of the converter: **when it meets something it does not
understand, it fails** (ContractError) instead of skipping it. A rule that is silently not checked is worse than no rule, because everyone
who reads the contract believes it is checked. Rules of `type: text` are for readers and are the only ones skipped.
"""
import re
from dataclasses import dataclass, field

import yaml

# physicalType of the contract -> name of the Spark type that Great Expectations compares with
SPARK_TYPES = {"string": "StringType", "int": "IntegerType", "bigint": "LongType", "double": "DoubleType", "boolean": "BooleanType",
               "date": "DateType", "timestamp": "TimestampType"}
DECIMAL = re.compile(r"^decimal\(\d+,\s*\d+\)$")
ARRAY = re.compile(r"^array<\w+>$")
MAP = re.compile(r"^map<\w+,\w+>$")
COUNT_BAD_ROWS = re.compile(r"^SELECT COUNT\(\*\) FROM \{object\} WHERE (?P<condition>.+)$", re.IGNORECASE | re.DOTALL)
AML_CHECKS = {"row_count_vs_manifest", "row_count_vs_source", "keys_in_parent"}
REQUIRED_PARAMS = {"keys_in_parent": ("columns", "parent", "parent_column")}  # what a check cannot run without: the contract is refused instead
# row_count_vs_source: a silver table has as many rows as the bronze rows it is built from. keys_in_parent: every key of the columns exists in a column of another table


class ContractError(ValueError):
    """A contract that cannot be turned into checks."""


@dataclass(frozen=True)
class Check:
    rule_id: str
    kind: str                  # columns_match, type, not_null, unique, unique_together, in_set, row_count_between, unexpected_rows, row_count_vs_manifest
    check_type: str            # schema, completeness, uniqueness, validity, reconciliation (doc 08 s8.4)
    level: str                 # block or warn
    engine: str = "gx"         # gx, or aml for the checks that GX has no expectation for
    params: dict = field(default_factory=dict)
    contract_id: str = ""
    contract_version: str = ""


def load(path) -> dict:
    with open(path) as handle:
        return yaml.safe_load(handle)


def _level(rule: dict) -> str:
    return "block" if rule.get("severity") == "error" else "warn"  # project convention (doc 08 s8.2)


def _spark_type(column: str, physical: str) -> str:
    physical = str(physical or "").lower()
    if DECIMAL.match(physical):
        return "DecimalType"
    if ARRAY.match(physical):
        return "ArrayType"  # GX compares the class of the column type, whatever the element is
    if MAP.match(physical):
        return "MapType"
    if physical not in SPARK_TYPES:
        raise ContractError(f"column {column}: unknown physicalType {physical!r}")
    return SPARK_TYPES[physical]


def _sql_rule(rule: dict, column: str | None) -> tuple[str, dict]:
    match = COUNT_BAD_ROWS.match(" ".join(str(rule.get("query", "")).split()))
    if not match or rule.get("mustBe") != 0:
        raise ContractError(f"rule {rule.get('id')}: only 'SELECT COUNT(*) FROM {{object}} WHERE <condition>' with mustBe: 0 is understood")
    condition = match["condition"]
    if "{property}" in condition:
        if column is None:
            raise ContractError(f"rule {rule.get('id')}: {{property}} used in a rule of the table")
        condition = condition.replace("{property}", column)
    return "unexpected_rows", {"query": f"SELECT * FROM {{batch}} WHERE {condition}"}


def _custom_rule(rule: dict) -> tuple[str, str, str, dict]:
    if rule.get("engine") != "aml":
        raise ContractError(f"rule {rule.get('id')}: custom rules of engine {rule.get('engine')!r} are not understood")
    body = yaml.safe_load(rule.get("implementation", "")) or {}
    name = body.pop("check", None)
    if name not in AML_CHECKS:
        raise ContractError(f"rule {rule.get('id')}: unknown aml check {name!r}; known: {sorted(AML_CHECKS)}")
    missing = [key for key in REQUIRED_PARAMS.get(name, ()) if key not in body]
    if missing:
        raise ContractError(f"rule {rule.get('id')}: the check {name} needs {missing}")
    return name, "aml", "reconciliation", {k: v for k, v in body.items()}


def _rule_to_check(rule: dict, column: str | None) -> Check | None:
    if rule.get("type") == "text":
        return None  # for human readers
    rule_id = rule.get("id")
    if not rule_id:
        raise ContractError(f"a rule without an id: {rule}")
    engine, check_type = "gx", "validity"
    if rule.get("metric") == "invalidValues" and "validValues" in rule.get("arguments", {}):
        kind, params = "in_set", {"column": column, "values": list(rule["arguments"]["validValues"])}
        if column is None or rule.get("mustBe", 0) != 0:
            raise ContractError(f"rule {rule_id}: invalidValues is understood only on a column with mustBe: 0")
    elif rule.get("metric") == "rowCount" and "mustBeBetween" in rule:
        low, high = rule["mustBeBetween"]
        kind, params, check_type = "row_count_between", {"min": low, "max": high}, "completeness"
    elif rule.get("type") == "sql":
        kind, params = _sql_rule(rule, column)
    elif rule.get("type") == "custom":
        kind, engine, check_type, params = _custom_rule(rule)
    else:
        raise ContractError(f"rule {rule_id}: not understood: {rule}")
    return Check(rule_id=rule_id, kind=kind, check_type=check_type, level=_level(rule), engine=engine, params=params)


def checks_of(contract: dict) -> list[Check]:
    """Every check of the first (and only) table of a contract."""
    table = contract["schema"][0]
    properties = table.get("properties", [])
    found = [Check("columns_match", "columns_match", "schema", "block", params={"columns": [p["name"] for p in properties]})]
    keys = []
    for prop in properties:
        name = prop["name"]
        found.append(Check(f"type_{name}", "type", "schema", "block", params={"column": name, "type": _spark_type(name, prop.get("physicalType"))}))
        if prop.get("required"):
            found.append(Check(f"required_{name}", "not_null", "completeness", "block", params={"column": name}))
        if prop.get("unique"):
            found.append(Check(f"unique_{name}", "unique", "uniqueness", "block", params={"column": name}))
        if prop.get("primaryKey"):
            keys.append((prop.get("primaryKeyPosition", 1), name))
        for rule in prop.get("quality", []):
            check = _rule_to_check(rule, name)
            if check:
                found.append(check)
    if len(keys) > 1:
        found.append(Check("primary_key", "unique_together", "uniqueness", "block", params={"columns": [name for _, name in sorted(keys)]}))
    elif len(keys) == 1 and not any(c.rule_id == f"unique_{keys[0][1]}" for c in found):
        found.append(Check(f"unique_{keys[0][1]}", "unique", "uniqueness", "block", params={"column": keys[0][1]}))
    for rule in table.get("quality", []):
        check = _rule_to_check(rule, None)
        if check:
            found.append(check)
    ids = [c.rule_id for c in found]
    if len(set(ids)) != len(ids):
        raise ContractError(f"{contract.get('id')}: rule ids used twice: {sorted({i for i in ids if ids.count(i) > 1})}")
    return [Check(**{**c.__dict__, "contract_id": contract["id"], "contract_version": str(contract.get("version", ""))}) for c in found]
