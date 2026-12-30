import pytest

from aml_governance.contracts import Check, ContractError, checks_of


def contract(properties=None, table_quality=None, **extra):
    schema = {"name": "trans", "properties": properties if properties is not None else [], **({"quality": table_quality} if table_quality else {})}
    return {"id": "bronze.trans", "version": "1.2.0", "schema": [schema], **extra}


def by_id(checks):
    return {c.rule_id: c for c in checks}


def test_the_columns_of_the_contract_must_match_the_table_exactly():
    checks = by_id(checks_of(contract([{"name": "a", "physicalType": "string"}, {"name": "b", "physicalType": "int"}])))
    columns = checks["columns_match"]
    assert (columns.kind, columns.params["columns"], columns.level, columns.check_type) == ("columns_match", ["a", "b"], "block", "schema")


def test_each_column_must_have_its_declared_type():
    checks = by_id(checks_of(contract([{"name": "amount", "physicalType": "double"}, {"name": "n", "physicalType": "decimal(18,4)"}, {"name": "d", "physicalType": "date"}])))
    assert checks["type_amount"].params == {"column": "amount", "type": "DoubleType"}
    assert checks["type_n"].params["type"] == "DecimalType"
    assert checks["type_d"].params["type"] == "DateType"


def test_an_array_column_is_checked_as_an_array_whatever_its_element():
    checks = by_id(checks_of(contract([{"name": "typologies", "physicalType": "array<string>"}])))
    assert checks["type_typologies"].params == {"column": "typologies", "type": "ArrayType"}


def test_a_map_column_is_checked_as_a_map():
    checks = by_id(checks_of(contract([{"name": "threshold", "physicalType": "map<string,double>"}])))
    assert checks["type_threshold"].params == {"column": "threshold", "type": "MapType"}


def test_required_means_not_null_and_unique_means_unique():
    checks = by_id(checks_of(contract([{"name": "id", "physicalType": "string", "required": True, "unique": True}, {"name": "note", "physicalType": "string"}])))
    assert checks["required_id"].kind == "not_null" and checks["required_id"].check_type == "completeness"
    assert checks["unique_id"].kind == "unique" and checks["unique_id"].check_type == "uniqueness"
    assert "required_note" not in checks


def test_a_compound_primary_key_is_checked_as_one_key():
    props = [{"name": "variant", "physicalType": "string", "primaryKey": True, "primaryKeyPosition": 1},
             {"name": "bank", "physicalType": "string", "primaryKey": True, "primaryKeyPosition": 2}]
    key = by_id(checks_of(contract(props)))["primary_key"]
    assert (key.kind, key.params["columns"]) == ("unique_together", ["variant", "bank"])


def test_valid_values_become_a_set_check_with_the_severity_of_the_rule():
    props = [{"name": "fmt", "physicalType": "string", "quality": [
        {"id": "fmt_valid", "metric": "invalidValues", "arguments": {"validValues": ["ACH", "Wire"]}, "mustBe": 0, "severity": "warning"}]}]
    check = by_id(checks_of(contract(props)))["fmt_valid"]
    assert (check.kind, check.params, check.level, check.check_type) == ("in_set", {"column": "fmt", "values": ["ACH", "Wire"]}, "warn", "validity")


def test_error_severity_blocks_and_anything_else_warns():
    def level(severity):
        props = [{"name": "x", "physicalType": "int", "quality": [{"id": "r", "metric": "invalidValues", "arguments": {"validValues": [1]}, "mustBe": 0, "severity": severity}]}]
        return by_id(checks_of(contract(props)))["r"].level
    assert [level("error"), level("warning"), level("info")] == ["block", "warn", "warn"]


def test_a_sql_rule_that_counts_bad_rows_becomes_an_unexpected_rows_check():
    props = [{"name": "amount", "physicalType": "double", "quality": [
        {"id": "non_negative", "type": "sql", "query": "SELECT COUNT(*) FROM {object} WHERE {property} < 0", "mustBe": 0, "severity": "error"}]}]
    check = by_id(checks_of(contract(props)))["non_negative"]
    assert check.kind == "unexpected_rows"
    assert check.params["query"] == "SELECT * FROM {batch} WHERE amount < 0"


def test_row_count_range_and_the_manifest_check_at_table_level():
    quality = [{"id": "rows", "metric": "rowCount", "mustBeBetween": [1, 100], "severity": "error"},
               {"id": "rows_match_manifest", "type": "custom", "engine": "aml", "implementation": "check: row_count_vs_manifest\ntolerance: 0\n", "severity": "error"}]
    checks = by_id(checks_of(contract(table_quality=quality)))
    assert checks["rows"].kind == "row_count_between" and checks["rows"].params == {"min": 1, "max": 100}
    manifest = checks["rows_match_manifest"]
    assert (manifest.kind, manifest.engine, manifest.check_type, manifest.params) == ("row_count_vs_manifest", "aml", "reconciliation", {"tolerance": 0})


@pytest.mark.parametrize("rule", [
    {"id": "x", "metric": "somethingNew", "mustBe": 0},
    {"id": "x", "type": "sql", "query": "SELECT AVG(a) FROM {object}", "mustBe": 0},
    {"id": "x", "type": "sql", "query": "SELECT COUNT(*) FROM {object} WHERE {property} < 0", "mustBe": 5},
    {"id": "x", "type": "custom", "engine": "aml", "implementation": "check: not_a_known_check"},
    {"type": "text", "description": "has no id"},
])
def test_a_rule_that_cannot_be_understood_stops_the_conversion(rule):
    if rule.get("type") == "text":
        assert checks_of(contract([{"name": "a", "physicalType": "int", "quality": [rule]}]))  # text rules are for readers: skipped
        return
    with pytest.raises(ContractError):
        checks_of(contract([{"name": "a", "physicalType": "int", "quality": [rule]}]))


def test_an_unknown_physical_type_stops_the_conversion():
    with pytest.raises(ContractError, match="physicalType"):
        checks_of(contract([{"name": "a", "physicalType": "uuid"}]))


def test_every_check_carries_the_contract_it_came_from():
    check = by_id(checks_of(contract([{"name": "a", "physicalType": "int"}])))["columns_match"]
    assert (check.contract_id, check.contract_version) == ("bronze.trans", "1.2.0")
    assert isinstance(check, Check)


def test_every_contract_of_the_repository_converts():
    """CI catches a rule that the converter does not understand here, not in a job (doc 08 s8.3)."""
    from pathlib import Path

    from aml_governance.contracts import load

    contracts = sorted((Path(__file__).resolve().parents[2] / "contracts").rglob("*.odcs.yaml"))
    assert contracts, "no contract found"
    for path in contracts:
        checks = checks_of(load(path))
        assert any(c.kind == "columns_match" for c in checks), path


def test_the_bronze_contracts_reconcile_with_the_manifest_and_check_the_labels():
    from pathlib import Path

    from aml_governance.contracts import load

    root = Path(__file__).resolve().parents[2] / "contracts" / "bronze"
    for name, flag in (("trans.ibm.odcs.yaml", "is_laundering_is_a_flag"), ("tx_log.amlgentex.odcs.yaml", "is_sar_is_a_flag")):
        ids = {c.rule_id: c for c in checks_of(load(root / name))}
        assert ids["rows_match_manifest"].level == "block" and ids["rows_match_manifest"].engine == "aml"
        assert ids[flag].kind == "in_set" and ids[flag].level == "block"


def test_a_keys_in_parent_rule_without_its_parent_column_is_refused():
    rule = {"id": "keys", "type": "custom", "engine": "aml", "implementation": "check: keys_in_parent\ncolumns: [a]\nparent: account\n", "severity": "error"}
    spec = contract([{"name": "a", "physicalType": "string"}])
    spec["schema"][0]["quality"] = [rule]
    with pytest.raises(ContractError, match="parent_column"):
        checks_of(spec)
