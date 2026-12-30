"""Contract -> table definitions. Run: uv run --with pyyaml python -m unittest discover -s governance/tests"""
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ddl import ContractError, location, tables_of  # noqa: E402


def contract(**overrides):
    base = {
        "id": "bronze.tx_log",
        "description": {"purpose": "Raw transactions"},
        "customProperties": [{"property": "catalogs", "value": ["aml_amlgentex", "aml_ibm"]}],
        "schema": [{"name": "tx_log", "properties": [
            {"name": "step", "physicalType": "int", "required": True},
            {"name": "amount", "physicalType": "decimal(18,4)"},
            {"name": "ingest_date", "physicalType": "date", "required": True, "partitioned": True, "partitionKeyPosition": 1},
        ]}],
    }
    return {**base, **overrides}


class LocationTest(unittest.TestCase):
    def test_the_path_follows_from_catalog_schema_and_table(self):
        self.assertEqual(location("aml_ibm", "bronze", "trans"), "s3://aml-bronze/trans/ibm")
        self.assertEqual(location("aml_amlgentex", "silver", "transaction"), "s3://aml-lake/silver/transaction/amlgentex")
        self.assertEqual(location("aml_ibm", "gold", "alert_raw"), "s3://aml-lake/gold/alert_raw/ibm")
        self.assertEqual(location("aml_labels", "ibm", "txn_label"), "s3://aml-labels/txn_label/ibm")
        self.assertEqual(location("aml_shared", "config", "rule_config"), "s3://aml-config/config/rule_config")
        self.assertEqual(location("aml_analysis", "dq", "dq_result"), "s3://aml-lake/aml_analysis/dq/dq_result")

    def test_an_unknown_place_is_refused(self):
        with self.assertRaises(ContractError):
            location("other", "bronze", "t")


class TablesTest(unittest.TestCase):
    def test_one_contract_gives_one_table_per_catalog(self):
        tables = tables_of(contract())
        self.assertEqual([(t["catalog"], t["schema"], t["name"]) for t in tables],
                         [("aml_amlgentex", "bronze", "tx_log"), ("aml_ibm", "bronze", "tx_log")])

    def test_columns_carry_type_nullability_and_partition(self):
        columns = tables_of(contract())[0]["columns"]
        self.assertEqual([(c["name"], c["type_name"], c["nullable"], c["position"]) for c in columns],
                         [("step", "INT", False, 0), ("amount", "DECIMAL", True, 1), ("ingest_date", "DATE", False, 2)])
        self.assertEqual((columns[1]["type_precision"], columns[1]["type_scale"]), (18, 4))
        self.assertEqual(json.loads(columns[0]["type_json"])["type"], "integer")
        self.assertEqual(columns[2]["partition_index"], 0)
        self.assertNotIn("partition_index", columns[0])

    def test_an_array_column_has_the_array_type_and_its_element(self):
        spec = contract(schema=[{"name": "t", "properties": [{"name": "typologies", "physicalType": "array<string>"}]}])
        column = tables_of(spec)[0]["columns"][0]
        self.assertEqual((column["type_name"], column["type_text"]), ("ARRAY", "array<string>"))
        self.assertEqual(json.loads(column["type_json"])["type"], {"type": "array", "elementType": "string", "containsNull": True})

    def test_a_map_column_has_the_map_type_with_its_key_and_value(self):
        spec = contract(schema=[{"name": "t", "properties": [{"name": "threshold", "physicalType": "map<string,double>"}]}])
        column = tables_of(spec)[0]["columns"][0]
        self.assertEqual((column["type_name"], column["type_text"]), ("MAP", "map<string,double>"))
        self.assertEqual(json.loads(column["type_json"])["type"], {"type": "map", "keyType": "string", "valueType": "double", "valueContainsNull": True})

    def test_mistakes_in_a_contract_are_refused(self):
        twice = {"name": "a", "physicalType": "int"}
        for bad in ([{"name": "a", "physicalType": "varchar2"}], [twice, twice], []):
            with self.assertRaises(ContractError):
                tables_of(contract(schema=[{"name": "tx_log", "properties": bad}]))
        with self.assertRaises(ContractError):
            tables_of(contract(customProperties=[]))

    def test_table_properties_of_the_contract_go_with_the_table(self):
        wanted = {"delta.autoOptimize.autoCompact": "true"}
        spec = contract(customProperties=contract()["customProperties"] + [{"property": "tableProperties", "value": wanted}])
        self.assertEqual([t["properties"] for t in tables_of(spec)], [wanted, wanted])
        self.assertNotIn("properties", tables_of(contract())[0])

    def test_a_table_property_that_is_not_a_delta_setting_or_not_text_is_refused(self):
        for bad in ({"owner": "me"}, {"delta.autoOptimize.autoCompact": True}, ["delta.x"]):
            spec = contract(customProperties=contract()["customProperties"] + [{"property": "tableProperties", "value": bad}])
            with self.assertRaises(ContractError):
                tables_of(spec)


class DqResultTest(unittest.TestCase):
    """dq_result gets a few rows from every job run: a day partition held about 22 files of 5 KB (9 123 files for 62 MiB on 23 Dec 2026)."""

    def test_dq_result_has_no_partition_and_compacts_itself(self):
        import yaml

        path = Path(__file__).resolve().parents[2] / "contracts" / "dq" / "dq_result.odcs.yaml"
        table = tables_of(yaml.safe_load(path.read_text()))[0]
        self.assertEqual([c["name"] for c in table["columns"] if "partition_index" in c], [])
        self.assertEqual(table["properties"]["delta.autoOptimize.autoCompact"], "true")


if __name__ == "__main__":
    unittest.main()
