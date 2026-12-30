"""What schema_apply does with each table: create, leave, or stop. No cluster: Unity Catalog and Delta are fakes."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aml_common.uc_apply import SchemaConflict, _spark_type, apply  # noqa: E402

COLUMNS = [{"name": "id", "type_name": "INT", "type_text": "int", "type_json": "{}", "position": 0, "nullable": False},
           {"name": "d", "type_name": "DATE", "type_text": "date", "type_json": "{}", "position": 1, "nullable": True, "partition_index": 0}]
TABLE = {"catalog": "aml_ibm", "schema": "bronze", "name": "trans", "comment": "c", "location": "s3://aml-bronze/trans/ibm", "columns": COLUMNS}


def registered(**overrides):
    return {"table_type": "EXTERNAL", "storage_location": TABLE["location"], "columns": [dict(c) for c in COLUMNS], **overrides}


class FakeCatalog:
    def __init__(self, tables=None):
        self.tables, self.created = dict(tables or {}), []

    def get(self, full_name):
        return self.tables.get(full_name)

    def create(self, body):
        self.created.append(body)


class FakeDelta:
    def __init__(self, existing=None):
        self.logs, self.created = dict(existing or {}), []

    def columns(self, location):
        return self.logs.get(location)

    def create(self, table):
        self.created.append(table["location"])


class ApplyTest(unittest.TestCase):
    def test_a_missing_table_gets_an_empty_delta_log_and_then_a_registration(self):
        catalog, delta = FakeCatalog(), FakeDelta()
        self.assertEqual(apply([TABLE], catalog, delta), {"created": ["aml_ibm.bronze.trans"], "unchanged": []})
        self.assertEqual(delta.created, [TABLE["location"]])
        body = catalog.created[0]
        self.assertEqual((body["table_type"], body["data_source_format"], body["storage_location"]), ("EXTERNAL", "DELTA", TABLE["location"]))
        self.assertEqual((body["catalog_name"], body["schema_name"], body["name"]), ("aml_ibm", "bronze", "trans"))

    def test_the_same_table_is_left_alone(self):
        catalog, delta = FakeCatalog({"aml_ibm.bronze.trans": registered()}), FakeDelta()
        self.assertEqual(apply([TABLE], catalog, delta), {"created": [], "unchanged": ["aml_ibm.bronze.trans"]})
        self.assertEqual((catalog.created, delta.created), ([], []))

    def test_a_table_that_differs_from_its_contract_is_reported_and_not_touched(self):
        for change in ({"columns": [dict(COLUMNS[0])]}, {"storage_location": "s3://aml-labels/trans/ibm"}, {"table_type": "MANAGED"}):
            catalog, delta = FakeCatalog({"aml_ibm.bronze.trans": registered(**change)}), FakeDelta()
            with self.assertRaises(SchemaConflict):
                apply([TABLE], catalog, delta)
            self.assertEqual((catalog.created, delta.created), ([], []))

    def test_the_other_tables_are_still_created_when_one_conflicts(self):
        other = {**TABLE, "name": "other", "location": "s3://aml-bronze/other/ibm"}
        catalog, delta = FakeCatalog({"aml_ibm.bronze.trans": registered(table_type="MANAGED")}), FakeDelta()
        with self.assertRaises(SchemaConflict):
            apply([TABLE, other], catalog, delta)
        self.assertEqual([b["name"] for b in catalog.created], ["other"])

    def test_an_existing_log_is_registered_only_if_it_matches(self):
        same = [("id", "integer", False), ("d", "date", True)]
        catalog, delta = FakeCatalog(), FakeDelta({TABLE["location"]: same})
        apply([TABLE], catalog, delta)
        self.assertEqual((delta.created, len(catalog.created)), ([], 1))
        with self.assertRaises(SchemaConflict):
            apply([TABLE], FakeCatalog(), FakeDelta({TABLE["location"]: same[:1]}))

    def test_an_array_column_is_compared_the_way_delta_spells_it(self):
        column = {"name": "typologies", "type_name": "ARRAY", "type_text": "array<string>", "position": 0, "nullable": True}
        spelled = {"type": "array", "elementType": "string", "containsNull": True}
        self.assertEqual(_spark_type(column), spelled)
        table = {**TABLE, "columns": [column]}
        catalog, delta = FakeCatalog(), FakeDelta({TABLE["location"]: [("typologies", spelled, True)]})
        apply([table], catalog, delta)
        self.assertEqual((delta.created, len(catalog.created)), ([], 1))


class DeltaStoreTest(unittest.TestCase):
    """The empty log of a new table carries the table properties of its contract (deltalake is replaced by a fake that records the call)."""

    def _create(self, table):
        import types

        calls = []
        fake = types.ModuleType("deltalake")
        fake.DeltaTable = type("DeltaTable", (), {"create": staticmethod(lambda location, **kwargs: calls.append((location, kwargs)))})
        fake.Field = lambda name, kind, nullable: (name, kind, nullable)
        fake.Schema = list
        schema = types.ModuleType("deltalake.schema")
        schema.PrimitiveType, schema.ArrayType = str, (lambda element, contains_null: ("array", element))
        schema.MapType = lambda key, value, value_contains_null: ("map", key, value)
        saved = {name: sys.modules.get(name) for name in ("deltalake", "deltalake.schema")}
        sys.modules.update({"deltalake": fake, "deltalake.schema": schema})
        try:
            from aml_common.uc_apply import DeltaStore

            DeltaStore("http://minio:9000", "id", "key").create(table)
        finally:
            for name, module in saved.items():
                sys.modules.pop(name) if module is None else sys.modules.__setitem__(name, module)
        return calls[0]

    def test_the_log_gets_the_table_properties(self):
        wanted = {"delta.autoOptimize.autoCompact": "true"}
        location, kwargs = self._create({**TABLE, "properties": wanted})
        self.assertEqual((location, kwargs["configuration"], kwargs["partition_by"]), (TABLE["location"], wanted, ["d"]))

    def test_a_map_column_is_created_and_compared_the_way_delta_spells_it(self):
        column = {"name": "threshold", "type_name": "MAP", "type_text": "map<string,double>", "position": 0, "nullable": False}
        self.assertEqual(_spark_type(column), {"type": "map", "keyType": "string", "valueType": "double", "valueContainsNull": True})
        self.assertEqual(self._create({**TABLE, "columns": [column]})[1]["schema"], [("threshold", ("map", "string", "double"), False)])

    def test_a_table_without_properties_gets_none(self):
        self.assertIsNone(self._create(TABLE)[1]["configuration"])


if __name__ == "__main__":
    unittest.main()
