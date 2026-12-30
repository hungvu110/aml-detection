"""No label and no customer name reaches silver, features or gold: test T13 of doc 06, on every column (governance/column_lineage.json, which the
workflow `lineage` keeps equal to what the code of the jobs does). Standard library and PyYAML only: the workflow `contracts` runs it."""
import copy
import json
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
LINEAGE = json.loads((ROOT / "governance" / "column_lineage.json").read_text())
SEALED = ("C3", "C5")            # doc 06 s3: names, and labels
ROWS = "(rows)"                  # what decides which rows a table has: joins, filters, groups

# (table without its catalog, column) -> (the sealed sources it may have, why that tells nothing). A new line here is a decision: say why.
ALLOWED = {
    ("silver.transaction", "txn_id"): ({"bronze.tx_log.is_sar", "bronze.tx_log.pattern_id", "bronze.tx_log.model_type", "bronze.trans.is_laundering"},
                                       "only puts lines that are the same in every other column in a fixed order, before they are numbered"),
    ("silver.transaction", ROWS): ({"bronze.patterns.*"}, "a left join on a key made unique first: it adds the case for txn_label, and no row comes or goes"),
    ("silver.account_ext", "entity_type"): ({"bronze.accounts.entity_name"}, "the legal type at the start of the name (Corporation #123), never the name"),
}
ALLOWED["silver.transaction_ext", "txn_id"], ALLOWED["silver.transaction_ext", ROWS] = ALLOWED["silver.transaction", "txn_id"], ALLOWED["silver.transaction", ROWS]


def levels() -> dict[str, str]:
    """Full column name -> C3 or C5, for the columns that the contracts mark and every column of the label tables."""
    found = {}
    for path in (ROOT / "contracts").rglob("*.odcs.yaml"):
        contract = yaml.safe_load(path.read_text())
        properties = {p["property"]: p["value"] for p in contract["customProperties"]}
        for catalog in properties["catalogs"]:
            for table in contract["schema"]:
                for column in table["properties"]:
                    level = "C5" if properties["kind"] == "label" else column.get("classification")
                    if level in SEALED:
                        found[f"{catalog}.{contract['id'].split('.')[0]}.{table['physicalName']}.{column['name']}"] = level
    return found


LEVELS = levels()


def leaks(lineage: dict) -> list[str]:
    """Every sealed column that a table outside the labels takes something from, unless the target has the same level or ALLOWED says why not.
    Looking at one step is enough: whatever is made from silver is made from columns that passed here."""
    level, found = LEVELS, []
    for table, said in lineage.items():
        if table.startswith("aml_labels."):
            continue
        catalog, short = table.split(".", 1)
        for column, sources in [*said["columns"].items(), (ROWS, said["rows"])]:
            allowed = ALLOWED.get((short, column), (set(), ""))[0]
            for source, how in sources.items():
                name = source.removeprefix(f"{catalog}.")
                if source in level and level.get(f"{table}.{column}") != level[source] and not {name, f"{name.rsplit('.', 1)[0]}.*"} & allowed:
                    found.append(f"{table}.{column} <- {source} ({level[source]}, {', '.join(how)})")
    return found


class ColumnLineageTest(unittest.TestCase):
    def test_no_label_and_no_name_reaches_silver_features_or_gold(self):
        self.assertEqual(leaks(LINEAGE), [])

    def test_a_label_in_a_value_and_a_label_in_a_filter_are_both_found(self):
        table = "aml_amlgentex.features.account_daily_agg"
        for place, column in (("columns", "n_in"), ("rows", ROWS)):
            broken = copy.deepcopy(LINEAGE)
            target = broken[table]["rows"] if place == "rows" else broken[table]["columns"][column]
            target["aml_labels.amlgentex.txn_label.is_sar"] = ["CONDITIONAL"]
            self.assertEqual(leaks(broken), [f"{table}.{column} <- aml_labels.amlgentex.txn_label.is_sar (C5, CONDITIONAL)"])
        broken = copy.deepcopy(LINEAGE)
        broken["aml_ibm.silver.account"]["columns"]["bank"]["aml_ibm.bronze.accounts.entity_name"] = ["IDENTITY"]
        self.assertEqual(len(leaks(broken)), 1)

    def test_every_exception_is_still_needed(self):
        used = {(table.split(".", 1)[1], column) for table, said in LINEAGE.items() for column, sources in [*said["columns"].items(), (ROWS, said["rows"])]
                if any(source in LEVELS for source in sources)}
        self.assertLessEqual(set(ALLOWED), used)

    def test_it_agrees_with_the_declared_table_lineage(self):
        """Each declared table is there, and takes its values from its declared inputs only. A file (the exchange rates) is no table of the catalogue."""
        declared = {}
        for job in yaml.safe_load((ROOT / "governance" / "lineage.yaml").read_text())["jobs"]:
            for source in job["sources"]:
                for table, inputs in job["tables"].items():
                    declared[table.replace("<source>", source)] = {i.replace("<source>", source) for i in inputs}
        self.assertEqual(set(LINEAGE), set(declared))
        for table, said in LINEAGE.items():
            values = {s.rsplit(".", 1)[0] for sources in said["columns"].values() for s in sources if not s.startswith("file:")}
            with self.subTest(table):
                self.assertLessEqual(values, declared[table])
                self.assertLessEqual(declared[table], values | {s.rsplit(".", 1)[0] for s in said["rows"]})


if __name__ == "__main__":
    unittest.main()
