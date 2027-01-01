"""No label and no customer name reaches silver, features or gold: test T13 of doc 06, on every column (governance/column_lineage.json, which the
workflow `lineage` keeps equal to what the code of the jobs does). Standard library and PyYAML only: the workflow `contracts` runs it.

What it cannot see: a value that a job collects in its driver and puts back, and which kind of join was used. Two jobs do the first. The screening of UC2 sends the
names of the customers to its workers to compare them; processing/tests/test_screening.py checks that none of them is in its table or its log. The threshold test of
UC6 adds up the totals of each set in its driver (THROUGH_THE_DRIVER); processing/tests/test_experiment_job.py checks that they hold no id.

The totals of UC6 (class C6 of doc 06 s3) are made from labels, that is what they are for. In those tables a label may be counted in a number, and may decide which
rows there are; a column of text that takes something from a label is still a leak, unless ALLOWED names it."""
import copy
import json
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
LINEAGE = json.loads((ROOT / "governance" / "column_lineage.json").read_text())
SEALED = ("C3", "C5")            # doc 06 s3: names, and labels
ROWS = "(rows)"                  # what decides which rows a table has: joins, filters, groups
LABEL_BRONZE = ("alert_models", "normal_models", "patterns")      # doc 06 s2.3: a label as a whole, so every column of them counts as one
NOT_MADE_FROM_TABLES = {"aml_analysis.dq.dq_result",              # the gate of every job writes it
                        "aml_shared.reference.watchlist_entity"}  # from a file of landing

THROUGH_THE_DRIVER = {"aml_amlgentex.gold.threshold_experiment", "aml_ibm.gold.threshold_experiment"}

# (table without its catalog, column) -> ({sealed source: the ways it may be used}, why that tells nothing). Another source, or another way, fails.
# A new line here is a decision: say why.
_ORDER = ({name: {"WINDOW"} for name in ("bronze.tx_log.is_sar", "bronze.tx_log.pattern_id", "bronze.tx_log.model_type", "bronze.trans.is_laundering")},
          "only puts lines that are the same in every other column in a fixed order, before they are numbered")
_CASE_KEY = ("ts", "from_bank", "from_account_raw", "to_bank", "to_account_raw", "amount_received", "receiving_currency", "amount_paid", "payment_currency",
             "payment_format")
_CASE = ({"bronze.patterns.variant": {"JOIN", "GROUP_BY", "FILTER"}, **{f"bronze.patterns.{name}": {"JOIN", "GROUP_BY"} for name in _CASE_KEY}},
         "a left join on a key made unique first: it adds the case for txn_label, and no row comes or goes. That it stays a left join is tested in "
         "processing/tests/test_silver_transaction.py")
_KIND = "the name of a kind of case, the same for all of them: it names no case, no account and no transaction"
ALLOWED = {
    ("silver.transaction", "txn_id"): _ORDER, ("silver.transaction_ext", "txn_id"): _ORDER,
    ("silver.transaction", ROWS): _CASE, ("silver.transaction_ext", ROWS): _CASE,
    ("silver.account_ext", "entity_type"): ({"bronze.accounts.entity_name": {"CONDITIONAL", "TRANSFORMATION"}},
                                            "the legal type at the start of the name (Corporation #123), never the name: the contract allows six values"),
    ("gold.screening_hit", ROWS): ({f"silver.account_ext.{name}": {"FILTER", "JOIN"} for name in ("customer_name", "entity_name")},
                                   "the name of a customer decides which accounts have a hit, which is what a screening is; no column holds it"),
    ("gold.typology_coverage", "typology"): ({"laundering_pattern.pattern_type": {"AGGREGATION"}}, _KIND),
    ("gold.fp_by_normal_pattern", "normal_pattern_type"): ({"normal_pattern.pattern_type": {"CONDITIONAL", "TRANSFORMATION"}}, _KIND),
    ("gold.screening_performance", "perturbation_type"): ({"screening_truth.perturbation_type": {"IDENTITY"}}, _KIND),
}
COUNTING = {"AGGREGATION", "CONDITIONAL"}      # sum(CASE WHEN is_sar ...)
NUMBERS = {"bigint", "double"}
# (table without its catalog) -> the tables it reads beside its declared inputs
ALLOWED_INPUTS = {"silver.transaction": {"bronze.patterns"}, "silver.transaction_ext": {"bronze.patterns"},      # the same left join
                  "features.account_counterparty": {"features.account_counterparty"}}                            # the pairs seen before the day


def contract_tables():
    """(full table name, kind, {column: class}) of every table of the contracts."""
    for path in (ROOT / "contracts").rglob("*.odcs.yaml"):
        contract = yaml.safe_load(path.read_text())
        properties = {p["property"]: p["value"] for p in contract["customProperties"]}
        for catalog in properties["catalogs"]:
            for table in contract["schema"]:
                yield (f"{catalog}.{contract['id'].split('.')[0]}.{table['physicalName']}", properties["kind"],
                       {c["name"]: c.get("classification") for c in table["properties"]})


def levels() -> dict[str, str]:
    """Full column name -> C3 or C5: the columns that the contracts mark, and every column of a table that is a label as a whole."""
    found = {}
    for name, kind, columns in contract_tables():
        whole = kind == "label" or (".bronze." in name and name.rsplit(".", 1)[1] in LABEL_BRONZE)
        found.update({f"{name}.{column}": "C5" if whole else level for column, level in columns.items() if whole or level in SEALED})
    return found


def totals() -> dict[str, set[str]]:
    """Table of class C6 in gold -> its columns that are numbers."""
    found = {}
    for path in (ROOT / "contracts" / "gold").glob("*.odcs.yaml"):
        contract = yaml.safe_load(path.read_text())
        properties = {p["property"]: p["value"] for p in contract["customProperties"]}
        if properties["classification"] == "C6":
            for catalog in properties["catalogs"]:
                found[f"{catalog}.{contract['id']}"] = {c["name"] for c in contract["schema"][0]["properties"] if c["physicalType"] in NUMBERS}
    return found


def without_source(name: str) -> str:
    """aml_amlgentex.gold.x -> gold.x, and aml_labels.amlgentex.x -> x: what ALLOWED calls it."""
    return name.split(".", 2)[2] if name.startswith("aml_labels.") else name.split(".", 1)[1]


def declared_inputs() -> dict[str, set[str]]:
    found = {}
    for job in yaml.safe_load((ROOT / "governance" / "lineage.yaml").read_text())["jobs"]:
        for source in job["sources"]:
            for table, inputs in job["tables"].items():
                found[table.replace("<source>", source)] = {i.replace("<source>", source) for i in inputs}
    return found


LEVELS, DECLARED, TOTALS = levels(), declared_inputs(), totals()


def leaks(lineage: dict) -> list[str]:
    """Every sealed column that a table outside the labels takes something from, unless the target has the same level or ALLOWED says why not.
    Looking at one step is enough: whatever is made from silver is made from columns that passed here."""
    found = []
    for table, said in lineage.items():
        if table.startswith("aml_labels."):
            continue
        catalog, short = table.split(".", 1)
        for column, sources in [*said["columns"].items(), (ROWS, said["rows"])]:
            allowed = ALLOWED.get((short, column), ({}, ""))[0]
            for source, how in sources.items():
                counted = table in TOTALS and LEVELS.get(source) == "C5" and (column == ROWS or column in TOTALS[table] and set(how) <= COUNTING)
                if source in LEVELS and LEVELS.get(f"{table}.{column}") != LEVELS[source] and not counted and not set(how) <= allowed.get(without_source(source), set()):
                    found.append(f"{table}.{column} <- {source} ({LEVELS[source]}, {', '.join(how)})")
        # a table can be used without any of its columns (a count of its rows)
        extra = {f"{catalog}.{name}" for name in ALLOWED_INPUTS.get(short, set())}
        found += [f"{table} reads {name}, which governance/lineage.yaml does not name" for name in said["inputs"]
                  if not name.startswith("file:") and name not in DECLARED.get(table, set()) | extra]
    return found


class ColumnLineageTest(unittest.TestCase):
    def broken(self, table: str, column: str, source: str, *how: str) -> list[str]:
        lineage = copy.deepcopy(LINEAGE)
        said = lineage[table]
        (said["rows"] if column == ROWS else said["columns"][column])[source] = list(how)
        return leaks(lineage)

    def test_no_label_and_no_name_reaches_silver_features_or_gold(self):
        self.assertEqual(leaks(LINEAGE), [])

    def test_a_label_in_a_value_and_a_label_in_a_filter_are_both_found(self):
        table, label = "aml_amlgentex.features.account_daily_agg", "aml_labels.amlgentex.txn_label.is_sar"
        self.assertEqual(self.broken(table, "n_in", label, "CONDITIONAL"), [f"{table}.n_in <- {label} (C5, CONDITIONAL)"])
        self.assertEqual(self.broken(table, ROWS, label, "FILTER"), [f"{table}.{ROWS} <- {label} (C5, FILTER)"])
        self.assertEqual(len(self.broken("aml_ibm.silver.account", "bank", "aml_ibm.bronze.accounts.entity_name", "IDENTITY")), 1)

    def test_an_exception_is_for_one_way_of_using_a_column(self):
        for table, column, source, *how in (
                ("aml_ibm.silver.transaction", "txn_id", "aml_ibm.bronze.trans.is_laundering", "TRANSFORMATION", "WINDOW"),       # hashed into the id
                ("aml_ibm.silver.transaction", ROWS, "aml_ibm.bronze.patterns.attempt_id", "FILTER"),                            # drops the listed lines
                ("aml_ibm.silver.transaction", ROWS, "aml_ibm.bronze.patterns.to_bank", "FILTER"),
                ("aml_ibm.silver.account_ext", "entity_type", "aml_ibm.bronze.accounts.entity_name", "IDENTITY")):                # the name itself
            with self.subTest(source=source, how=how):
                self.assertEqual(len(self.broken(table, column, source, *how)), 1)

    def test_every_column_of_a_label_table_is_a_label(self):
        self.assertEqual(len(self.broken("aml_amlgentex.silver.transaction", ROWS, "aml_amlgentex.bronze.alert_models.shard_id", "JOIN")), 1)
        self.assertEqual(len(self.broken("aml_ibm.features.account_daily_agg", ROWS, "aml_ibm.bronze.patterns.variant", "FILTER")), 1)

    def test_a_label_table_that_is_only_counted_is_found(self):
        lineage = copy.deepcopy(LINEAGE)
        lineage["aml_ibm.features.account_daily_agg"]["inputs"].append("aml_labels.ibm.txn_label")
        self.assertEqual(leaks(lineage), ["aml_ibm.features.account_daily_agg reads aml_labels.ibm.txn_label, which governance/lineage.yaml does not name"])

    def test_a_total_may_count_a_label_and_hold_none(self):
        table, label = "aml_amlgentex.gold.rule_performance", "aml_labels.amlgentex.txn_label"
        self.assertEqual(self.broken(table, "tp", f"{label}.is_sar", "AGGREGATION", "CONDITIONAL"), [])
        self.assertEqual(len(self.broken(table, "tp", f"{label}.is_sar", "IDENTITY")), 1)                     # the label itself, not a count
        self.assertEqual(len(self.broken(table, "rule_id", f"{label}.txn_id", "AGGREGATION")), 1)             # max(txn_id) is a transaction
        self.assertEqual(len(self.broken("aml_amlgentex.gold.typology_coverage", "typology", f"{label}.pattern_id", "AGGREGATION")), 1)
        self.assertEqual(len(self.broken(table, ROWS, "aml_amlgentex.silver.account_ext.customer_name", "FILTER")), 1)      # a name is no label
        self.assertEqual(len(self.broken("aml_amlgentex.gold.alert_raw", ROWS, f"{label}.is_sar", "FILTER")), 1)            # an alert is no total

    def test_the_tables_of_totals_are_those_of_uc6(self):
        self.assertEqual({t.split(".", 1)[1] for t in TOTALS}, {f"gold.{t}" for t in ("rule_performance", "typology_coverage", "fp_by_normal_pattern", "screening_performance", "threshold_experiment")})

    def test_every_exception_is_still_needed(self):
        for (short, column), (sources, _) in ALLOWED.items():
            tables = [t for t in LINEAGE if t.split(".", 1)[1] == short]
            found = {without_source(s): set(how) for t in tables for s, how in (LINEAGE[t]["rows"] if column == ROWS else LINEAGE[t]["columns"].get(column, {})).items()}
            for source, ways in sources.items():
                with self.subTest(short, column=column, source=source):
                    self.assertEqual(found.get(source), ways)
        for short, inputs in ALLOWED_INPUTS.items():
            self.assertLessEqual(inputs, {i.split(".", 1)[1] for t, said in LINEAGE.items() if t.split(".", 1)[1] == short for i in said["inputs"] if "." in i})

    def test_it_agrees_with_the_declared_table_lineage_and_no_table_is_missing(self):
        """Each declared table reads all its declared inputs. A table of the contracts outside bronze that no job here makes would go unchecked."""
        self.assertEqual(set(LINEAGE), set(DECLARED) - THROUGH_THE_DRIVER)
        self.assertEqual({name for name, *_ in contract_tables() if ".bronze." not in name} - NOT_MADE_FROM_TABLES - THROUGH_THE_DRIVER, set(LINEAGE))
        for table, said in LINEAGE.items():
            with self.subTest(table):
                self.assertLessEqual(DECLARED[table], set(said["inputs"]))


if __name__ == "__main__":
    unittest.main()
