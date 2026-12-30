"""What DataHub says about a quality rule (aml_common/rule_text.py), on the real contracts of the repository."""
import sys
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aml_common import metadata_sync as sync, rule_text as text  # noqa: E402

CONTRACTS = sync.load_contracts()
NOTES = yaml.safe_load((sync.REPO / "governance" / "rule_notes.yaml").read_text())
AGG, TRANSACTION = "aml_amlgentex.features.account_daily_agg", "aml_ibm.silver.transaction"


def rule(table: str, rule_id: str) -> dict:
    return next(r["text"] for r in CONTRACTS[table]["rules"] if r["rule_id"] == rule_id)


class RuleTextTest(unittest.TestCase):
    def test_every_rule_has_a_sentence_a_logic_a_reason_and_a_consequence(self):
        for table, contract in CONTRACTS.items():
            for r in contract["rules"]:
                with self.subTest(table=table, rule=r["rule_id"]):
                    said = r["text"]
                    self.assertNotIn(r["rule_id"] + " (", said["title"])
                    self.assertTrue(all(said[k] for k in ("title", "logic", "why", "if_it_fails", "checked_by", "defined_in")), said)

    def test_a_rule_written_in_sql_needs_a_note_and_a_note_needs_a_rule(self):
        rules = [r for c in CONTRACTS.values() for r in c["rules"]]
        self.assertEqual({r["rule_id"] for r in rules if r["check"].kind == "unexpected_rows"} - {k for k, n in NOTES.items() if n.get("says")}, set())
        known = {r["rule_id"] for r in rules} | {f"{c['id']} {r['rule_id']}" for c in CONTRACTS.values() for r in c["rules"]}
        self.assertEqual(set(NOTES) - known, set())

    def test_a_column_that_must_not_be_empty(self):
        said = rule(AGG, "required_n_out")
        self.assertEqual(said["title"], "n_out is never empty")
        self.assertIn("SELECT COUNT(*) AS rows_failing\nFROM new_rows\nWHERE n_out IS NULL", said["logic"])
        self.assertIn(AGG, said["logic"])
        self.assertIn("Outgoing transactions", said["column_meaning"])
        self.assertEqual((said["columns"], said["defined_in"]), (["n_out"], "contracts/features/account_daily_agg.odcs.yaml"))
        self.assertIn("nothing of that load is written", said["if_it_fails"])

    def test_the_other_kinds(self):
        for table, rule_id, title, logic in (
                (TRANSACTION, "payment_type_valid", "payment_type is one of 9 allowed values", "payment_type NOT IN ('TRANSFER', 'CASH',"),
                (TRANSACTION, "unique_txn_id", "txn_id appears only once", "GROUP BY txn_id\n  HAVING COUNT(*) > 1"),
                (AGG, "primary_key", "account_key and business_date together appear only once", "GROUP BY account_key, business_date"),
                (TRANSACTION, "account_keys_exist", "from_account_key and to_account_key exist in silver.account", "NOT EXISTS (SELECT 1 FROM aml_ibm.silver.account AS a WHERE a.account_key = n.from_account_key)"),
                (AGG, "account_keys_exist", "account_key exists in silver.account", "WHERE a.account_key = n.account_key)"),       # not a column compared with itself
                (TRANSACTION, "amount_base_non_negative", "The amount in US dollars is never negative", "WHERE amount_base < 0"),
                (TRANSACTION, "rows_match_source", "As many rows as the bronze data it is made from", "counted on its bronze source"),
                ("aml_ibm.silver.bank", "rows_match_source", "One row for each bank of the bronze accounts", "counted on its bronze source"),
                ("aml_ibm.bronze.trans", "rows_match_manifest", "As many rows as the manifest of the source announced", "total of the manifest"),
                (AGG, "type_n_out", "n_out is of type int", "n_out: IntegerType"),
                (TRANSACTION, "type_amount", "amount is a decimal", "digits of a decimal"),                  # the gate does not compare (18,4)
                ("aml_labels.ibm.account_label_daily", "type_typologies", "typologies is an array", "what an array holds"),
                (AGG, "columns_match", "The table has exactly the 20 columns of its contract", "account_key, business_date, n_in")):
            with self.subTest(rule_id):
                said = rule(table, rule_id)
                self.assertEqual(said["title"], title)
                self.assertIn(logic, said["logic"])

    def test_a_rule_that_only_warns_says_so(self):
        [warns] = {r["text"]["if_it_fails"] for c in CONTRACTS.values() for r in c["rules"] if r["level"] == "warn"}
        self.assertIn("still written", warns)


class ShareTest(unittest.TestCase):
    def test_a_share_is_never_rounded_up_to_all(self):
        for failed, total, said in ((0, 5432, "5,432 of 5,432 (100%)"), (1, 1_000_000, "999,999 of 1,000,000 (99.99%)"), (1, 4, "3 of 4 (75%)"), (0, 0, "0 of 0")):
            self.assertEqual(text.share(failed, total), said)

    def test_a_label_table_shows_the_share_only(self):
        self.assertEqual(text.share(0, 5432, hide=True), "100%")
        self.assertEqual(text.share(1, 4, hide=True), "75%")
        self.assertEqual(text.share(0, 0, hide=True), "100%")           # "no row" would say that there is no label


class MeasuredTest(unittest.TestCase):
    def test_only_numbers_are_read_from_what_a_check_has_seen(self):
        self.assertEqual(text.rows_seen("0 of 5432 rows"), 5432)
        for other in ("Nguyen Van A", "3 of 5 rows of Nguyen", "None of None rows", "", None, "5432"):
            self.assertIsNone(text.rows_seen(other))
        self.assertEqual((text.number("5432"), text.number("Nguyen"), text.number(None)), (5432, None, None))


if __name__ == "__main__":
    unittest.main()
