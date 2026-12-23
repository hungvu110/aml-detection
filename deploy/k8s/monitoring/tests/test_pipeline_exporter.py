"""Tests of the script inside deploy/k8s/monitoring/pipeline-exporter.yaml (run: python3 -m unittest discover -s deploy/k8s/monitoring/tests).

The script is not a file of its own (Argo CD applies plain manifests), so the test reads it out of the ConfigMap and runs it as a module.
"""
import hashlib
import types
import unittest
from pathlib import Path

import yaml

MANIFEST = Path(__file__).resolve().parents[1] / "pipeline-exporter.yaml"


def load():
    documents = list(yaml.safe_load_all(MANIFEST.read_text()))
    script = next(d for d in documents if d["kind"] == "ConfigMap")["data"]["exporter.py"]
    module = types.ModuleType("exporter")
    exec(compile(script, "exporter.py", "exec"), module.__dict__)
    return module, script, next(d for d in documents if d["kind"] == "Deployment")


exporter, SCRIPT, DEPLOYMENT = load()


class FakeCursor:
    """Answers each of the three queries with canned rows, by a word of the query."""

    def __init__(self, dags, runs, failed):
        self.rows = {"is_paused": dags, "count(DISTINCT": runs, "r.state = 'failed'": failed}
        self.current = []

    def execute(self, sql):
        self.current = next(rows for key, rows in self.rows.items() if key in sql)

    def fetchall(self):
        return self.current

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeConnection:
    def __init__(self, cursor):
        self._cursor, self.closed = cursor, False

    def cursor(self):
        return self._cursor

    def close(self):
        self.closed = True


CURSOR_ARGS = dict(
    dags=[("silver_transaction_ibm", True), ("silver_transaction_amlgentex", False), ("old_dag", False)],
    runs=[("silver_transaction_ibm", 134, 0, 1_700_000_000.0, None), ("silver_transaction_amlgentex", 208, 1, 1_700_000_500.0, 1_700_000_600.0)],
    failed=[("silver_transaction_amlgentex", 1, 1_700_000_100.0), ("not_listed", 3, 5.0)],
)


class ParseTotalsTest(unittest.TestCase):
    def test_reads_pairs_and_ignores_blanks(self):
        self.assertEqual(exporter.parse_totals("a=365, b=165,"), {"a": 365, "b": 165})

    def test_empty_text_gives_no_totals(self):
        self.assertEqual(exporter.parse_totals(None), {})
        self.assertEqual(exporter.parse_totals(""), {})


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        self.dags = exporter.snapshot(FakeCursor(**CURSOR_ARGS))

    def test_a_dag_without_a_run_still_appears_with_its_pause_state(self):
        self.assertEqual(self.dags["old_dag"], {"paused": False})

    def test_runs_and_failures_are_attached_to_their_dag(self):
        amlgentex = self.dags["silver_transaction_amlgentex"]
        self.assertEqual((amlgentex["done"], amlgentex["running"], amlgentex["failed"]), (208, 1, 1))

    def test_rows_of_a_dag_that_is_not_in_the_dag_table_are_dropped(self):
        self.assertNotIn("not_listed", self.dags)


class RenderTest(unittest.TestCase):
    def setUp(self):
        dags = exporter.snapshot(FakeCursor(**CURSOR_ARGS))
        self.text = exporter.render(dags, {"silver_transaction_ibm": 165}, 0.0123)

    def test_paused_and_days_done_are_exposed_per_dag(self):
        self.assertIn('aml_dag_paused{dag_id="silver_transaction_ibm"} 1', self.text)
        self.assertIn('aml_dag_days_done{dag_id="silver_transaction_ibm"} 134', self.text)

    def test_total_days_come_from_the_settings(self):
        self.assertIn('aml_dag_days_total{dag_id="silver_transaction_ibm"} 165', self.text)

    def test_a_dag_with_no_failed_run_shows_zero_so_the_series_exists(self):
        self.assertIn('aml_dag_failed_runs{dag_id="silver_transaction_ibm"} 0', self.text)
        self.assertIn('aml_dag_failed_runs{dag_id="silver_transaction_amlgentex"} 1', self.text)

    def test_a_timestamp_that_does_not_exist_is_left_out(self):
        self.assertNotIn('aml_dag_last_success_timestamp_seconds{dag_id="old_dag"}', self.text)
        self.assertIn('aml_dag_last_success_timestamp_seconds{dag_id="silver_transaction_ibm"} 1.7e+09', self.text)

    def test_exporter_is_up_when_the_database_answered(self):
        self.assertIn("aml_pipeline_exporter_up 1", self.text)

    def test_every_metric_has_help_and_type(self):
        names = {line.split("{")[0].split(" ")[0] for line in self.text.splitlines() if line and not line.startswith("#")}
        for name in names:
            self.assertIn(f"# TYPE {name} gauge", self.text)

    def test_a_quote_in_a_dag_id_is_escaped(self):
        text = exporter.render({'we"ird': {"paused": False}}, {}, 0.0)
        self.assertIn('dag_id="we\\"ird"', text)


class ScrapeTest(unittest.TestCase):
    def test_a_database_error_gives_up_zero_and_no_dag_lines(self):
        def refuse():
            raise OSError("connection refused")
        text = exporter.scrape(refuse, {"silver_transaction_ibm": 165})
        self.assertIn("aml_pipeline_exporter_up 0", text)
        self.assertNotIn("aml_dag_", text)

    def test_the_connection_is_closed_after_a_scrape(self):
        connection = FakeConnection(FakeCursor(**CURSOR_ARGS))
        exporter.scrape(lambda: connection, {})
        self.assertTrue(connection.closed)


class QueryTest(unittest.TestCase):
    def test_every_query_only_reads(self):
        for sql in (exporter.DAGS_SQL, exporter.RUNS_SQL, exporter.FAILED_SQL):
            self.assertTrue(sql.lstrip().upper().startswith("SELECT"))
            for word in ("INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "CREATE", "TRUNCATE"):
                self.assertNotIn(word, sql.upper())


    def test_a_failed_manual_run_is_resolved_by_any_later_success_of_its_dag(self):
        # A manual run carries the time it was triggered as its logical date, so no later run ever has the same one: before this rule a failed
        # manual run of schema_apply (13 Dec 2026) kept PipelineRunFailed critical for 10 days after the DAG had succeeded again.
        sql = " ".join(exporter.FAILED_SQL.split())
        self.assertIn("(r.logical_date IS NULL OR r.run_type = 'manual') AND s.end_date > r.end_date", sql)


class ManifestTest(unittest.TestCase):
    def test_the_pod_restarts_when_the_script_changes(self):
        annotation = DEPLOYMENT["spec"]["template"]["metadata"]["annotations"]["aml/script-sha256"]
        expected = hashlib.sha256(SCRIPT.encode()).hexdigest()[:12]
        self.assertEqual(annotation, expected, f"set aml/script-sha256 to {expected}")

    def test_the_container_cannot_write_or_escalate(self):
        security = DEPLOYMENT["spec"]["template"]["spec"]["containers"][0]["securityContext"]
        self.assertTrue(security["readOnlyRootFilesystem"])
        self.assertFalse(security["allowPrivilegeEscalation"])


if __name__ == "__main__":
    unittest.main()
