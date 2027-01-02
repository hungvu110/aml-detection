"""governance/lineage.yaml, which DataHub shows, against the tables that the code of the jobs reads and writes. No Spark is started."""
from pathlib import Path

import pytest
import yaml

from aml_processing import daily_job, experiment_job, features_job, graph_job, labels_job, measure_job, risk_job, rules_job, screening_job, static_job, transaction_job, transfer_features_job, transfer_scoring, tuning_job

ROOT = Path(__file__).resolve().parents[2]
SOURCES = ("amlgentex", "ibm")

# what each table of the daily jobs is built from (`frames` in daily_job.run and features_job.run); a change there is made here and in the file
DAILY_INPUTS = {
    "silver_daily_<source>": {"account_edge_daily": {"transaction"}, "account_label_daily": {"transaction", "txn_label"}},
    "features_daily_<source>": {"account_daily_agg": {"transaction", "account_edge_daily", "account_counterparty"},
                                "account_counterparty": {"account_edge_daily"}},
}
TESTED_DAGS = {"silver_static_datasets", "labels_static_datasets", "silver_transaction_<source>", "detect_rules_<source>", "screening", "measure", "measure_rules_ibm", "try_thresholds", "try_thresholds_ibm", "features_ach_ibm", *DAILY_INPUTS}


def declared(source: str, dag: str) -> dict[str, set[str]]:
    jobs = [j for j in yaml.safe_load((ROOT / "governance/lineage.yaml").read_text())["jobs"] if j["dag"] == dag and source in j["sources"]]
    assert jobs
    return {table.replace("<source>", source): {t.replace("<source>", source) for t in inputs} for job in jobs for table, inputs in job["tables"].items()}


def used_by(builder, reads: dict[str, str]) -> set[str]:
    """The tables a builder of a static job takes: the names in its `b["..."]`."""
    return {reads[name] for name in builder.__code__.co_consts if isinstance(name, str) and name in reads}


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize("dag, plan", [("silver_static_datasets", static_job._outputs), ("labels_static_datasets", labels_job._plan)])
def test_a_static_job_is_declared_table_by_table(source, dag, plan):
    reads, outputs = plan(source)
    assert declared(source, dag) == {output.table: used_by(output.build, reads) for output in outputs}


@pytest.mark.parametrize("source", SOURCES)
def test_the_transaction_job(source):
    names, bronze = transaction_job.silver_tables(source), transaction_job.bronze_tables(source)
    found = declared(source, "silver_transaction_<source>")
    assert set(found) == {names[n] for n in ("transaction", "transaction_ext", "txn_label")}
    assert found[names["txn_label"]] == set(bronze.values())
    assert found[names["transaction"]] == found[names["transaction_ext"]] == {bronze["transactions"]}


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize("dag, job, only_checked", [("silver_daily_<source>", daily_job, {"account"}), ("features_daily_<source>", features_job, {"account"})])
def test_a_daily_job_reads_and_writes_what_is_declared(source, dag, job, only_checked):
    names, found = job.tables(source), declared(source, dag)
    assert found == {names[table]: {names[i] for i in inputs} for table, inputs in DAILY_INPUTS[dag].items()}
    assert set(found) | set().union(*found.values()) == {table for name, table in names.items() if name not in only_checked}


def test_the_jobs_of_the_tiers_the_rules_and_the_graph():
    """The job of the tiers looks into `transaction` only to see whether the edges are complete."""
    risk, rules, graph = risk_job.tables("amlgentex"), rules_job.tables("amlgentex"), graph_job.tables("amlgentex")
    of_the_graph = {graph["transaction"], graph["account_edge_daily"]}
    assert declared("amlgentex", "detect_rules_<source>") == {risk["customer_risk_daily"]: {risk["account_profile"], risk["account_edge_daily"]},
                                                              rules["alert_raw"]: {rules["transaction"], rules["account_counterparty"], rules["customer_risk_daily"], *of_the_graph},
                                                              graph["graph_pattern_hit"]: of_the_graph}
    ibm, model = rules_job.tables("ibm"), transfer_scoring.tables()          # DataHub keeps one job for each table, so the one of the rules names what the model reads too
    assert declared("ibm", "detect_rules_<source>") == {ibm["alert_raw"]: {ibm["transaction"], ibm["bank"], ibm["account_counterparty"], model["ach_transfer_daily"]}}
    assert model["alert_raw"] == ibm["alert_raw"]


@pytest.mark.parametrize("source", SOURCES)
def test_the_screening_job(source):
    names = screening_job.tables(source)
    assert declared(source, "screening") == {names["screening_hit"]: {names["account_ext"], names["watchlist_entity"]}}


@pytest.mark.parametrize("source", SOURCES)
def test_the_jobs_of_the_measurement(source):
    screening = measure_job.screening_tables(source)
    expected = {screening["screening_performance"]: {screening["screening_hit"], screening["screening_truth"]}}
    if source == "amlgentex":
        names = measure_job.rule_tables(source)
        used = {"rule_performance": ("account_daily_agg", "txn_label", "account_label_daily"), "typology_coverage": ("txn_label", "laundering_pattern"),
                "fp_by_normal_pattern": ("account_daily_agg", "txn_label", "normal_pattern")}
        expected |= {names[table]: {names["alert_raw"], *(names[i] for i in inputs)} for table, inputs in used.items()}
    assert declared(source, "measure") == expected


def test_the_measurement_of_the_rules_of_ibm():
    names = measure_job.rule_tables("ibm")
    used = {"rule_performance": ("transaction", "account_daily_agg", "txn_label", "account_label_daily"), "typology_coverage": ("transaction", "txn_label", "laundering_pattern")}
    assert declared("ibm", "measure_rules_ibm") == {names[table]: {names["alert_raw"], *(names[i] for i in inputs)} for table, inputs in used.items()}


def test_the_job_of_the_threshold_test():
    names = experiment_job.tables("amlgentex")
    assert declared("amlgentex", "try_thresholds") == {names["threshold_experiment"]: {table for name, table in names.items() if name != "threshold_experiment"}}


def test_the_job_of_the_transfer_features():
    names = transfer_features_job.tables()
    assert declared("ibm", "features_ach_ibm") == {names["ach_transfer_daily"]: {names["transaction"], names["account_counterparty"]}}


def test_the_job_of_the_threshold_test_of_ibm():
    names = tuning_job.tables()
    assert declared("ibm", "try_thresholds_ibm") == {names["threshold_experiment"]: {table for name, table in names.items() if name != "threshold_experiment"}}


def test_each_table_is_made_once_and_by_a_job_that_is_tested_here():
    made = [(table, source) for job in yaml.safe_load((ROOT / "governance/lineage.yaml").read_text())["jobs"] for source in job["sources"]
            for table in job["tables"]]
    assert len(made) == len(set(made))
    assert {j["dag"] for j in yaml.safe_load((ROOT / "governance/lineage.yaml").read_text())["jobs"]} == TESTED_DAGS


def test_no_label_feeds_silver_features_or_an_alert():
    """T13, on the declared lineage: a line from a label into silver, features or an alert would be a leak, or a mistake that looks like one. The totals of UC6
    are made from labels, so nothing may be made from them."""
    labels = {"aml_ibm.bronze.patterns", "aml_amlgentex.bronze.alert_models", "aml_amlgentex.bronze.normal_models"}
    made = {(job["dag"], table): inputs for job in yaml.safe_load((ROOT / "governance/lineage.yaml").read_text())["jobs"] for source in job["sources"]
            for table, inputs in declared(source, job["dag"]).items()}
    totals = {table for dag, table in made if dag in ("measure", "measure_rules_ibm", "try_thresholds", "try_thresholds_ibm")}
    assert len(totals) == 9
    for (dag, table), inputs in made.items():
        assert not inputs & totals, table
        if not table.startswith("aml_labels.") and table not in totals:
            assert not {i for i in inputs if i.startswith("aml_labels.") or i in labels}, table
