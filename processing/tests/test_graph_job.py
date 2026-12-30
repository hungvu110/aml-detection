"""The job of UC4 end to end: the tables are DataFrames handed to `read`, what it writes is collected by `write`."""
import datetime as dt
from decimal import Decimal

import pytest

from aml_processing import graph_job as J

from test_graph import frames

HITS, ALERTS = "aml_amlgentex.gold.graph_pattern_hit", "aml_amlgentex.gold.alert_raw"
JAN, FEB = dt.date(2025, 1, 30), dt.date(2025, 2, 1)
CIRCLE = [("t1", 28, "x", "m", 900), ("t2", 30, "m", "y", 870), ("t3", 32, "y", "x", 800)]        # closed on 1 February


def run_job(spark, when, accounts="xmy", without=None):
    names, (transaction, edges) = J.tables("amlgentex"), frames(spark, CIRCLE)
    transaction = transaction.where(transaction.txn_id != (without or ""))
    given = {names["transaction"]: transaction, names["account_edge_daily"]: edges, names["account"]: spark.createDataFrame([(a,) for a in accounts], "account_key string")}
    written, recorded, asked = {}, [], []

    def read(name):
        asked.append(name)
        return given[name]

    code = J.run(spark, "amlgentex", when, "run-1", read=read, write=lambda df, table, day: written.__setitem__(table, df.collect()), record=recorded.append)
    return code, written, recorded, asked


def test_a_month_writes_the_hit_and_its_alert(spark):
    code, written, recorded, asked = run_job(spark, "2025-02")
    assert code == 0 and list(written) == [HITS, ALERTS]
    [hit], [alert] = written[HITS], written[ALERTS]
    assert (hit["business_date"], hit["account_keys"], hit["amount_arrived"]) == (FEB, ["x", "m", "y"], Decimal(800))      # its window reaches into January
    assert (alert["alert_id"], alert["account_key"], alert["txn_ids"]) == (hit["hit_id"], "x", ["t1", "t2", "t3"])
    for row in (hit, alert):
        assert (row["source_system"], row["run_id"], row["schema_version"]) == ("AMLGENTEX", "run-1", "1.0.0")
    assert len(recorded) == 2 and all(row[-2] is True for rows in recorded for row in rows)
    assert not [name for name in asked if name.startswith("aml_labels.") or name.endswith("account_ext")]


def test_a_month_without_a_pattern_is_an_empty_answer_and_one_without_an_edge_fails(spark):
    code, written, _, _ = run_job(spark, "2025-01")
    assert code == 0 and written == {HITS: [], ALERTS: []}
    for when in ("2025-06", "2025-02-05"):          # on 5 February the window still reaches the edges of the days before
        code, written, recorded, _ = run_job(spark, when)
        assert code == 1 and written == {} and recorded == []


def test_an_account_that_silver_does_not_know_closes_the_gate(spark):
    code, written, _, _ = run_job(spark, "2025-02", accounts="my")
    assert code == 1 and written == {}


def test_an_edge_without_its_transaction_closes_the_gate(spark):
    code, written, _, _ = run_job(spark, "2025-02", without="t2")
    assert code == 1 and written == {}


def test_only_what_the_graph_found_in_the_period_is_replaced(spark):
    write = J.replace_found(FEB, dt.date(2025, 2, 28))
    alerts, hits = "alert_id string, business_date date, detector string", "hit_id string, business_date date"
    spark.sql("CREATE DATABASE IF NOT EXISTS graph_test")
    spark.createDataFrame([("rule", FEB, "RULE"), ("old", FEB, "GRAPH"), ("january", JAN, "GRAPH")], alerts).write.format("delta").saveAsTable("graph_test.alert_raw")
    spark.createDataFrame([("old", FEB), ("january", JAN)], hits).write.format("delta").saveAsTable("graph_test.graph_pattern_hit")
    write(spark.createDataFrame([("new", FEB, "GRAPH")], alerts), "graph_test.alert_raw", "2025-02-28")
    write(spark.createDataFrame([("new", FEB)], hits), "graph_test.graph_pattern_hit", "2025-02-28")
    assert {r["alert_id"] for r in spark.table("graph_test.alert_raw").collect()} == {"rule", "new", "january"}
    assert {r["hit_id"] for r in spark.table("graph_test.graph_pattern_hit").collect()} == {"new", "january"}


def test_ibm_has_no_pattern_yet():
    with pytest.raises(SystemExit):
        J.tables("ibm")
