import logging

from aml_ingestion.log import Log, render


def test_render_puts_the_fields_after_the_message_as_key_value_pairs():
    assert render("manifest chosen", drop_id="20261212T085658Z", files=1) == "manifest chosen: drop_id=20261212T085658Z files=1"


def test_render_without_fields_is_just_the_message():
    assert render("job started") == "job started"


def test_render_quotes_values_that_hold_spaces_and_keeps_them_on_one_line():
    assert render("gate closed", problem="part-0: 9 rows read,\nthe manifest says 10") == 'gate closed: problem="part-0: 9 rows read, the manifest says 10"'


def test_without_spark_it_logs_through_python_logging(caplog):
    with caplog.at_level(logging.INFO, logger="aml.ingestion"):
        Log(None).info("loaded", rows=3)
        Log(None).error("gate closed", problems=2)
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [("INFO", "loaded: rows=3"), ("ERROR", "gate closed: problems=2")]


def test_with_spark_it_logs_through_log4j_of_the_jvm(spark):
    log = Log(spark)
    log.info("hello from the test", rows=1)
    log.warn("careful")
    log.error("broken", reason="x")  # must not raise
