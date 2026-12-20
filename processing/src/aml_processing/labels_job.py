"""Bronze to labels for the static sets of one source (doc 03).

    bronze_to_labels_static.py <source> <business_date> --run-id <id>

Builds the label tables that come from the static bronze sets (AMLGentex: `screening_truth`, `normal_pattern`, `laundering_pattern`; IBM:
`screening_truth`, `laundering_pattern`), opens the quality gate on each of them (the keys must exist in `silver.account`), and only when every
gate is open replaces the whole of each table. Re-running gives the same tables. It is the flow of `static_job`, with other tables; run it as
svc-pipeline, after `silver_static_datasets`.
"""
import argparse

from pyspark.sql import SparkSession

from aml_ingestion.log import Log
from aml_processing import silver_labels as L, silver_static as S
from aml_processing.static_job import Output, run as run_static

WHAT = "bronze to labels"


def _plan(source: str) -> tuple[dict[str, str], list[Output]]:
    """(the bronze tables the job reads, the label tables it writes)."""
    bronze = lambda name: f"aml_{source}.bronze.{name}"  # noqa: E731
    label = lambda name: f"aml_labels.{source}.{name}"  # noqa: E731
    if source == S.AMLGENTEX:
        reads = {"accounts": bronze("accounts"), "names": bronze("customer_name_seed"), "alert_models": bronze("alert_models"),
                 "normal_models": bronze("normal_models"), "tx_log": bronze("tx_log")}
        return reads, [
            Output(label("screening_truth"), "labels/screening_truth.amlgentex.odcs.yaml", lambda b: L.amlgentex_screening_truth(b["accounts"], b["names"])),
            Output(label("normal_pattern"), "labels/normal_pattern.amlgentex.odcs.yaml", lambda b: L.amlgentex_normal_pattern(b["normal_models"], b["accounts"])),
            Output(label("laundering_pattern"), "labels/laundering_pattern.amlgentex.odcs.yaml",
                   lambda b: L.amlgentex_laundering_pattern(b["alert_models"], b["accounts"], b["tx_log"], b["normal_models"])),
        ]
    if source == S.IBM:
        reads = {"accounts": bronze("accounts"), "planted": bronze("entity_name_seed"), "patterns": bronze("patterns")}
        return reads, [
            Output(label("screening_truth"), "labels/screening_truth.ibm.odcs.yaml", lambda b: L.ibm_screening_truth(b["accounts"], b["planted"])),
            Output(label("laundering_pattern"), "labels/laundering_pattern.ibm.odcs.yaml", lambda b: L.ibm_laundering_pattern(b["patterns"])),
        ]
    raise SystemExit(f"unknown source {source!r}")


def _parents(source: str) -> dict[str, str]:
    return {"account": f"aml_{source}.silver.account"}


def run(spark, source: str, business_date: str, run_id: str, **kwargs) -> int:
    return run_static(spark, source, business_date, run_id, plan=_plan, parents=_parents, what=WHAT, **kwargs)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source", choices=[S.AMLGENTEX, S.IBM])
    parser.add_argument("business_date")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    log = Log(spark, name="aml.processing")
    try:
        return run(spark, args.source, args.business_date, args.run_id, log=log)
    except Exception as error:  # the traceback follows from Python; this line is the one to grep
        log.section("result: failed")
        log.error(f"{WHAT} failed", error_type=type(error).__name__, error=error)
        raise
    finally:
        spark.stop()
