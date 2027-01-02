"""From which columns each column of silver, features and the labels is made: governance/column_lineage.json, which DataHub shows (doc 08 s8.7).

    uv run python processing/tools/column_lineage.py            write the file
    uv run python processing/tools/column_lineage.py --check    fail if the committed file is not what the code gives (CI, workflow `lineage`)

It runs the real jobs with OpenLineage on empty tables. OpenLineage reads the plan of Spark, not the rows, so no data is needed: only the columns of
the contracts. It runs in CI and never in the cluster: OpenLineage knows the open source Unity Catalog on Spark 4 only, and there no job depends on DataHub.

1. Every table of the contracts is made empty in a local catalog: `aml_ibm.silver.transaction` is `aml_ibm__silver.transaction`.
2. Each job runs on them with its own way of writing. The quality gate is skipped: it has nothing to check.
3. The events of OpenLineage say, for each column of a written table, the columns it comes from and how.

Laptop with little memory: do not run it here, take the file from the artifact `column-lineage` of the workflow.
"""
import argparse
import difflib
import json
import os
import re
import sys
import tempfile
from collections import defaultdict
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "governance" / "column_lineage.json"
TABLES = ROOT / "dags" / "aml_common" / "generated" / "tables.json"
OPENLINEAGE = "io.openlineage:openlineage-spark_2.12:1.56.0"
DAY = "2025-01-05"
RUN = "column-lineage"


def local(full_name: str) -> str:
    catalog, schema, table = full_name.split(".")
    return f"{catalog}__{schema}.{table}"


def source_name(dataset: dict) -> str:
    """`/.../warehouse/aml_ibm__silver.db/transaction` is `aml_ibm.silver.transaction`; a file, such as the exchange rates, is `file:<its name>`."""
    name = dataset["name"].rstrip("/")
    found = re.search(r"/([a-z0-9_]+?)__([a-z0-9_]+)\.db/([a-z0-9_]+)$", name)
    if not found and ".db/" in name:
        raise SystemExit(f"a table of the local catalog that is not understood: {name}")
    return ".".join(found.groups()) if found else f"file:{name.rsplit('/', 1)[-1]}"


def session(folder: Path):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (SparkSession.builder.master("local[2]").appName(RUN)
               .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
               .config("spark.databricks.delta.snapshotPartitions", "1").config("spark.sql.warehouse.dir", str(folder / "warehouse"))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               # the optimizer would replace the plan of an empty table by an empty one, and the lineage with it
               .config("spark.sql.adaptive.enabled", "false")
               .config("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation")
               .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
               .config("spark.openlineage.transport.type", "file").config("spark.openlineage.transport.location", str(folder / "events.jsonl")))
    return configure_spark_with_delta_pip(builder, extra_packages=[OPENLINEAGE]).getOrCreate()


def create_tables(spark, tables: list[dict]) -> None:
    for schema in sorted({local(f"{t['catalog']}.{t['schema']}.x").split(".")[0] for t in tables}):
        spark.sql(f"CREATE DATABASE {schema}")
    for t in tables:
        columns = ", ".join(f"`{c['name']}` {c['type_text']}" for c in t["columns"])
        spark.sql(f"CREATE TABLE {local('.'.join((t['catalog'], t['schema'], t['name'])))} ({columns}) USING delta")


def run_jobs(spark) -> None:
    """Every job that makes a table from tables, for each source. A new job is added here; the comparison with governance/lineage.yaml finds a missing one.
    Not the threshold test of UC6: its totals go through the driver, so Spark sees no column behind them (governance/tests/test_column_lineage.py)."""
    from aml_governance import gate
    import lightgbm
    import numpy as np
    from aml_processing import daily_job, features_job, graph_job, labels_job, measure_job, mlflow_runs, risk_job, rules_job, screening_job, static_job, transaction_job, transfer_features_job, transfer_model, transfer_scoring

    gate.run_checks = lambda *args, **kwargs: []          # nothing to check in an empty table; an empty list opens the gate
    common = {"read": lambda name: spark.table(local(name)), "record": lambda rows: None}

    def day_writer(write):
        return lambda df, table, day: write(df, local(table), day)

    def risk(source: str) -> int:
        """It refuses a period without a customer, or a day without a transaction."""
        spark.sql(f"INSERT INTO {local(f'aml_{source}.features.account_profile')} (account_key) VALUES ('a')")
        month = DAY[:7]
        first, last = rules_job.period(month)
        spark.sql(f"INSERT INTO {local(f'aml_{source}.silver.account_edge_daily')} (business_date, src_account_key, dst_account_key) "
                  f"SELECT explode(sequence(DATE'{first}', DATE'{last}')), 'a', 'b'")
        spark.sql(f"INSERT INTO {local(f'aml_{source}.silver.transaction')} (business_date) SELECT explode(sequence(DATE'{first}', DATE'{last}'))")
        return risk_job.run(spark, source, month, RUN, write=day_writer(risk_job.replace_scores(first, last)), **common)

    def rules(source: str) -> int:
        spark.sql(f"INSERT INTO {local(f'aml_{source}.silver.transaction')} (txn_id, business_date, source_partition) VALUES ('t', DATE'{DAY}', 'v')")      # it refuses a month without a transaction
        if source == "ibm":      # nor banks without a crypto exchange
            spark.sql(f"INSERT INTO {local('aml_ibm.silver.bank')} (variant, bank_id, bank_category) VALUES ('v', '1', 'CRYPTO_EXCHANGE')")
        month = DAY[:7]
        return rules_job.run(spark, source, month, RUN, write=day_writer(rules_job.replace_alerts(*rules_job.period(month))), **common)

    def graph(source: str) -> int:
        """It refuses a month without an edge."""
        spark.sql(f"INSERT INTO {local(f'aml_{source}.silver.account_edge_daily')} (business_date, src_account_key, dst_account_key) VALUES (DATE'{DAY}', 'a', 'b')")
        month = DAY[:7]
        return graph_job.run(spark, source, month, RUN, write=day_writer(graph_job.replace_found(*rules_job.period(month))), **common)

    def screening(source: str) -> int:
        """It refuses an empty list and accounts without a name, so there is one of each."""
        column = screening_job.X.NAME_COLUMN[source]
        spark.sql(f"INSERT INTO {local(f'aml_{source}.silver.account_ext')} (account_key, {column}) VALUES ('a', 'some name')")
        spark.sql(f"INSERT INTO {local('aml_shared.reference.watchlist_entity')} (entity_id, snapshot_date, name, name_norm) VALUES ('e', DATE'{DAY}', 'n', 'n')")
        return screening_job.run(spark, source, DAY, RUN, write=day_writer(screening_job.replace_hits), read=common["read"])

    def measured_rules(source: str) -> int:
        """It refuses a period where one of its tables is empty, and an alert on a transaction without a label. The transaction of IBM is the one of `rules`."""
        account, case = ("ibm|v|1|a", "v|p") if source == "ibm" else ("a", "p")
        spark.sql(f"INSERT INTO {local(f'aml_{source}.gold.alert_raw')} (alert_id, detector, rule_id, rule_version, account_key, business_date, txn_ids, is_shadow) "
                  f"VALUES ('1', 'RULE', 'R2', '1', '{account}', DATE'{DAY}', array('t'), false)")
        spark.sql(f"INSERT INTO {local(f'aml_labels.{source}.txn_label')} (txn_id, business_date, is_sar) VALUES ('t', DATE'{DAY}', true)")
        spark.sql(f"INSERT INTO {local(f'aml_labels.{source}.account_label_daily')} (account_key, business_date, is_sar_day) VALUES ('{account}', DATE'{DAY}', true)")
        spark.sql(f"INSERT INTO {local(f'aml_{source}.features.account_daily_agg')} (account_key, business_date) VALUES ('{account}', DATE'{DAY}')")
        for cases in ("laundering_pattern",) if source == "ibm" else ("laundering_pattern", "normal_pattern"):
            spark.sql(f"INSERT INTO {local(f'aml_labels.{source}.{cases}')} (pattern_id, account_key, pattern_type) VALUES ('{case}', '{account}', 'cycle')")
        return measure_job.run_rules(spark, source, DAY, DAY, RUN, write=day_writer(measure_job.replace_periods(date.fromisoformat(DAY), date.fromisoformat(DAY))), **common)

    def measured_screening(source: str) -> int:
        """It refuses a day without a hit, and labels without a planted name."""
        spark.sql(f"INSERT INTO {local(f'aml_{source}.gold.screening_hit')} (account_key, entity_id, business_date, match_class, list_snapshot_date, thresholds_version) "
                  f"VALUES ('a', 'e', DATE'{DAY}', 'MATCH', DATE'{DAY}', '1')")
        spark.sql(f"INSERT INTO {local(f'aml_labels.{source}.screening_truth')} (account_key, planted_entity_id, planted_snapshot_date, perturbation_type) "
                  f"VALUES ('a', 'e', DATE'{DAY}', 'TYPO')")
        return measure_job.run_screening(spark, source, DAY, RUN, write=day_writer(measure_job.replace_screening), **common)

    def transfer_features() -> int:
        """It refuses a month without an ACH transfer."""
        spark.sql(f"INSERT INTO {local('aml_ibm.silver.transaction')} (txn_id, business_date, source_partition, from_account_key, to_account_key, payment_type) "
                  f"VALUES ('ach', DATE'{DAY}', 'v', 'ibm|v|1|a', 'ibm|v|1|b', 'ACH')")
        month = DAY[:7]
        return transfer_features_job.run(spark, month, RUN, write=day_writer(transfer_features_job.replace_days(*rules_job.period(month))), **common)

    def scored() -> int:
        """The transfer of `transfer_features`, and a model that learnt from two made-up ones."""
        names = transfer_model.STORED
        data = lightgbm.Dataset(np.array([[0.0] * len(names), [1.0] * len(names)]), np.array([0, 1]), feature_name=names)
        text = lightgbm.train({"objective": "binary", "verbosity": -1, "min_data_in_leaf": 1, "min_data_in_bin": 1}, data, 1).model_to_string().encode()

        class Mlflow:
            def champion(self, _name):
                return mlflow_runs.Champion("1", text, {"model_sha256": "x", "transfers_per_day": 1, "variants": ["v"], "learnt_from": {"last_day": "2025-01-01"}})
        return transfer_scoring.run(spark, DAY, RUN, Mlflow(), write=day_writer(rules_job.replace_alerts(date.fromisoformat(DAY), date.fromisoformat(DAY), transfer_scoring.DETECTOR)), **common)

    for source in ("amlgentex", "ibm"):
        ibm = {"variants": ["HI-Small"], "existing": lambda *args: set()} if source == "ibm" else {}
        jobs = [
            lambda: static_job.run(spark, source, DAY, RUN, write=lambda df, table: static_job.write_table(df, local(table)), **common),
            lambda: labels_job.run(spark, source, DAY, RUN, write=lambda df, table: static_job.write_table(df, local(table)), **common),
            lambda: transaction_job.run(spark, source, DAY, RUN, write=day_writer(transaction_job.replace_day), **ibm, **common),
            lambda: daily_job.run(spark, source, DAY, RUN, write=day_writer(transaction_job.replace_day), **common),
            lambda: features_job.run(spark, source, DAY, RUN, write=day_writer(features_job.write_features), **common),
            *([lambda: risk(source), lambda: rules(source), lambda: graph(source)] if source == "amlgentex" else [lambda: rules(source)]),
            lambda: screening(source),
            lambda: measured_rules(source),
            lambda: measured_screening(source),
            *([transfer_features, scored] if source == "ibm" else []),
        ]
        for job in jobs:
            if job() != 0:
                raise SystemExit("a job stopped before it wrote: there is no lineage to read")


def read_events(spark, folder: Path) -> list[dict]:
    spark.sparkContext._jsc.sc().listenerBus().waitUntilEmpty()
    return [json.loads(line) for line in (folder / "events.jsonl").read_text().splitlines() if line.strip()]


def harvest(events: list[dict], tables: list[dict]) -> dict[str, dict]:
    """written table -> {"inputs": [table], "columns": {column: {source column: [how]}}, "rows": {source column: [how]}}.

    `inputs` is every table the write reads, also one that gives no column (a count of its rows).
    `columns` is what a value is made from (IDENTITY, TRANSFORMATION, AGGREGATION) or depends on (CONDITIONAL, WINDOW). `rows` is what decides which
    rows there are (JOIN, FILTER, GROUP_BY, SORT): it touches every column alike. A column with no source holds a constant, or a count of rows.
    Both kinds of event count: the one at the end of a write may come without its columns."""
    found: dict = defaultdict(lambda: {"inputs": set(), "columns": defaultdict(lambda: defaultdict(set)), "rows": defaultdict(set)})

    def how(source: dict) -> set[str]:
        return {t["subtype"] for t in source["transformations"]}

    for event in events:
        for output in event.get("outputs", []):
            said = output.get("facets", {}).get("columnLineage")
            if not said:
                continue
            table = found[source_name(output)]
            table["inputs"] |= {source_name(source) for source in event.get("inputs", [])}
            for source in said.get("dataset", []):
                table["rows"][f"{source_name(source)}.{source['field']}"] |= how(source)
            for column, sources in said["fields"].items():
                for source in sources["inputFields"]:
                    table["columns"][column][f"{source_name(source)}.{source['field']}"] |= how(source)

    def plain(sources: dict) -> dict[str, list[str]]:
        return {name: sorted(ways) for name, ways in sorted(sources.items())}

    columns_of = {f"{t['catalog']}.{t['schema']}.{t['name']}": [c["name"] for c in t["columns"]] for t in tables}
    return {table: {"inputs": sorted(found[table]["inputs"]), "columns": {c: plain(found[table]["columns"].get(c, {})) for c in columns_of[table]}, "rows": plain(found[table]["rows"])}
            for table in sorted(found)}


def text_of(lineage: dict) -> str:
    """One line for each column, so that a pull request shows what changed."""
    blocks = []
    for table, said in lineage.items():
        columns = ",\n".join(f"   {json.dumps(c)}: {json.dumps(sources)}" for c, sources in said["columns"].items())
        blocks.append(f' {json.dumps(table)}: {{\n  "inputs": {json.dumps(said["inputs"])},\n  "columns": {{\n{columns}\n  }},\n  "rows": {json.dumps(said["rows"])}\n }}')
    return "{\n" + ",\n".join(blocks) + "\n}\n"


def generate() -> str:
    os.environ.setdefault("AML_CONTRACTS_DIR", str(ROOT / "contracts"))
    os.environ.setdefault("AML_REFERENCE_DIR", str(ROOT / "reference"))
    tables = json.loads(TABLES.read_text())
    folder = Path(tempfile.mkdtemp())
    spark = session(folder)
    try:
        create_tables(spark, tables)
        run_jobs(spark)
        return text_of(harvest(read_events(spark, folder), tables))
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="compare with the committed file; what the code gives is written to column_lineage.json")
    args = parser.parse_args()
    content = generate()
    if not args.check:
        OUTPUT.write_text(content)
        print(f"wrote {OUTPUT.relative_to(ROOT)}")
        return 0
    Path("column_lineage.json").write_text(content)
    committed = OUTPUT.read_text() if OUTPUT.is_file() else ""
    if committed == content:
        print("the committed column lineage is what the code gives")
        return 0
    sys.stdout.writelines(difflib.unified_diff(committed.splitlines(True), content.splitlines(True), "committed", "what the code gives", n=0))
    print(f"\n{OUTPUT.relative_to(ROOT)} is not what the code gives: take it from the artifact `column-lineage` of this run, look at it, and commit it")
    return 1


if __name__ == "__main__":
    sys.exit(main())
