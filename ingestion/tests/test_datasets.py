from pathlib import Path

import pytest
import yaml

from aml_ingestion import datasets

CONTRACTS = Path(__file__).resolve().parents[2] / "contracts" / "bronze"  # its parent is the folder of all contracts
LOADING = ["source_file", "run_id", "loaded_at", "ingest_date"]


def contract_columns(path):
    schema = yaml.safe_load((CONTRACTS / path).read_text())["schema"][0]
    return [(p["name"], p["physicalType"]) for p in schema["properties"]]


ALL = sorted(datasets.DATASETS.values(), key=lambda d: d.table)


def contract_of(dataset):
    return yaml.safe_load((CONTRACTS.parent / dataset.contract_file).read_text())["schema"][0]


@pytest.mark.parametrize("dataset", ALL, ids=lambda d: d.table)
def test_columns_equal_the_contract_in_name_and_order(dataset):
    contract = [p["name"] for p in contract_of(dataset)["properties"]]
    assert contract == [c.table for c in dataset.columns] + LOADING


@pytest.mark.parametrize("dataset", ALL, ids=lambda d: d.table)
def test_types_agree_with_the_contract(dataset):
    contract = {p["name"]: p["physicalType"] for p in contract_of(dataset)["properties"]}
    names = {"string": "string", "int": "int", "bigint": "bigint", "double": "double", "boolean": "boolean", "timestamp": "timestamp", "date": "date"}
    for c in dataset.columns:
        stored = c.stored_as or c.type
        simple = "timestamp" if "timestamp" in stored.simpleString() else stored.simpleString()
        assert names[contract[c.table]] == simple, f"{dataset.table}.{c.table}"


@pytest.mark.parametrize("dataset", ALL, ids=lambda d: d.table)
def test_every_dataset_knows_its_table_and_its_contract(dataset):
    assert dataset.table.count(".") == 2 and (CONTRACTS.parent / dataset.contract_file).is_file()
    assert dataset.source_system in ("IBM", "AMLGENTEX")


def test_the_static_datasets_are_not_partitioned_by_day_and_replace_by_variant_or_everything():
    accounts, patterns = datasets.get("amlgentex", "accounts"), datasets.get("ibm", "patterns")
    assert accounts.replace_where("2025-01-01", None) == "true"
    assert patterns.replace_where("2022-09-01", "HI-Small") == "variant = 'HI-Small'"
    assert datasets.get("ibm", "trans").replace_where("2022-09-01", "HI-Small") == "ingest_date = DATE'2022-09-01' AND variant = 'HI-Small'"


def test_all_ten_landing_datasets_are_mapped():
    assert {(d.source, d.name) for d in ALL} == {
        ("ibm", "trans"), ("amlgentex", "tx_log"), ("ibm", "accounts"), ("ibm", "patterns"), ("ibm", "entity_name_seed"),
        ("amlgentex", "accounts"), ("amlgentex", "alert_models"), ("amlgentex", "normal_models"), ("amlgentex", "customer_name_seed"), ("amlgentex", "run_config")}


def test_landing_path_and_partition_condition_of_a_variant_dataset():
    d = datasets.IBM_TRANS
    assert d.landing_path("2022-09-01", "HI-Small") == "s3a://aml-landing/ibm/trans/variant=HI-Small/business_date=2022-09-01"
    assert d.replace_where("2022-09-01", "HI-Small") == "ingest_date = DATE'2022-09-01' AND variant = 'HI-Small'"


def test_an_unknown_dataset_is_refused():
    with pytest.raises(ValueError, match="no landing to bronze mapping"):
        datasets.get("ibm", "nope")


def test_tx_log_has_no_date_column_and_no_variant_and_ignores_the_shard_column():
    d = datasets.TX_LOG
    assert d.date_column is None and not d.has_variant
    assert [c.file for c in d.ignored] == ["shard"]
    names = d.file_schema.fieldNames()
    assert "business_date" not in names and "shard" in names and "shard_id" in names
    assert d.landing_path("2025-01-01", None) == "s3a://aml-landing/amlgentex/tx_log/business_date=2025-01-01"
    assert d.replace_where("2025-01-01", None) == "ingest_date = DATE'2025-01-01'"
    assert d.table == "aml_amlgentex.bronze.tx_log"
    assert datasets.get("amlgentex", "tx_log") is d
