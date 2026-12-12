import json

import boto3
import pytest
from moto import mock_aws

from aml_datagen.landing import manifest as mf
from aml_datagen.landing.store import LandingUnavailable, LocalStore, S3Store, open_store
from aml_datagen.landing.replay import drop_unit
from aml_datagen.landing.staging import Unit


@pytest.fixture()
def parquet_file(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    p = tmp_path / "part-00000.parquet"
    pq.write_table(pa.table({"a": [1, 2, 3]}), p)
    return p


def test_s3_store_unreachable_endpoint_stops_with_a_clear_message(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "x")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "y")
    with pytest.raises(LandingUnavailable, match="port-forward"):
        S3Store("http://127.0.0.1:9", "aml-landing")


def test_s3_store_requires_keys_from_the_environment(monkeypatch):
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    with pytest.raises(LandingUnavailable, match="AWS_ACCESS_KEY_ID"):
        S3Store("http://127.0.0.1:9", "aml-landing")


@mock_aws
def test_drop_to_s3_writes_files_then_manifest_and_is_immutable(parquet_file, monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "x")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "y")
    boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="aml-landing")
    store = S3Store(None, "aml-landing")
    unit = Unit("ibm", "trans", "daily", "HI-Small")
    first = drop_unit(store, unit, [(parquet_file, parquet_file.name)], "2022-09-01")
    assert first.status == "dropped"
    manifest = json.loads(store.get_bytes(f"{first.prefix}/_manifest.json"))
    assert manifest["variant"] == "HI-Small" and manifest["total_rows"] == 3
    assert manifest["files"][0]["sha256"] == mf.sha256_file(parquet_file)
    assert first.prefix == "ibm/trans/variant=HI-Small/business_date=2022-09-01"
    assert drop_unit(store, unit, [(parquet_file, parquet_file.name)], "2022-09-01").status == "skipped"
    again = drop_unit(store, unit, [(parquet_file, parquet_file.name)], "2022-09-01", redrop=True)
    assert again.status == "redropped" and "/drop_id=" in again.prefix


def test_open_store_supports_local_folders(tmp_path):
    s = open_store({"endpoint": f"file://{tmp_path}", "bucket": "b"})
    assert isinstance(s, LocalStore)


def test_s3_store_passes_the_ca_bundle_to_boto3(monkeypatch, tmp_path) -> None:
    # Arrange
    seen = {}

    class FakeClient:
        def head_bucket(self, Bucket):  # noqa: N803 - boto3 signature
            return {}

    def fake_client(*args, **kwargs):
        seen.update(kwargs)
        return FakeClient()

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s")
    monkeypatch.setattr("boto3.client", fake_client)
    ca = tmp_path / "ca.crt"

    # Act
    open_store({"endpoint": "https://minio.example.test", "bucket": "b", "ca_bundle": str(ca)})
    default = {}
    seen.clear()
    open_store({"endpoint": "https://minio.example.test", "bucket": "b"})
    default.update(seen)

    # Assert
    assert default["verify"] is None
    seen.clear()
    open_store({"endpoint": "https://minio.example.test", "bucket": "b", "ca_bundle": str(ca)})
    assert seen["verify"] == str(ca)
