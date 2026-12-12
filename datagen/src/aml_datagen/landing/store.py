"""Landing store: S3/MinIO through boto3, or a local folder (tests, dry runs).
Keys come from environment variables (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY), never from the config file."""
from __future__ import annotations

import os
import shutil
from pathlib import Path
from typing import Protocol


class LandingUnavailable(RuntimeError):
    pass


class Store(Protocol):
    def exists(self, key: str) -> bool: ...
    def put_file(self, key: str, path: Path) -> None: ...
    def put_bytes(self, key: str, data: bytes) -> None: ...
    def get_bytes(self, key: str) -> bytes: ...
    def list_keys(self, prefix: str) -> list[str]: ...


class LocalStore:
    def __init__(self, root: Path):
        self.root = Path(root)

    def _p(self, key: str) -> Path:
        return self.root / key

    def exists(self, key: str) -> bool:
        return self._p(key).exists()

    def put_file(self, key: str, path: Path) -> None:
        dest = self._p(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(dest.name + ".tmp")
        shutil.copyfile(path, tmp)
        tmp.rename(dest)

    def put_bytes(self, key: str, data: bytes) -> None:
        dest = self._p(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)

    def get_bytes(self, key: str) -> bytes:
        return self._p(key).read_bytes()

    def list_keys(self, prefix: str) -> list[str]:
        base = self._p(prefix)
        if not base.exists():
            return []
        return sorted(str(p.relative_to(self.root)) for p in base.rglob("*") if p.is_file())


class S3Store:
    def __init__(self, endpoint: str, bucket: str, ca_bundle: str | None = None):
        import boto3
        from botocore.config import Config as BotoConfig

        for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
            if not os.environ.get(var):
                raise LandingUnavailable(f"environment variable {var} is not set (identity svc-pipeline)")
        self.bucket = bucket
        # ca_bundle: CA file for an HTTPS endpoint signed by a private CA (None = system CAs / AWS_CA_BUNDLE)
        verify = os.path.expanduser(ca_bundle) if ca_bundle else None
        self.client = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", verify=verify,
                                   config=BotoConfig(retries={"max_attempts": 2}, connect_timeout=5, read_timeout=60))
        try:
            self.client.head_bucket(Bucket=bucket)
        except Exception as exc:  # no endless retry: fail with a clear message
            raise LandingUnavailable(
                f"cannot reach MinIO at {endpoint} (bucket {bucket}): {exc}. Check that the cluster and ingress are up "
                "(or run `kubectl port-forward svc/minio 9000:9000 -n aml` and use http://localhost:9000), and for HTTPS "
                "that landing.ca_bundle points at the CA of the certificate.") from exc

    def exists(self, key: str) -> bool:
        from botocore.exceptions import ClientError
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as exc:
            if exc.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def put_file(self, key: str, path: Path) -> None:
        self.client.upload_file(str(path), self.bucket, key)

    def put_bytes(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data)

    def get_bytes(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def list_keys(self, prefix: str) -> list[str]:
        out: list[str] = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            out += [o["Key"] for o in page.get("Contents", [])]
        return sorted(out)


def open_store(landing_cfg: dict) -> Store:
    endpoint = str(landing_cfg["endpoint"])
    if endpoint.startswith("file://"):
        return LocalStore(Path(endpoint[len("file://"):]) / landing_cfg["bucket"])
    return S3Store(endpoint, landing_cfg["bucket"], landing_cfg.get("ca_bundle"))
