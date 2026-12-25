"""End-to-end check of the copy to aml-audit (doc 14 s8, doc 06 s8.2) with a real MinIO, the image and the policy of the chart.

  1. MinIO (deploy/values/minio/values.yaml: its image) with the bucket aml-audit as the chart makes it: object lock, and the
     default retention of the chart's customCommands (GOVERNANCE, 5 years)
  2. the user access-console with its policy read from the same values file
  3. the console's exporter writes its three streams with that user
  4. that user cannot read, list or delete what it wrote, nor write elsewhere; every object is locked in GOVERNANCE for about
     5 years; root cannot delete a locked version without bypassing governance, and can with it (GOVERNANCE, not COMPLIANCE)
  5. the chart's customCommands that remove a retired user (access-sync) remove it and its policy, and run again harmlessly

Needs docker and the console installed (uv run --package aml-access-console). Run from the repo root:
python access-console/e2e/audit_e2e.py
"""

from __future__ import annotations

import json
import re
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml
from minio import Minio
from minio.commonconfig import GOVERNANCE
from minio.error import S3Error
from minio.minioadmin import MinioAdmin
from minio.credentials import StaticProvider
from minio.objectlockconfig import YEARS, ObjectLockConfig

from aml_access_console import audit_export

REPO = Path(__file__).resolve().parents[2]
VALUES = REPO / "deploy" / "values" / "minio" / "values.yaml"
PORT = 19000
BUCKET, USER = "aml-audit", "access-console"


def chart_values() -> dict:
    return yaml.safe_load(VALUES.read_text())


def policy_json(values: dict, name: str) -> dict:
    """The policy as the chart renders it (templates/_helper_policy.tpl of minio/minio 5.4.0)."""
    entry = next(p for p in values["policies"] if p["name"] == name)
    return {"Version": "2012-10-17", "Statement": [
        {"Effect": s.get("effect", "Allow"), "Action": s["actions"], "Resource": s["resources"]} for s in entry["statements"]]}


def default_retention(values: dict) -> tuple[str, int]:
    """The bucket rule of the chart's customCommands: `retention set --default governance 5y myminio/aml-audit`."""
    for c in values["customCommands"]:
        found = re.fullmatch(r"retention set --default (governance|compliance) (\d+)y myminio/aml-audit", c["command"])
        if found:
            return found.group(1).upper(), int(found.group(2))
    raise SystemExit("no default retention for aml-audit in the chart's customCommands")


class Store:
    """The three streams, as Postgres gives them (keys that only grow)."""

    def __init__(self) -> None:
        self.rows = {"versions": [(1, {"version": 1, "created_by": "seed"})],
                     "events": [(1, {"id": 1, "kind": "apply"}), (2, {"id": 2, "kind": "review"})],
                     "decisions": [(n, {"decision_id": f"d-{n}", "allowed": n % 2 == 0}) for n in range(1, 6)]}
        self.exports: list[tuple] = []

    def exported_up_to(self, stream: str) -> int:
        return max((e[2] for e in self.exports if e[0] == stream), default=0)

    def rows_after(self, stream: str, after: int, limit: int):
        return [r for r in self.rows[stream] if r[0] > after][:limit]

    def record_export(self, stream, first, last, rows, path, sha256) -> None:
        self.exports.append((stream, first, last, rows, path, sha256))


def removal_commands(values: dict) -> list[str]:
    """The customCommands that take away a retired user and its policy, as the chart's job runs them."""
    return [c["command"] for c in values["customCommands"] if c["command"].startswith(("admin user remove", "admin policy remove"))]


def run_mc(command: str, root_user: str, root_password: str) -> None:
    """One customCommand in the MinIO container, as the chart's job runs it (runCommand ... || true): mc of the same image."""
    subprocess.run(["docker", "exec", "-e", f"MC_HOST_myminio=http://{root_user}:{root_password}@127.0.0.1:9000",
                    "minio-audit-e2e", "sh", "-c", f"mc {command}"], check=True, capture_output=True)


def denied(action) -> bool:
    try:
        action()
    except S3Error as error:
        return error.code in ("AccessDenied", "ObjectLocked", "InvalidRequest")
    return False


def main() -> int:
    values = chart_values()
    image = f"{values['image']['repository']}:{values['image']['tag']}"
    mode, years = default_retention(values)
    root_user, root_password, user_secret = "e2e-root", secrets.token_hex(16), secrets.token_hex(16)
    subprocess.run(["docker", "rm", "-f", "minio-audit-e2e"], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--name", "minio-audit-e2e", "-p", f"127.0.0.1:{PORT}:9000",
                    "-e", f"MINIO_ROOT_USER={root_user}", "-e", f"MINIO_ROOT_PASSWORD={root_password}",
                    image, "server", "/data"], check=True, capture_output=True)
    failures: list[str] = []
    try:
        for _ in range(60):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{PORT}/minio/health/ready", timeout=2)
                break
            except OSError:
                time.sleep(1)
        root = Minio(f"127.0.0.1:{PORT}", access_key=root_user, secret_key=root_password, secure=False, region="us-east-1")
        root.make_bucket(BUCKET, object_lock=True)
        admin = MinioAdmin(endpoint=f"127.0.0.1:{PORT}", credentials=StaticProvider(root_user, root_password),
                           secure=False)
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as policy_file:
            json.dump(policy_json(values, USER), policy_file)
        admin.policy_add(USER, policy_file.name)
        admin.user_add(USER, user_secret)
        admin.attach_policy([USER], user=USER)

        store = Store()
        writer = audit_export.MinioWriter(f"http://127.0.0.1:{PORT}", BUCKET, USER, user_secret)
        try:  # the user and its policy exist, but the bucket's default retention is not set yet: nothing may be written
            audit_export.Exporter(store, writer).run_once()
            failures.append("the exporter wrote to a bucket without a default retention")
        except audit_export.NotLocked:
            pass
        root.set_object_lock_config(BUCKET, ObjectLockConfig(mode, years, YEARS))
        copied = audit_export.Exporter(store, writer).run_once()
        if copied != 8 or len(store.exports) != 3:
            failures.append(f"the exporter copied {copied} rows in {len(store.exports)} objects, expected 8 in 3")
        path = store.exports[-1][4]
        client = writer.client
        checks = {
            "read what it wrote": lambda: client.get_object(BUCKET, path),
            "list the bucket": lambda: list(client.list_objects(BUCKET, recursive=True)),
            "delete what it wrote": lambda: client.remove_object(BUCKET, path),
            "write outside its prefix": lambda: writer.client.put_object(BUCKET, "other/x", __import__("io").BytesIO(b"x"), 1),
            "change the bucket's lock": lambda: client.set_object_lock_config(BUCKET, ObjectLockConfig(GOVERNANCE, 1, YEARS)),
        }
        for what, action in checks.items():
            if not denied(action):
                failures.append(f"access-console could {what}")
        stat = root.stat_object(BUCKET, path)
        retention = root.get_object_retention(BUCKET, path, version_id=stat.version_id)
        floor = datetime.now(timezone.utc) + timedelta(days=365 * years - 2)
        if retention.mode != mode or retention.retain_until_date < floor:
            failures.append(f"object retention is {retention.mode} until {retention.retain_until_date}, "
                            f"expected {mode} {years}y")
        if not denied(lambda: root.remove_object(BUCKET, path, version_id=stat.version_id)):
            failures.append("root deleted a locked version without bypassing governance")
        bypass = root._execute("DELETE", BUCKET, path, query_params={"versionId": stat.version_id},  # noqa: SLF001
                               headers={"x-amz-bypass-governance-retention": "true"})
        if bypass.status != 204:
            failures.append(f"root could not delete with the governance bypass: {bypass.status}")
        retired = removal_commands(values)
        if len(retired) != 2:
            failures.append(f"the chart's customCommands should remove the user access-sync and its policy: {retired}")
        if retired:
            admin.policy_add("access-sync", policy={"Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Action": ["admin:CreatePolicy", "admin:AttachUserOrGroupPolicy"]}]})   # as it was
            admin.user_add("access-sync", secrets.token_hex(16))
            admin.attach_policy(["access-sync"], user="access-sync")
            if "access-sync" not in json.loads(admin.user_list()):
                failures.append("the e2e could not make the user access-sync to remove")
            for _ in range(2):                         # the job runs at every sync: the second time there is nothing left
                for command in retired:
                    run_mc(command, root_user, root_password)
            if "access-sync" in json.loads(admin.user_list()) or "access-sync" in json.loads(admin.policy_list()):
                failures.append("the chart's customCommands did not remove the user access-sync and its policy")
            print(f"retired user: {len(retired)} customCommands removed access-sync and its policy, and ran again cleanly")
        print(f"aml-audit: {copied} rows in {len(store.exports)} objects; {mode} until {retention.retain_until_date:%Y-%m-%d};"
              f" the writer is refused {len(checks)} other actions; root deletes only with the bypass")
    finally:
        subprocess.run(["docker", "rm", "-f", "minio-audit-e2e"], capture_output=True)

    if failures:
        print("FAILED:\n  " + "\n  ".join(failures))
        return 1
    print("OK: the console writes aml-audit with its own user, which can do nothing else; every object is locked")
    return 0


if __name__ == "__main__":
    sys.exit(main())
