"""The long-term copy of the console's records in the bucket aml-audit (doc 06 s8.2: 5 years; doc 14 s8).

Every hour the console writes what is new since its last copy, one gzip JSON Lines object per stream and batch:

  <prefix>/versions/YYYY/MM/DD/versions-<first>-<last>.jsonl.gz     the policy versions (content included)
  <prefix>/events/...                                               apply, rollback, sync and review events
  <prefix>/decisions/...                                            OPA's decisions (decision_log, by seq)

The bucket has object lock with a default retention of 5 years in GOVERNANCE mode (deploy/values/minio/values.yaml): an
object cannot be changed or deleted before then, except by someone allowed to bypass it (root). The console's MinIO user
`access-console` may only put objects under its prefix: it cannot read, list or delete them. Each object written is recorded
in audit_export (append-only) with its rows and SHA-256, and decision_log drops a decision after 90 days only once it is in
the archive, and once anything was archived that rule holds even if the copy is turned off later (store.py). If an object is
written but not recorded (the console stops in between), the next run writes those rows again, possibly in a larger object
or under another day: nothing is lost, and a reader de-duplicates by the key (seq, id, version) of each line.

Before it writes, the console checks that the bucket's default retention is in place (GOVERNANCE or COMPLIANCE, at least
MIN_YEARS): it never writes an object that would not be locked.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import logging
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Protocol
from urllib.parse import urlsplit

log = logging.getLogger("aml_access_console")
STREAMS = ("versions", "events", "decisions")
BATCH = 5000           # rows per object at most (about 1 MB of JSON before gzip: small next to the pod's memory)
MIN_YEARS = 5          # doc 06 s8.2
FIRST_DELAY = 60       # seconds after the start: the tables exist by then


class ArchiveWriter(Protocol):
    def put(self, path: str, body: bytes) -> None: ...

    def check_lock(self) -> None: ...


class NotConfigured(Exception):
    """The MinIO user has no key yet: nothing is written."""


class NotLocked(Exception):
    """The bucket has no default retention of at least MIN_YEARS: nothing is written."""


class MinioWriter:
    """Puts objects into the bucket with the console's own MinIO user (PutObject on its prefix only). The client is made at
    the first copy: a missing secret then fails that copy (counted, alerted) instead of stopping the console."""

    def __init__(self, url: str, bucket: str, access_key: str, secret_key: str, answer_within: float | None = None) -> None:
        """`answer_within`: seconds for each answer and one more try, for a page that somebody waits for. The client's own are 5 minutes and 5 tries."""
        self.url, self.bucket, self._keys, self._client = urlsplit(url), bucket, (access_key, secret_key), None
        self._answer_within = answer_within

    @property
    def client(self):
        if self._client is None:
            from minio import Minio  # imported here so that the unit tests do not need it

            access_key, secret_key = self._keys
            if not access_key or not secret_key:
                raise NotConfigured("no key for the MinIO user (key access-console of Secret minio-users)")
            # The region is given, so the client never asks for the bucket's location (the user may not).
            self._client = Minio(self.url.netloc, access_key=access_key, secret_key=secret_key,
                                 secure=self.url.scheme == "https", region="us-east-1", http_client=self._quick())
        return self._client

    def _quick(self):
        if self._answer_within is None:
            return None
        import urllib3

        return urllib3.PoolManager(timeout=urllib3.Timeout(connect=3, read=self._answer_within), retries=urllib3.Retry(total=1, backoff_factor=0.2), maxsize=2)

    def put(self, path: str, body: bytes) -> None:
        self.client.put_object(self.bucket, path, io.BytesIO(body), len(body), content_type="application/gzip")

    def check_lock(self) -> None:
        """The bucket's default retention (the user may read it, nothing else of the bucket)."""
        from minio.objectlockconfig import DAYS, YEARS

        config = self.client.get_object_lock_config(self.bucket)
        duration = int(config.duration or 0)
        years = duration if config.duration_unit == YEARS else duration / 365 if config.duration_unit == DAYS else 0
        if config.mode not in ("GOVERNANCE", "COMPLIANCE") or years < MIN_YEARS:
            raise NotLocked(f"aml-audit has no default retention of {MIN_YEARS} years "
                            f"({config.mode}, {config.duration} {config.duration_unit})")


@dataclass
class ExportStatus:
    # From the start of the process: the alert then waits its 3 hours for a first copy instead of firing at once.
    last_success: float = field(default_factory=time.time)
    errors_total: int = 0
    last_error: str = ""
    rows: Counter = field(default_factory=Counter)
    objects: Counter = field(default_factory=Counter)


def encode(rows: list[dict]) -> bytes:
    """JSON Lines, gzip with no time in its header: the same rows always give the same bytes (and hash)."""
    text = "".join(json.dumps(row, sort_keys=True, default=str, separators=(",", ":")) + "\n" for row in rows)
    return gzip.compress(text.encode(), mtime=0)


class Exporter:
    def __init__(self, store, writer: ArchiveWriter, prefix: str = "access-console", status: ExportStatus | None = None,
                 batch: int = BATCH) -> None:
        self.store, self.writer, self.prefix, self.batch = store, writer, prefix.strip("/"), batch
        self.status = status or ExportStatus()

    def run_once(self, now: datetime | None = None) -> int:
        """Copy every new row of every stream; returns how many. A stream that fails does not stop the others; its first
        error is raised at the end (nothing is skipped: the next run starts from what was recorded)."""
        now = now or datetime.now(timezone.utc)
        self.writer.check_lock()
        copied, failed = 0, None
        for stream in STREAMS:
            try:
                copied += self._stream(stream, now)
            except Exception as error:  # noqa: BLE001 - the other streams still go; the first error is raised after
                log.exception("aml-audit: the copy of %s failed", stream)
                failed = failed or error
        if failed is not None:
            raise failed
        self.status.last_success = time.time()
        return copied

    def _stream(self, stream: str, now: datetime) -> int:
        copied = 0
        while True:
            rows = self.store.rows_after(stream, self.store.exported_up_to(stream), self.batch)
            if not rows:
                return copied
            first, last = rows[0][0], rows[-1][0]
            body = encode([row for _, row in rows])
            path = f"{self.prefix}/{stream}/{now:%Y/%m/%d}/{stream}-{first:012d}-{last:012d}.jsonl.gz"
            self.writer.put(path, body)
            self.store.record_export(stream, first, last, len(rows), path, hashlib.sha256(body).hexdigest())
            self.status.rows[stream] += len(rows)
            self.status.objects[stream] += 1
            copied += len(rows)
            log.info("aml-audit: %s rows of %s written to %s", len(rows), stream, path)
            if len(rows) < self.batch:
                return copied

    def run(self, stop: threading.Event, every: float) -> None:
        stop.wait(FIRST_DELAY)
        while not stop.is_set():
            try:
                self.run_once()
            except Exception as error:  # noqa: BLE001 - MinIO or Postgres down: the next run copies the same rows
                self.status.errors_total += 1
                self.status.last_error = type(error).__name__
                log.exception("aml-audit: the copy failed; trying again in %ss", every)
            stop.wait(every)
