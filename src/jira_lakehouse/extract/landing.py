"""Writes raw Jira payloads into the Unity Catalog Volume as gzipped NDJSON.

Contract with the pipeline (`..pipelines.bronze` / `00_landing.py`):

  one JSON object per line, always with this envelope::

      {
        "_entity":       "issues",
        "_op":           "U" | "D",          # upsert or tombstone
        "_key":          "10042",            # natural PK as string
        "_parent_key":   "10042" | null,     # issue id for child entities
        "_seq":          1753840800123456,   # run-level monotonic sequence
        "_row_seq":      17,                 # tie-breaker inside a run
        "_extracted_at": "2026-07-30T02:00:00.123456+00:00",
        "_event_at":     "2026-08-06T07:48:49.976+0000" | null,
        "_run_id":       "918273645",
        "_payload":      { ... verbatim Jira object ... }
      }

`_extracted_at` is *our* clock - the instant `write` was called. `_event_at` is
**Jira's**, and only some rows have one: it is the instant Jira recorded the
event this row reports, carried across from the source record rather than
inferred. Today exactly one caller sets it, `extract.audit`, off the `created`
on the `ISSUE_DELETE` record a tombstone is written from - which matters because
a tombstone carries no payload, so without it the only date on the row is the
sweep's own wall clock, and a delete would be dated when we noticed rather than
when it happened.

Left `None` by every other caller, and deliberately not defaulted to
`_extracted_at`: silver distinguishes "Jira told us when" from "we guessed", and
collapsing the two here would take that choice away from it.

Files are written to `<volume>/_staging/...` and only then moved into
`<volume>/<entity>/ingest_date=.../`, so Auto Loader never sees a half-written
file. Auto Loader is also pinned to `*.jsonl.gz` as a second line of defence.
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import shutil
import time
import uuid
from datetime import UTC, datetime
from typing import Any

log = logging.getLogger(__name__)

MAX_RECORDS_PER_FILE = 20_000
MAX_BYTES_PER_FILE = 32 * 1024 * 1024


class LandingWriter:
    """One writer per run. Not thread-safe; call from a single thread."""

    def __init__(self, landing_root: str, run_id: str) -> None:
        self.root = landing_root.rstrip("/")
        self.run_id = run_id
        self.seq = int(time.time() * 1_000_000)
        self.staging = f"{self.root}/_staging/{run_id}_{uuid.uuid4().hex[:8]}"
        os.makedirs(self.staging, exist_ok=True)
        self._row_seq = 0
        self._buffers: dict[str, list[str]] = {}
        self._buffer_bytes: dict[str, int] = {}
        self.counts: dict[str, int] = {}

    # ---------------------------------------------------------------- public

    def write(
        self,
        entity: str,
        key: str | int,
        payload: dict[str, Any] | None,
        *,
        op: str = "U",
        parent_key: str | int | None = None,
        event_at: str | None = None,
    ) -> None:
        self._row_seq += 1
        record = {
            "_entity": entity,
            "_op": op,
            "_key": str(key),
            "_parent_key": None if parent_key is None else str(parent_key),
            "_seq": self.seq,
            "_row_seq": self._row_seq,
            "_extracted_at": datetime.now(UTC).isoformat(),
            "_event_at": event_at,
            "_run_id": self.run_id,
            "_payload": payload,
        }
        line = json.dumps(record, separators=(",", ":"), default=str)
        buf = self._buffers.setdefault(entity, [])
        buf.append(line)
        self._buffer_bytes[entity] = self._buffer_bytes.get(entity, 0) + len(line) + 1
        self.counts[entity] = self.counts.get(entity, 0) + 1

        if (
            len(buf) >= MAX_RECORDS_PER_FILE
            or self._buffer_bytes[entity] >= MAX_BYTES_PER_FILE
        ):
            self._flush_entity(entity)

    def tombstone(
        self,
        entity: str,
        key: str | int,
        *,
        parent_key: str | int | None = None,
        event_at: str | None = None,
    ) -> None:
        """A row saying this key is gone, and - where we know it - when.

        `event_at` is the source event's own timestamp, not ours. A tombstone
        carries no payload, so it is the only business time the row will ever
        have; without it silver has nothing but `_extracted_at` to close an
        interval with, and dates the delete from the sweep that found it.
        """
        self.write(entity, key, None, op="D", parent_key=parent_key, event_at=event_at)

    def flush(self) -> None:
        """Force every buffered record out into the entity directories.

        Buffers normally drain on size alone, so a caller that is about to
        record a check-point needs this: once it returns, the rows are in the
        volume, and a watermark written afterwards cannot claim more than has
        actually landed.
        """
        for entity in list(self._buffers):
            self._flush_entity(entity)

    def close(self) -> None:
        self.flush()
        shutil.rmtree(self.staging, ignore_errors=True)
        log.info("landed records: %s", dict(sorted(self.counts.items())))

    def __enter__(self) -> LandingWriter:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    # --------------------------------------------------------------- private

    def _flush_entity(self, entity: str) -> None:
        lines = self._buffers.get(entity) or []
        if not lines:
            return
        self._buffers[entity] = []
        self._buffer_bytes[entity] = 0

        ingest_date = datetime.now(UTC).strftime("%Y-%m-%d")
        target_dir = f"{self.root}/{entity}/ingest_date={ingest_date}"
        os.makedirs(target_dir, exist_ok=True)

        name = f"{self.run_id}_{uuid.uuid4().hex[:12]}.jsonl.gz"
        tmp_path = f"{self.staging}/{name}"
        with gzip.open(tmp_path, "wt", encoding="utf-8", compresslevel=5) as fh:
            fh.write("\n".join(lines))
            fh.write("\n")

        shutil.move(tmp_path, f"{target_dir}/{name}")
        log.info("flushed %s records to %s/%s", len(lines), target_dir, name)
