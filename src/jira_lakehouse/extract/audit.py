"""Audit log extraction: incremental, best-effort, landing layer only.

Two things set this feed apart from everything else the extractor pulls, and both
are the reason it is a module of its own rather than another `FullSpec`.

**1. It needs a permission the rest of the extractor does not.**
`/rest/api/3/auditing/record` requires the *Administer Jira* global permission.
Every other endpoint here is happy with Browse Projects, so a service account
scoped to "read the issues we care about" - which is the account we tell people to
use - is refused with a `403` here. That is the *expected* answer on a lot of
sites, not a misconfiguration, so this feed can never be allowed to fail a run:
it logs what happened, lands nothing, and the hourly issue ingestion carries on
untouched. `extract_audit_log` is where that guarantee lives.

**2. It stops at `raw_audit_log`.** There is no curated bronze table and no
silver view - see `RAW_ONLY_ENTITIES` in `jira_lakehouse.specs` for why. Records
are landed verbatim, keyed on the record id, and querying them means reading the
VARIANT payload::

    -- newest row per record; re-read windows land the same id more than once
    SELECT payload:created::timestamp AS created_at,
           payload:summary::string    AS summary,
           payload:objectItem.name::string,
           payload:authorAccountId::string
    FROM   (SELECT *, row_number() OVER (PARTITION BY _key ORDER BY _seq DESC) AS rn
            FROM   main.bronze.raw_audit_log)
    WHERE  rn = 1
    ORDER  BY created_at DESC;

Window semantics
----------------
The same closed, check-pointed windows as the issue family, for a different
reason. This feed is paginated by `offset`, and it answers **newest first** - new
records arrive at the head, so every row shifts one place down as the site is
used, which is precisely the movement an offset cursor cannot see. Bounding each
read at `run_start` freezes the result set: a window that ends in the past cannot
gain rows while we page it.

Retention, and why the first run does not go back to 1990
---------------------------------------------------------
Jira Cloud keeps audit records for a plan-dependent retention period measured in
months, not years, and discards what falls out of it. A backfill anchored the way
the issue backfill is - at the oldest issue, or at `initial_load_from` - would
plan dozens of windows over records Jira no longer has, and spend a request per
window proving each one empty. `audit_log_initial_days` (default 365) is the
floor instead, and it is a floor, not a target: whatever retention actually is on
your plan, the windows before it simply come back empty once.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

from .client import JiraClient, JiraError
from .incremental import plan_windows  # the shared window planner, tested there
from .landing import LandingWriter
from .settings import Settings
from .state import SyncState, floor_to_minute, parse_iso, window_start

log = logging.getLogger(__name__)

#: Landing entity, and the `jira_sync_state` key that check-points it. Deliberately
#: the same string: one feed, one watermark, nothing to keep in step.
ENTITY = "audit_log"

AUDIT_PATH = "/rest/api/3/auditing/record"

#: The endpoint's documented maximum page size.
PAGE_SIZE = 1000

#: Statuses that mean "this token cannot read the audit log" rather than "there
#: is nothing there". 403 is the ordinary answer for a token without *Administer
#: Jira*; 401 means the credentials were rejected outright; 404 covers sites and
#: plans that do not expose the endpoint at all. All three end the feed for the
#: whole run - there is no point asking the next window the same question.
UNAVAILABLE_STATUSES = (401, 403, 404)

#: Guard against an `offset` that never advances. One window is at most a few
#: hundred pages on any real site, so reaching this means the endpoint is
#: misbehaving and we should stop rather than loop.
MAX_PAGES_PER_WINDOW = 1000


class AuditLogUnavailable(RuntimeError):
    """The token may not read the audit log. Expected, not exceptional."""

    def __init__(self, status: int) -> None:
        super().__init__(f"{status} from {AUDIT_PATH}")
        self.status = status


def audit_timestamp(dt: datetime) -> str:
    """Render an instant the way this endpoint's `from` / `to` want it.

    Unlike a JQL date literal - which Jira evaluates in the *token owner's*
    timezone, and which is why `state.jql_timestamp` exists - these are real
    ISO-8601 timestamps carrying an offset. So UTC with an explicit `+0000` is
    unambiguous and needs no timezone lookup at all. Spelled the way Jira spells
    offsets in its own payloads, `+0000` rather than `Z`.
    """
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.000%z")


class AuditLogExtractor:
    def __init__(
        self, client: JiraClient, writer: LandingWriter, state: SyncState, cfg: Settings
    ) -> None:
        self.client = client
        self.writer = writer
        self.state = state
        self.cfg = cfg
        self.run_start = floor_to_minute(datetime.now(UTC))

    # ------------------------------------------------------------------- run

    def run(self) -> int:
        """Land every audit record in `[watermark - lookback, run_start]`.

        Returns the number of records landed. Raises `AuditLogUnavailable` if the
        token is refused - the caller turns that into a log line, because zero
        landed records and "we were not allowed to look" must not read the same.
        """
        wm = self.state.watermark(ENTITY)
        start = self._start(wm)
        windows = plan_windows(start, self.run_start, self.cfg.backfill_chunk_days)
        if not windows:
            log.info(
                "audit log: watermark %s is already at or past %s - nothing to do",
                wm, self.run_start,
            )
            return 0

        if len(windows) > 1:
            log.info(
                "audit log: %s windows of %s days covering %s to %s. Windows older "
                "than your plan's audit retention come back empty, once.",
                len(windows), self.cfg.backfill_chunk_days,
                start.date(), self.run_start.date(),
            )

        grand_total = 0
        for index, (w_start, w_end) in enumerate(windows, start=1):
            landed = self._extract_window(w_start, w_end, index, len(windows))
            grand_total += landed

            # Flush before check-pointing, exactly as the issue windows do: the
            # watermark must never claim a window whose rows are still buffered.
            self.writer.flush()
            self.state.advance(
                ENTITY,
                w_end,
                run_id=self.cfg.run_id,
                rows_landed=landed,
                notes=(
                    f"window={w_start.isoformat()}..{w_end.isoformat()} "
                    f"({index}/{len(windows)})"
                ),
            )

        log.info(
            "audit log: %s record(s) across %s window(s)", grand_total, len(windows)
        )
        return grand_total

    def _start(self, watermark: datetime | None) -> datetime:
        """Where this run begins reading.

        The floor is `run_start - audit_log_initial_days` rather than the start of
        the site's history - see the module docstring on retention. An explicit
        `initial_load_from` still wins when it is *later* than that: both are
        floors, and the later of two floors is the one that holds.
        """
        floor = self.run_start - timedelta(days=max(self.cfg.audit_log_initial_days, 1))
        explicit = parse_iso(self.cfg.initial_load_from)
        if explicit is not None and explicit > floor:
            floor = explicit
        return window_start(watermark, self.cfg.lookback, floor)

    # ---------------------------------------------------------------- windows

    def _extract_window(
        self, w_start: datetime, w_end: datetime, index: int, of: int
    ) -> int:
        landed = 0
        for record in self._records(w_start, w_end):
            key = record.get("id")
            if key is None:
                # Nothing downstream could key or de-duplicate the row, and the
                # landing table's `has_key` expectation would drop it anyway.
                continue
            self.writer.write(ENTITY, key, record)
            landed += 1
        if landed:
            log.info("audit log window %s/%s: %s record(s)", index, of, landed)
        return landed

    def _records(self, w_start: datetime, w_end: datetime) -> Iterator[dict[str, Any]]:
        """Page one closed window, both bounds inclusive.

        `offset` / `limit`, not the `startAt` / `maxResults` every other list
        endpoint here uses, which is why `client.paginate_offset` does not fit.
        """
        offset = 0
        for _ in range(MAX_PAGES_PER_WINDOW):
            status, body = self.client.request(
                "GET",
                AUDIT_PATH,
                params={
                    "offset": offset,
                    "limit": PAGE_SIZE,
                    "from": audit_timestamp(w_start),
                    "to": audit_timestamp(w_end),
                },
                allow_status=UNAVAILABLE_STATUSES,
            )
            if status in UNAVAILABLE_STATUSES:
                raise AuditLogUnavailable(status)
            if not isinstance(body, dict):
                return

            records = [r for r in body.get("records") or [] if isinstance(r, dict)]
            yield from records

            offset += len(records)
            total = body.get("total")
            # A short page is the last page; `total` closes the case where the
            # final page happens to be exactly full.
            if len(records) < PAGE_SIZE:
                return
            if isinstance(total, int) and offset >= total:
                return

        log.warning(
            "audit log: stopped after %s pages in the window ending %s - `offset` is "
            "not converging on `total`",
            MAX_PAGES_PER_WINDOW, w_end.isoformat(),
        )


def extract_audit_log(
    client: JiraClient, writer: LandingWriter, state: SyncState, cfg: Settings
) -> int:
    """Land the audit log, and never fail the run because of it.

    Best-effort is the contract, and it is deliberately wider than "tolerate a
    403". The audit log is a side feed that nothing else in the warehouse depends
    on, so *no* failure of it is worth losing an hour of issue ingestion over:

    * refused (401/403/404) - logged as a warning naming the permission to grant.
      This is the common case and is not a fault;
    * any other Jira error, or anything unforeseen - logged as an error, with the
      exception, and the run continues.

    Both cases return 0. The distinction is in the log, and it is the whole reason
    the two are caught separately: a warning that says "grant Administer Jira" is
    an answer, while a silent zero is a mystery.
    """
    # Auto Loader reads one directory per entity, and a directory that has never
    # received a file does not exist. This is the entity most likely to never
    # receive one - refused every run, or switched off below - so create it up
    # front and let the landing table be honestly empty instead of pointing at a
    # path that is not there.
    writer.ensure_entity_dir(ENTITY)

    if not cfg.audit_log:
        log.info("audit log: disabled by --audit-log=false, nothing extracted")
        return 0

    try:
        return AuditLogExtractor(client, writer, state, cfg).run()
    except AuditLogUnavailable as exc:
        log.warning(
            "audit log: %s - this token cannot read it, so no audit records were "
            "landed and `%s` stays as it was. The endpoint needs the *Administer "
            "Jira* global permission, which nothing else in this extractor does; "
            "grant it to the service account, or pass --audit-log=false to stop "
            "asking. Nothing else in this run is affected.",
            exc, ENTITY,
        )
    except JiraError as exc:
        log.error(
            "audit log: giving up on this run after %s. The rest of the run is "
            "unaffected; the watermark did not move, so the next run re-reads it.",
            exc,
        )
    except Exception:  # a side feed must not fail the issue ingest
        log.exception(
            "audit log: unexpected failure, skipping it for this run. The rest of "
            "the run is unaffected."
        )
    return 0


__all__ = [
    "ENTITY",
    "AuditLogExtractor",
    "AuditLogUnavailable",
    "audit_timestamp",
    "extract_audit_log",
]
