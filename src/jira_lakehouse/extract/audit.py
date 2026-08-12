"""The Jira audit log, and the issue deletes derived from it.

`GET /rest/api/3/auditing/record` is the closest thing Jira Cloud has to a delete
feed for issues. It records an `ISSUE_DELETE` entry naming the issue at the moment
somebody deleted it, which is *positive evidence* - the opposite of the 404 this
system used to reason from, where "deleted" and "you may no longer look" are the
same answer and cannot be told apart. So delete detection stops being an inference
and becomes a read.

That single change removes the whole reconciliation apparatus: no per-project
sweep, no per-project ratio guard, no quarantine holding candidates across runs,
no `delete_confirm_runs`. A permission change cannot produce an `ISSUE_DELETE`
record, so there is nothing left for those guards to protect against.

Three properties of the endpoint shape everything below.

**It needs `ADMINISTER` global permission.** Every other call this extractor makes
works with a plain Browse Projects token; this one does not. A `403` here is a
permission regression, never "there were no deletes", so it is deliberately *not*
in any `allow_status` - it raises and fails the run. That is also why the sweep
runs last (see `run_order` in `cli.extract`): issues, children and worklogs have
already landed and check-pointed by then, so a token that loses admin costs you
the delete signal and an alert, not the run's data.

**It caps at 1000 records per query and has no cursor.** `offset`/`limit` exist,
but a window holding more than 1000 records cannot be paged through - `total`
tells you they are there and the API will not hand them over. The fix is to make
the window smaller: every sweep is bounded by `from`/`to`, and any window whose
`total` exceeds the ceiling is bisected until each half fits. Costs one wasted
request per split, which is the cheapest possible way to be certain nothing was
silently left behind.

**Records expire.** Site audit log retention is configurable at 1, 3 or 6 months.
A delete that happened outside the retained window is not in the log and no query
will find it, so an ingestion outage longer than the retention period loses those
deletes permanently. There is no longer a sweep to catch them - see
[README §7](../../../README.md).

Resolving the issue
-------------------
`objectItem` carries the issue **key** (`UTS-3`), and every table downstream is
keyed on the numeric **id**, because keys move between projects and ids do not.
The documented `AssociatedItemBean` has an `id` too, but Jira does not populate it
for this event on every site, so both routes exist: use `objectItem.id` when it is
there, otherwise look the key up in the bronze issues table. An audit record we
cannot resolve to an id is counted and logged, never guessed at.

That lookup reads **bronze**, not silver, and deliberately: bronze is the layer
this extractor itself feeds, so the one Spark read in the whole extract task
depends on nothing but the landing tables. Bronze is append-only, though, so the
rows are not current by themselves - `_BY_KEY_COLUMNS` applies the same
newest-payload-wins rule `silver_issue_current` is merged with, so the key we
look up is the key the issue has now and a tombstoned issue is not offered.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from .client import JiraClient
from .incremental import plan_windows
from .landing import LandingWriter
from .settings import Settings
from .state import SyncState, floor_to_minute, window_start

log = logging.getLogger(__name__)

AUDIT_PATH = "/rest/api/3/auditing/record"

#: Landing entity, watermark key and - through `specs.INCREMENTAL_ENTITIES` -
#: the name of the raw table the pipeline builds from it.
ENTITY = "audit_records"

#: The API's own ceiling, in both roles it plays: the largest `limit` it honours,
#: and the point past which `offset` stops being able to reach records at all.
PAGE_LIMIT = 1000
MAX_RECORDS_PER_WINDOW = 1000

#: A window is never bisected below this. Reaching it would mean more than 1000
#: audit records inside one second, which is not a thing a Jira site does; the
#: floor exists so a malformed `total` cannot recurse forever.
MIN_WINDOW = timedelta(seconds=1)

#: `objectItem.typeName` for "somebody deleted this issue". Matched on the type
#: name rather than on `summary` ("Deleted Jira issue") or `category` ("issue")
#: because those two are display text: they are localised, and a site whose admin
#: language is not English would stop producing deletes entirely if we keyed on
#: them. `typeName` is the machine name and does not translate.
ISSUE_DELETE_TYPE = "ISSUE_DELETE"

#: `{issue_key: issue_id}` out of the bronze issues table, which is append-only:
#: one row per landed payload, oldest and newest alike. Ranking by `(_seq,
#: _row_seq)` descending and keeping the first is what turns that into "the issue
#: as it stands", so a key that was renamed by a project move resolves to the name
#: it has now, and an issue whose newest row is a tombstone is not offered at all.
#: Exactly `silver.sources.deletion_state`'s rule, spelled in SQL because the
#: extract task runs without the pipeline's Spark session helpers.
_BY_KEY_COLUMNS = (
    "_key AS issue_id",
    "try_variant_get(payload, '$.key', 'string') AS issue_key",
    "_op",
    "row_number() OVER (PARTITION BY _key ORDER BY _seq DESC, _row_seq DESC) AS _rn",
)

#: Newest row only, and only if it is a payload rather than a tombstone.
_BY_KEY_FILTER = "_rn = 1 AND (_op IS NULL OR _op <> 'D') AND issue_id IS NOT NULL"


class BronzeIssuesUnreadable(RuntimeError):
    """The bronze issues table could not be read.

    Deliberately distinct from "it is empty". An empty table means there is
    genuinely nothing an audit record could refer to; an unreadable one means we
    have no idea what has been landed, and "could not look" must never be reported
    as "nothing to delete". The table is absent on a genuine first run, and
    misnamed when the pipeline's `bronze_table_prefix`/`_suffix` and the extract
    task's `--bronze-table-prefix`/`--bronze-table-suffix` disagree.
    """


def audit_timestamp(dt: datetime) -> str:
    """Render an instant for the endpoint's `from` / `to` parameters.

    ISO-8601, with the offset spelled the way Jira spells it in its own payloads.
    Note what is deliberately absent: none of the machinery in
    `state.jql_timestamp`. These are ordinary query parameters rather than a JQL
    literal, so they are not reinterpreted in the token owner's timezone and they
    are not truncated to minute resolution - two of the three timezone traps in
    docs/jira-api-pitfalls.md simply do not apply on this endpoint.
    """
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.000%z")


class AuditExtractor:
    def __init__(
        self, client: JiraClient, writer: LandingWriter, state: SyncState, cfg: Settings
    ) -> None:
        self.client = client
        self.writer = writer
        self.state = state
        self.cfg = cfg
        self.run_start = floor_to_minute(datetime.now(UTC))
        self._issue_ids: dict[str, set[str]] | None = None
        self._cap_reported = False
        self.stats: dict[str, int] = {
            "windows": 0,
            "windows_split": 0,
            "records": 0,
            "issue_deletes": 0,
            "tombstoned": 0,
            "unresolved": 0,
            "ambiguous": 0,
        }

    # ------------------------------------------------------------------- run

    def run(self) -> dict[str, int]:
        wm = self.state.watermark(ENTITY)
        # No watermark means either a genuine first run - where bronze holds
        # nothing an audit record could delete - or a state table that was
        # cleared. The second is the one worth covering, so start a few weeks
        # back rather than at "now"; anything older than the site's audit
        # retention simply comes back empty.
        fallback = self.run_start - timedelta(days=self.cfg.audit_initial_days)
        start = window_start(wm, self.cfg.lookback, fallback)

        windows = plan_windows(start, self.run_start, self.cfg.audit_chunk_days)
        if not windows:
            log.info(
                "audit: watermark %s is already at or past %s - nothing to do",
                wm, self.run_start,
            )
            return self.stats

        for index, (w_start, w_end) in enumerate(windows, start=1):
            landed = self._sweep(w_start, w_end)
            log.info(
                "audit window %s/%s: %s record(s) between %s and %s",
                index, len(windows), landed, w_start, w_end,
            )

            # Flush before the check-point, for the same reason the issue
            # extractor does: a watermark must never claim a window whose rows
            # are still buffered in memory.
            self.writer.flush()
            self.state.advance(
                ENTITY,
                w_end,
                run_id=self.cfg.run_id,
                rows_landed=landed,
                notes=(
                    f"window={w_start.isoformat()}..{w_end.isoformat()} "
                    f"({index}/{len(windows)}) deletes={self.stats['tombstoned']}"
                ),
            )
            self.stats["windows"] += 1

        log.info("audit stats: %s", self.stats)
        return self.stats

    # ---------------------------------------------------------------- sweep

    def _sweep(self, w_start: datetime, w_end: datetime) -> int:
        """Land every audit record in [w_start, w_end]. Returns how many.

        Bisects rather than truncating when the window holds more than the API
        will hand over. The first page is fetched before we know `total`, so a
        split throws that page away and re-reads both halves - one wasted request
        per split, against the alternative of silently missing records.

        Each page is landed and its deletes applied before the next is requested,
        so nothing here grows with the size of the window. A first run reaching
        `audit_initial_days` back on a busy site is a lot of bisection and a lot
        of records; only one page of them is ever held.
        """
        records, total = self._page(w_start, w_end, offset=0)

        if (
            isinstance(total, int)
            and total > MAX_RECORDS_PER_WINDOW
            and (w_end - w_start) > MIN_WINDOW
        ):
            mid = w_start + (w_end - w_start) / 2
            log.info(
                "audit: %s records between %s and %s exceeds the %s ceiling - "
                "splitting the window at %s",
                total, w_start, w_end, MAX_RECORDS_PER_WINDOW, mid,
            )
            self.stats["windows_split"] += 1
            return self._sweep(w_start, mid) + self._sweep(mid, w_end)

        if isinstance(total, int) and total > MAX_RECORDS_PER_WINDOW:
            log.error(
                "audit: %s records inside %s - below the minimum window, so %s of "
                "them are unreachable through this endpoint",
                total, w_end - w_start, total - MAX_RECORDS_PER_WINDOW,
            )

        offset = 0
        # Page against `total` rather than against a short page. Asking for 1000
        # does not oblige Jira to send 1000, and a server-side cap below what we
        # requested is the one way this could quietly return a fraction of a
        # window that was never big enough to be split. Stopping at "the page was
        # short" would walk straight into it.
        while records:
            self._land(records)
            offset += len(records)
            if offset >= MAX_RECORDS_PER_WINDOW or (total is not None and offset >= total):
                break
            records, _ = self._page(w_start, w_end, offset=offset)
        return offset

    def _land(self, records: list[dict[str, Any]]) -> None:
        for record in records:
            self.writer.write(ENTITY, record.get("id"), record)
        self.stats["records"] += len(records)
        self._apply_deletes(records)

    def _page(
        self, w_start: datetime, w_end: datetime, *, offset: int
    ) -> tuple[list[dict[str, Any]], int | None]:
        """One request. No `allow_status`, deliberately - see the module docstring."""
        body = self.client.get(
            AUDIT_PATH,
            params={
                "from": audit_timestamp(w_start),
                "to": audit_timestamp(w_end),
                "offset": offset,
                "limit": PAGE_LIMIT,
            },
        )
        if not isinstance(body, dict):
            return [], None
        records = [r for r in (body.get("records") or []) if isinstance(r, dict)]
        total = body.get("total")
        return records, total if isinstance(total, int) else None

    # -------------------------------------------------------------- deletes

    def _apply_deletes(self, records: list[dict[str, Any]]) -> None:
        for record in records:
            item = record.get("objectItem") or {}
            if item.get("typeName") != ISSUE_DELETE_TYPE:
                continue
            self.stats["issue_deletes"] += 1

            issue_id = self._issue_id(item)
            if issue_id is None:
                continue

            if self.stats["tombstoned"] >= self.cfg.max_deletes_per_run:
                if not self._cap_reported:
                    log.error(
                        "audit: hit --max-deletes-per-run=%s; the remaining deletes "
                        "in this window are left for the next run",
                        self.cfg.max_deletes_per_run,
                    )
                    self._cap_reported = True
                return

            self.writer.tombstone("issues", issue_id)
            self.stats["tombstoned"] += 1

    def _issue_id(self, item: dict[str, Any]) -> str | None:
        """The numeric issue id an `ISSUE_DELETE` record refers to, if we can tell."""
        raw_id = item.get("id")
        if raw_id is not None and str(raw_id).strip():
            return str(raw_id).strip()

        issue_key = item.get("name")
        if not issue_key:
            log.warning("audit: ISSUE_DELETE record with neither an id nor a key: %s", item)
            self.stats["unresolved"] += 1
            return None

        candidates = self._by_key().get(str(issue_key)) or set()
        if not candidates:
            # The common, benign case, and the one worth reading the README on:
            # an issue created and deleted between two runs was never ingested,
            # so there is no row to delete and nothing to do. Also covers a
            # delete predating the ingestion, and an issue moved *and* deleted
            # between two runs - the newest payload we hold carries the key it
            # had before the move, the audit record names the key it died under.
            log.info(
                "audit: %s was deleted but is not in %s - nothing to tombstone",
                issue_key, self.cfg.issues_table,
            )
            self.stats["unresolved"] += 1
            return None
        if len(candidates) > 1:
            # Two ids under one key: an issue left the project and another later
            # took the key it vacated. Deleting the wrong one is worse than
            # deleting neither.
            log.error(
                "audit: %s maps to %s issue ids in %s (%s) - refusing to guess "
                "which one was deleted",
                issue_key, len(candidates), self.cfg.issues_table, sorted(candidates),
            )
            self.stats["ambiguous"] += 1
            return None
        return next(iter(candidates))

    def _by_key(self) -> dict[str, set[str]]:
        """`{issue_key: {issue_id, ...}}` from bronze, read once per run and cached.

        Lazy on purpose: a run with no deletes in its window - which is most runs
        - never touches Spark for this at all.
        """
        if self._issue_ids is not None:
            return self._issue_ids

        try:
            rows = (
                self.state.spark.table(self.cfg.issues_table)
                .selectExpr(*_BY_KEY_COLUMNS)
                .where(_BY_KEY_FILTER)
                .selectExpr("issue_key", "issue_id")
                .collect()
            )
        except Exception as exc:
            # A first run is the one time this is expected: the extractor has
            # never landed an issue, so the pipeline has never had anything to
            # publish. The watermark is what tells the two apart.
            if self.state.watermark("issues") is None:
                log.warning(
                    "cannot read %s, and there is no issues watermark either, so this "
                    "is a first run. No audit delete can refer to a row we hold.",
                    self.cfg.issues_table,
                )
                self._issue_ids = {}
                return self._issue_ids
            raise BronzeIssuesUnreadable(
                f"cannot read {self.cfg.issues_table}: {exc}. The extractor has landed "
                f"issues before, so this is not a first run and the table should exist. "
                f"The usual cause is a naming mismatch: the pipeline publishes with "
                f"jira.bronze_table_prefix/_suffix, and this task resolves "
                f"--bronze-table-prefix/--bronze-table-suffix to "
                f"{self.cfg.issues_table!r}. Delete detection is refusing to continue "
                f"rather than drop deletes it could not look up."
            ) from exc

        by_key: dict[str, set[str]] = {}
        for issue_key, issue_id in rows:
            if issue_key:
                by_key.setdefault(str(issue_key), set()).add(str(issue_id))
        self._issue_ids = by_key
        return by_key


def extract_audit(
    client: JiraClient, writer: LandingWriter, state: SyncState, cfg: Settings
) -> dict[str, int]:
    return AuditExtractor(client, writer, state, cfg).run()


__all__ = [
    "ENTITY",
    "ISSUE_DELETE_TYPE",
    "AuditExtractor",
    "BronzeIssuesUnreadable",
    "audit_timestamp",
    "extract_audit",
]
