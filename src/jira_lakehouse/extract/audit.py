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
runs last (see the order of calls in `cli.extract`): the issue family has already
landed and check-pointed by then, so a token that loses admin costs you the delete
signal and an alert, not the run's data.

**It caps at 1000 records per query and has no cursor.** `offset`/`limit` exist,
but a window holding more than 1000 records cannot be paged through, and the API
will not hand the rest over. The fix is to make the window smaller: every sweep
is bounded by `from`/`to`, and a window that fills the ceiling is bisected until
each half fits.

**Its `total` is a lie.** `from`/`to` filter the `records` correctly, but `total`
comes back as the record count for the *whole site*, ignoring the bounds entirely
(see docs/jira-api-pitfalls.md §20). On any real site that is permanently above
the ceiling, so a sweep that decided to bisect on `total` would bisect every
window all the way to `MIN_WINDOW` - tens of thousands of requests to collect a
handful of records - and then log a scary, wrong "records are unreachable" at
every leaf. The only trustworthy count is the number of records we were actually
handed, so that is what the split decision reads.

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

When the table is not there yet
------------------------------
That table is created by the **bronze pipeline**, which the job runs as the
`publish_bronze` task, *after* this one. (`publish_silver` follows it and creates
nothing this sweep reads.) So there is a window where the extract task is asked
to read a table nothing has created yet: a first deployment, and every rename of
`bronze_table_prefix`/`_suffix`, where the new name has never been published.

Failing the run there is a trap. `publish_bronze` depends on `extract`, so a
failed extract skips the very pipeline update that would have created the table,
and every subsequent run fails in the same place - the job cannot heal itself, and
no data moves at all until somebody runs the pipeline by hand.

So a **missing** table defers instead: the deletes in that window are left
unresolved, the audit watermark is *not* advanced past it, and the sweep stops.
Nothing is lost and nothing is guessed - the same window is swept again on the
next run, by which point `publish_bronze` has created the table. The principle the old
`BronzeIssuesUnreadable` protected is intact, because "could not look" is still
never recorded as "nothing to delete"; it is recorded as "not yet".

That is only for a table that does not *exist*. Any other failure to read one that
does still raises, because it is not something a later run is going to fix.

The deferral holds the watermark, so an audit window is re-swept for as long as
the table stays missing. That is safe indefinitely on paper and not in practice:
a site's audit retention is 1, 3 or 6 months, and records that expire before the
sweep gets to read them are gone. `deferred` in the run stats is the number to
alert on if it is still climbing tomorrow.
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

#: A window is never bisected below this. Reaching it means the endpoint handed
#: back a full 1000 records for a window one second wide, which takes a bulk
#: operation to produce; the floor is also what stops the recursion if a site
#: ever starts ignoring `from`/`to` outright.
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
#: The same newest-wins rule `silver_issue_current` is merged with, spelled in SQL
#: because the extract task runs without the pipeline's Spark session helpers.
_BY_KEY_COLUMNS = (
    "_key AS issue_id",
    "try_variant_get(payload, '$.key', 'string') AS issue_key",
    "_op",
    "row_number() OVER (PARTITION BY _key ORDER BY _seq DESC, _row_seq DESC) AS _rn",
)

#: Newest row only, and only if it is a payload rather than a tombstone.
_BY_KEY_FILTER = "_rn = 1 AND (_op IS NULL OR _op <> 'D') AND issue_id IS NOT NULL"


class BronzeIssuesUnreadable(RuntimeError):
    """The bronze issues table exists and could not be read anyway.

    Deliberately distinct from both "it is empty" and "it is not there yet". An
    empty table means there is genuinely nothing an audit record could refer to; a
    missing one is deferred to the next run (see the module docstring); this is
    everything else, where "could not look" must never be reported as "nothing to
    delete" and no later run is going to change the answer.
    """


#: Spark error conditions that mean *the table has not been created yet* rather
#: than *the read failed*. Matched on the text because the condition name is what
#: Spark puts in front of the message - `[TABLE_OR_VIEW_NOT_FOUND] ...` - and
#: reading it off the exception object needs `getCondition`/`getErrorClass`, which
#: is neither stable across PySpark versions nor present on every wrapper a
#: Databricks runtime may raise through.
_MISSING_TABLE = ("TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND", "CATALOG_NOT_FOUND")


def _is_missing_table(exc: Exception) -> bool:
    return any(condition in str(exc) for condition in _MISSING_TABLE)


def audit_timestamp(dt: datetime) -> str:
    """Render an instant for the endpoint's `from` / `to` parameters.

    ISO-8601, with the offset spelled the way Jira spells it in its own payloads.
    Note what is deliberately absent: none of the machinery in
    `state.jql_timestamp`. These are ordinary query parameters rather than a JQL
    literal, so they are not reinterpreted in the token owner's timezone and they
    are not truncated to minute resolution - two of the three timezone traps in
    docs/jira-api-pitfalls.md simply do not apply on this endpoint.

    Milliseconds are carried through rather than zeroed. Bisection produces
    sub-second bounds, and rendering them all as `.000` would collapse both
    halves onto the same query: the recursion would keep splitting while the
    request it sends stops changing. Anything finer than a millisecond is
    floored away, which widens `to` downwards into an overlap rather than a gap.
    """
    utc = dt.astimezone(UTC)
    return f"{utc:%Y-%m-%dT%H:%M:%S}.{utc.microsecond // 1000:03d}{utc:%z}"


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
        #: Set once the issues table turns out not to exist yet. From then on no
        #: delete can be resolved, so the run stops advancing the audit watermark
        #: and leaves the rest for a run that happens after `publish_bronze`.
        self._deferred = False
        self._cap_reported = False
        #: Issue ids already tombstoned this run. A single `ISSUE_DELETE` record
        #: reaches `_apply_deletes` more than once whenever a window is re-read -
        #: the halves of a split share their seam, and a split re-reads rows the
        #: ceiling page already landed. Writing the tombstone twice would be
        #: harmless, but counting it twice is not: it is what
        #: `--max-deletes-per-run` is measured against.
        self._tombstoned: set[str] = set()
        self.stats: dict[str, int] = {
            "windows": 0,
            "windows_split": 0,
            "windows_truncated": 0,
            "records": 0,
            "issue_deletes": 0,
            "tombstoned": 0,
            "unresolved": 0,
            "ambiguous": 0,
            #: Deletes left for the next run because the issues table did not
            #: exist yet. Not lost - the watermark is held back with them - but a
            #: number that is still non-zero a day later means the pipeline is not
            #: publishing and the clock on audit retention is running.
            "deferred": 0,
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

            # A window whose deletes could not be looked up must not be
            # check-pointed: holding the watermark where it is *is* the mechanism
            # that gets those deletes applied on a later run. Landed records stay
            # landed - they are keyed and idempotent, so the re-sweep costs
            # requests and nothing else.
            if self._deferred:
                log.error(
                    "audit: not check-pointing the window starting %s - %s delete(s) "
                    "in it could not be resolved because %s does not exist yet. The "
                    "watermark stays behind it and the next run sweeps it again; "
                    "%s window(s) of this run are not being read at all.",
                    w_start, self.stats["deferred"], self.cfg.issues_table,
                    len(windows) - index,
                )
                break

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

        Reads the window to the ceiling first and only then asks whether it was
        big enough to be hiding anything, because the count of records handed
        over is the one honest number here - `total` is site-wide (§20) and
        deciding on it bisects every window down to `MIN_WINDOW` forever.

        A window that came back short of the ceiling is complete by definition
        and costs nothing extra. One that filled it is bisected and both halves
        re-read, which re-lands the rows already collected; that duplication is
        the same one the seams produce, and `silver_audit_records` keeps the
        newest row per record id.

        Each page is landed and its deletes applied before the next is requested,
        so nothing here grows with the size of the window. A first run reaching
        `audit_initial_days` back on a busy site is a lot of records; only one
        page of them is ever held.
        """
        landed = self._page_through(w_start, w_end)
        if landed < MAX_RECORDS_PER_WINDOW:
            return landed

        if (w_end - w_start) > MIN_WINDOW:
            mid = w_start + (w_end - w_start) / 2
            log.info(
                "audit: %s records between %s and %s filled the %s ceiling - "
                "splitting the window at %s",
                landed, w_start, w_end, MAX_RECORDS_PER_WINDOW, mid,
            )
            self.stats["windows_split"] += 1
            return landed + self._sweep(w_start, mid) + self._sweep(mid, w_end)

        # A full ceiling page for a window this narrow. Either a bulk operation
        # really did write >1000 audit records inside one second, or the site has
        # stopped honouring `from`/`to`; both mean records exist that no query
        # can reach, so this is an alert rather than a note.
        self.stats["windows_truncated"] += 1
        log.error(
            "audit: %s records between %s and %s fill the %s ceiling and the "
            "window (%s) cannot be halved again - any record past the ceiling "
            "in it is unreachable through this endpoint",
            landed, w_start, w_end, MAX_RECORDS_PER_WINDOW, w_end - w_start,
        )
        return landed

    def _page_through(self, w_start: datetime, w_end: datetime) -> int:
        """Land the window page by page, up to the ceiling. Returns how many.

        Stops on an empty page rather than on a short one: asking for 1000 does
        not oblige Jira to send 1000, and a server-side cap below what we
        requested would otherwise look exactly like the end of the window.
        """
        offset = 0
        while offset < MAX_RECORDS_PER_WINDOW:
            records = self._page(w_start, w_end, offset=offset)
            if not records:
                break
            self._land(records)
            offset += len(records)
        return offset

    def _land(self, records: list[dict[str, Any]]) -> None:
        for record in records:
            self.writer.write(ENTITY, record.get("id"), record)
        self.stats["records"] += len(records)
        self._apply_deletes(records)

    def _page(
        self, w_start: datetime, w_end: datetime, *, offset: int
    ) -> list[dict[str, Any]]:
        """One request. No `allow_status`, deliberately - see the module docstring.

        The body's `total` is deliberately not returned: it counts the whole
        site's audit log whatever `from`/`to` say, so nothing may be decided on
        it.
        """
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
            return []
        return [r for r in (body.get("records") or []) if isinstance(r, dict)]

    # -------------------------------------------------------------- deletes

    def _apply_deletes(self, records: list[dict[str, Any]]) -> None:
        for record in records:
            item = record.get("objectItem") or {}
            if item.get("typeName") != ISSUE_DELETE_TYPE:
                continue
            self.stats["issue_deletes"] += 1

            issue_id = self._issue_id(item)
            if issue_id is None or issue_id in self._tombstoned:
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
            self._tombstoned.add(issue_id)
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

        by_key = self._by_key()
        if by_key is None:
            # The table has not been published yet. Counted, never guessed at, and
            # the watermark is held back so this record is read again next run.
            self.stats["deferred"] += 1
            return None

        candidates = by_key.get(str(issue_key)) or set()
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

    def _by_key(self) -> dict[str, set[str]] | None:
        """`{issue_key: {issue_id, ...}}` from bronze, read once per run and cached.

        `None` - distinct from an empty mapping - means the table does not exist
        yet, so no key can be resolved and the run defers rather than failing.

        Lazy on purpose: a run with no deletes in its window - which is most runs
        - never touches Spark for this at all, and never notices that the table is
        missing either.
        """
        if self._issue_ids is not None:
            return self._issue_ids
        if self._deferred:
            return None

        try:
            rows = (
                self.state.spark.table(self.cfg.issues_table)
                .selectExpr(*_BY_KEY_COLUMNS)
                .where(_BY_KEY_FILTER)
                .selectExpr("issue_key", "issue_id")
                .collect()
            )
        except Exception as exc:
            if not _is_missing_table(exc):
                raise BronzeIssuesUnreadable(
                    f"cannot read {self.cfg.issues_table}: {exc}. The table exists, so "
                    f"this is not the pipeline lagging behind the extract task, and no "
                    f"later run is going to resolve it. Delete detection is refusing to "
                    f"continue rather than drop deletes it could not look up."
                ) from exc

            self._deferred = True
            log.error(
                "audit: %s does not exist yet, so no ISSUE_DELETE in this run can be "
                "resolved to an issue id (%s). That table is created by the *bronze "
                "pipeline*, which the job runs as the publish_bronze task after this "
                "one, so it is expected on a first deployment "
                "and after a bronze_table_prefix/_suffix rename - run the pipeline once "
                "and the next run resolves them. If it persists, the two sides disagree "
                "on the name: the pipeline publishes with jira.bronze_table_prefix/"
                "_suffix and this task resolves --bronze-table-prefix/"
                "--bronze-table-suffix to that name. Deletes are deferred, not dropped: "
                "the audit watermark stays where it is until they can be looked up.",
                self.cfg.issues_table, exc,
            )
            return None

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
