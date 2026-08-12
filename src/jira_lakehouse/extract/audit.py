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

**It pages by offset, and nothing it reports about paging can be trusted.**
`offset`/`limit` work - a bounded window pages to exhaustion the way any offset
API does - but the `total` alongside them is the record count for the *whole
site*, ignoring `from`/`to` entirely (docs/jira-api-pitfalls.md §23). So there is
exactly one honest stopping condition, and it is an **empty page**. Not `total`,
which is a constant. Not a short page either: asking for 1000 does not oblige
Jira to send 1000, and a server-side cap below the limit is indistinguishable
from the end of the window until you ask for the next page and get nothing.

This code used to believe the endpoint would not serve past offset 1000, and
bisected any window whose `total` exceeded it. Both halves of that were wrong -
`total` is never about the window, so every window bisected to the one-second
floor, tens of thousands of requests to collect a handful of records - and the
premise was never true either: offset pages straight past 1000 on a live site.
The bisection is gone; a window is now just paged.

What remains is the failure that a cap *would* have looked like: a page that
comes back full of records we have already seen, which is what a clamped offset
does. That is detected on the record ids rather than assumed from a number, and
it raises rather than truncating quietly - the same shape as the repeated-cursor
guard in `client.paginate_token`.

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
That table is created by the **pipeline**, and the pipeline is the `publish` task,
which runs *after* this one. So there is a window where the extract task is asked
to read a table nothing has created yet: a first deployment, and every rename of
`bronze_table_prefix`/`_suffix`, where the new name has never been published.

Failing the run there is a trap. `publish` depends on `extract`, so a failed
extract skips the very pipeline update that would have created the table, and
every subsequent run fails in the same place - the job cannot heal itself, and no
data moves at all until somebody runs the pipeline by hand.

So a **missing** table defers instead: the deletes in that window are left
unresolved, the audit watermark is *not* advanced past it, and the sweep stops.
Nothing is lost and nothing is guessed - the same window is swept again on the
next run, by which point `publish` has created the table. The principle the old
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

#: The largest `limit` the endpoint honours. Not a ceiling on the window: offset
#: pages past it, so this only decides how many requests a window costs.
PAGE_LIMIT = 1000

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


class AuditPagingStalled(RuntimeError):
    """A page came back holding nothing that had not already arrived.

    Offset paging is only sound while the offset advances. A window that keeps
    handing back records we have, forever, is a server-side clamp or a wrapped
    cursor, and continuing would either loop or quietly stop short of the end of
    the window. Neither may be reported as "that was the whole window", so this
    fails the run: the audit watermark then stays where it is and the window is
    re-read once somebody has looked.
    """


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

    Milliseconds are carried through rather than zeroed. Jira's own records are
    stamped to the millisecond, so zeroing a bound moves it - by up to a second,
    silently, in whichever direction the bound happens to be. Windows are day-
    sized and minute-aligned today, so it never comes up; it is one line, and it
    stops being true the moment anything hands this a finer bound. Anything below
    a millisecond floors away, which widens `to` into an overlap, never a gap.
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
        #: and leaves the rest for a run that happens after `publish`.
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
            "pages": 0,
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

        if self.cfg.audit_from_days:
            # An explicit re-read, ignoring the watermark rather than deleting it.
            # Re-reading is free of consequence - records are keyed by id and
            # `silver_audit_records` keeps the newest row per key - and the
            # watermark still advances per window, so a run that is killed
            # resumes rather than starting the whole span again.
            start = self.run_start - timedelta(days=self.cfg.audit_from_days)
            log.info(
                "audit: --audit-from-days=%s overrides the watermark (%s) - "
                "re-reading from %s",
                self.cfg.audit_from_days, wm, start,
            )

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

        Offset paging, stopping on an **empty** page. Not on `total`, which
        counts the whole site; and not on a short page, because asking for 1000
        does not oblige Jira to send 1000 and a server-side cap below the limit
        looks exactly like the end of the window until the next page comes back
        with nothing in it. One extra request per window buys that distinction.

        The record ids of the window are held while it is being read, which is
        the one thing here that grows with the window: it is what tells a page
        that advanced from a page that was served again, and there is no number
        in the response that can be asked instead. Each page is landed and its
        deletes applied before the next is requested, so the payloads themselves
        are never accumulated.
        """
        seen: set[str] = set()
        offset = 0
        while True:
            records = self._page(w_start, w_end, offset=offset)
            if not records:
                return offset

            ids = {str(record.get("id")) for record in records}
            if ids <= seen:
                raise AuditPagingStalled(
                    f"offset {offset} in {w_start.isoformat()}..{w_end.isoformat()} "
                    f"returned {len(records)} record(s), none of them new. The offset "
                    f"has stopped advancing - a server-side clamp, or a page served "
                    f"twice - so the rest of this window cannot be reached by paging "
                    f"and must not be reported as the end of it. The watermark stays "
                    f"where it is; narrow --audit-chunk-days so each window needs "
                    f"fewer pages, and the next run re-reads this one."
                )

            seen |= ids
            self._land(records)
            offset += len(records)
            self.stats["pages"] += 1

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
                "resolved to an issue id (%s). That table is created by the *pipeline*, "
                "which runs after this task, so it is expected on a first deployment "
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
    "AuditPagingStalled",
    "BronzeIssuesUnreadable",
    "audit_timestamp",
    "extract_audit",
]
