"""Incremental extraction for the issue family.

Window semantics
----------------
Work is done in **bounded, checkpointed windows**::

    updated >= <window start>  AND  updated <= <window end>
    ORDER BY created ASC

The watermark advances after *each* window, not at the end of the run. A run works
through every window it plans - there is no wall-clock budget that stops it early
- but the per-window check-point is what makes a from-the-beginning backfill
survivable. A first run against a decade of history is hundreds of windows, and if
the job's own `timeout_seconds` kills it partway through, the next scheduled run
resumes from the last completed window instead of restarting from scratch. Landed
rows are flushed before the watermark moves, so a check-point never claims more
than is durably in the volume.

In steady state the whole span is a couple of hours, so it collapses to a single
window and behaves exactly like a plain incremental sync.

Why the JQL looks the way it does:

* **Closed upper bound.** Without it, issues updated while we page keep entering
  the result set and the cursor can skip rows. It also gives an unambiguous value
  to checkpoint instead of "the largest `updated` I happened to see".
* **`ORDER BY created ASC`.** `created` is immutable, so the sort key cannot move
  underneath the cursor mid-scan. `updated` can, and it is the column we filter on.
* **Windows overlap at the seam** (both bounds inclusive), and each run re-reads a
  `lookback` overlap. Jira's search index is eventually consistent, so an issue
  saved at 09:59 may not be searchable at 10:00. Re-reads are free because
  everything downstream is keyed and idempotent.

What one issue lands
--------------------
`fields=*all`, so the issue row carries the whole Jira object in a single payload:
the system fields, every custom field, and the collections Jira embeds in it. Two
of those collections are landed as child entities of their own, because they are
the ones worth having at their own grain rather than as an array inside a
payload - `issue_links` and `issue_watchers`. Everything else about an issue is
reachable from the issue payload itself, which is why nothing else is shredded
out of it.

Watchers are the one child that costs a request. A search response carries the
watch *count* and not the list, so the list is fetched per issue - and only for
the issues that report a count above zero.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

from .client import JiraClient
from .landing import LandingWriter
from .settings import Settings
from .state import SyncState, floor_to_minute, jql_timestamp, window_start

log = logging.getLogger(__name__)

ISSUE_FIELDS = ["*all"]
DEFAULT_BACKFILL_FROM = datetime(1990, 1, 1, tzinfo=UTC)

#: State key. One watermarked feed here - the issue search - with its children
#: riding along inside it, so there is nothing else to resume independently.
S_ISSUES = "issues"


def _iso(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    # A bare date like "2020-01-01" is naive; treat it as UTC rather than
    # inheriting whatever timezone the container happens to have.
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(UTC)


def plan_windows(
    start: datetime, end: datetime, chunk_days: int
) -> list[tuple[datetime, datetime]]:
    """Split [start, end] into bounded windows.

    Pure function, so the backfill plan is testable without Jira or Spark.
    Bounds are inclusive on both sides, so consecutive windows overlap at the
    seam. That duplicates the occasional row, which is harmless, and guarantees
    no gap - which would not be.
    """
    if start >= end:
        return []
    chunk = timedelta(days=max(chunk_days, 1))
    windows: list[tuple[datetime, datetime]] = []
    cursor = start
    while cursor < end:
        stop = min(cursor + chunk, end)
        windows.append((cursor, stop))
        cursor = stop
    return windows


class IncrementalExtractor:
    def __init__(
        self, client: JiraClient, writer: LandingWriter, state: SyncState, cfg: Settings
    ) -> None:
        self.client = client
        self.writer = writer
        self.state = state
        self.cfg = cfg
        self.tz = client.account_timezone
        self.run_start = floor_to_minute(datetime.now(UTC))

    # ------------------------------------------------------------------- run

    def run(self) -> None:
        self.extract_issues()

    # ---------------------------------------------------------------- issues

    def _discover_origin(self) -> datetime:
        """Oldest `created` date the token can see.

        A backfill anchored at DEFAULT_BACKFILL_FROM plans hundreds of windows
        across years that predate the Jira site, and the run has to walk through
        every one of them before it reaches real data. One request for
        the single oldest issue collapses that. Nothing can be *updated* before
        it was *created*, so min(created) is a sound lower bound for an
        `updated` scan.
        """
        page = self.client.post(
            "/rest/api/3/search/jql",
            # Bounded on purpose: enhanced search wants a restricting clause,
            # and a bare "ORDER BY ..." is the shape most likely to be rejected.
            {
                "jql": 'created >= "1970-01-01" ORDER BY created ASC',
                "fields": ["created"],
                "maxResults": 1,
            },
        )
        issues = (page or {}).get("issues") or []
        if not issues:
            log.info("origin discovery: no issues visible, using %s", DEFAULT_BACKFILL_FROM.date())
            return DEFAULT_BACKFILL_FROM
        created = _iso(((issues[0].get("fields") or {}).get("created")))
        if created is None:
            return DEFAULT_BACKFILL_FROM
        # Back off a day: `created` is offset-local and we would rather start
        # marginally early than clip the first issue.
        origin = created - timedelta(days=1)
        log.info(
            "origin discovery: oldest issue created %s, starting backfill at %s",
            created.date(), origin.date(),
        )
        return origin

    def extract_issues(self) -> None:
        wm = self.state.watermark(S_ISSUES)
        if self.cfg.initial_load_from:
            fallback = _iso(self.cfg.initial_load_from) or DEFAULT_BACKFILL_FROM
        elif wm is None:
            fallback = self._discover_origin()
        else:
            fallback = DEFAULT_BACKFILL_FROM
        start = window_start(wm, self.cfg.lookback, fallback)

        windows = plan_windows(start, self.run_start, self.cfg.backfill_chunk_days)
        if not windows:
            log.info(
                "issues: watermark %s is already at or past %s - nothing to do",
                wm, self.run_start,
            )
            return

        if len(windows) > 1:
            log.info(
                "issues: BACKFILL MODE - %s windows of %s days covering %s to %s. "
                "The run works through all of them; the watermark advances after "
                "each one, so a run cut short resumes from where it stopped.",
                len(windows), self.cfg.backfill_chunk_days,
                start.date(), self.run_start.date(),
            )

        grand_total = 0
        for index, (w_start, w_end) in enumerate(windows, start=1):
            total = self._extract_window(w_start, w_end, index, len(windows))
            grand_total += total

            # Flush first: nothing stops this run gracefully any more, so if the
            # job's timeout kills it, the watermark must not already claim a
            # window whose rows are still sitting in the writer's buffer.
            self.writer.flush()

            # Check-point per window. This is the difference between a backfill
            # that converges and one that restarts from the beginning forever.
            self.state.advance(
                S_ISSUES,
                w_end,
                run_id=self.cfg.run_id,
                rows_landed=total,
                notes=(
                    f"window={w_start.isoformat()}..{w_end.isoformat()} "
                    f"({index}/{len(windows)}) tz={self.tz}"
                ),
            )

        log.info("issues: %s changed across %s window(s)", grand_total, len(windows))

    def _extract_window(
        self, w_start: datetime, w_end: datetime, index: int, of: int
    ) -> int:
        jql = (
            f'updated >= "{jql_timestamp(w_start, self.tz)}" '
            f'AND updated <= "{jql_timestamp(w_end, self.tz)}" '
            f"ORDER BY created ASC"
        )
        log.info("issues window %s/%s: %s", index, of, jql)

        total = 0
        for issue in self._search(jql):
            self._emit_issue(issue)
            total += 1

        if total:
            log.info("issues window %s/%s: %s issues", index, of, total)
        return total

    def _search(self, jql: str) -> Iterator[dict[str, Any]]:
        yield from self.client.paginate_token(
            "/rest/api/3/search/jql",
            json_body={"jql": jql, "fields": ISSUE_FIELDS, "fieldsByKeys": False},
            values_key="issues",
            page_size=self.cfg.max_page_size,
        )

    def _emit_issue(self, issue: dict[str, Any]) -> None:
        issue_id = issue["id"]
        fields = issue.get("fields") or {}

        # The issue row keeps the full payload (VARIANT in bronze), so custom
        # fields are never lost even when the schema drifts.
        self.writer.write("issues", issue_id, issue)

        for link in fields.get("issuelinks") or []:
            self.writer.write(
                "issue_links",
                f"{issue_id}:{link.get('id')}",
                {"issueId": issue_id, **link},
                parent_key=issue_id,
            )

        self._emit_watchers(issue_id, fields.get("watches") or {})

    def _emit_watchers(self, issue_id: str, watches: dict[str, Any]) -> None:
        # `watches` in a search response only carries the count, so the list
        # costs one extra request per issue. Skip issues nobody watches.
        if not watches.get("watchCount"):
            return
        status, body = self.client.request(
            "GET", f"/rest/api/3/issue/{issue_id}/watchers", allow_status=(403, 404)
        )
        if status >= 400 or not isinstance(body, dict):
            return
        for w in body.get("watchers") or []:
            self.writer.write(
                "issue_watchers",
                f"{issue_id}:{w.get('accountId')}",
                {"issueId": issue_id, **w},
                parent_key=issue_id,
            )


def extract_incremental(
    client: JiraClient, writer: LandingWriter, state: SyncState, cfg: Settings
) -> None:
    IncrementalExtractor(client, writer, state, cfg).run()


__all__ = ["IncrementalExtractor", "extract_incremental", "plan_windows"]
