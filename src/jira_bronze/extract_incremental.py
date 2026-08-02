"""Incremental extraction for the issue family.

Window semantics
----------------
Work is done in **bounded, checkpointed windows**::

    updated >= <window start>  AND  updated <= <window end>
    ORDER BY created ASC

The watermark advances after *each* window, not at the end of the run. That is
what makes a from-the-beginning backfill possible: a first run against a decade of
history is hundreds of windows, the job will not get through them in one go, and
it does not need to - it works through as many as its time budget allows, records
exactly how far it got, and the next scheduled run resumes from there. A backfill
converges over several runs instead of restarting from scratch every time it is
killed.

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
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

from .client import JiraClient
from .config import Settings
from .landing import LandingWriter
from .state import SyncState, floor_to_minute, jql_timestamp, window_start

log = logging.getLogger(__name__)

ISSUE_FIELDS = ["*all"]
DEFAULT_BACKFILL_FROM = datetime(1990, 1, 1, tzinfo=UTC)

# Fields we deliberately do not expand into issue_field_values - they are
# published as first-class child tables instead.
CHILD_FIELDS = {"comment", "worklog", "issuelinks", "attachment"}

# State keys. The two worklog feeds are tracked separately so each resumes
# independently.
S_ISSUES = "issues"
S_WORKLOGS = "issue_worklogs"
S_WORKLOGS_DELETED = "issue_worklogs_deleted"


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
        self.deadline = time.monotonic() + cfg.max_runtime_minutes * 60

    # ------------------------------------------------------------------- run

    @property
    def out_of_time(self) -> bool:
        return time.monotonic() >= self.deadline

    def _budget_left(self) -> str:
        return f"{max(0.0, (self.deadline - time.monotonic()) / 60):.1f} min"

    def run(self) -> None:
        # Worklogs first, deliberately. They are cheap and bounded, so running
        # them ahead of a potentially enormous issue backfill guarantees both
        # make progress every run instead of worklogs starving for days.
        self.extract_worklogs()
        self.extract_issues()

    # ---------------------------------------------------------------- issues

    def _discover_origin(self) -> datetime:
        """Oldest `created` date the token can see.

        A backfill anchored at DEFAULT_BACKFILL_FROM plans hundreds of windows
        across years that predate the Jira site, and the run budget has to walk
        through every one of them before it reaches real data. One request for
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
                "issues: BACKFILL MODE - %s windows of %s days covering %s to %s, "
                "budget %s. This spans several runs; the watermark advances after "
                "each window.",
                len(windows), self.cfg.backfill_chunk_days,
                start.date(), self.run_start.date(), self._budget_left(),
            )

        done = 0
        grand_total = 0
        for index, (w_start, w_end) in enumerate(windows, start=1):
            if self.out_of_time:
                log.warning(
                    "issues: time budget spent after %s/%s windows. Watermark sits at "
                    "%s; the next run resumes from there.",
                    done, len(windows), windows[done - 1][1] if done else start,
                )
                break

            total = self._extract_window(w_start, w_end, index, len(windows))
            grand_total += total
            done += 1

            # Check-point per window. This is the difference between a backfill
            # that converges and one that restarts from the beginning forever.
            self.state.advance(
                S_ISSUES,
                w_end,
                run_id=self.cfg.run_id,
                rows_landed=total,
                notes=(
                    f"window={w_start.isoformat()}..{w_end.isoformat()} "
                    f"({done}/{len(windows)}) tz={self.tz}"
                ),
            )

        remaining = len(windows) - done
        log.info(
            "issues: %s changed across %s window(s); %s window(s) left for the next run",
            grand_total, done, remaining,
        )

    def _extract_window(
        self, w_start: datetime, w_end: datetime, index: int, of: int
    ) -> int:
        jql = (
            f'updated >= "{jql_timestamp(w_start, self.tz)}" '
            f'AND updated <= "{jql_timestamp(w_end, self.tz)}" '
            f"ORDER BY created ASC"
        )
        log.info("issues window %s/%s: %s", index, of, jql)

        batch_ids: list[str] = []
        total = 0
        for issue in self._search(jql):
            self._emit_issue(issue)
            batch_ids.append(issue["id"])
            total += 1
            if len(batch_ids) >= self.cfg.changelog_batch:
                self._emit_changelogs(batch_ids)
                batch_ids = []
        if batch_ids:
            self._emit_changelogs(batch_ids)

        if total:
            log.info(
                "issues window %s/%s: %s issues (budget left %s)",
                index, of, total, self._budget_left(),
            )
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

        # One row per populated field. Nulls are dropped - an empty custom field
        # on every issue would otherwise dominate the table.
        for field_id, value in fields.items():
            if value is None or field_id in CHILD_FIELDS:
                continue
            self.writer.write(
                "issue_field_values",
                f"{issue_id}:{field_id}",
                {
                    "issueId": issue_id,
                    "issueKey": issue.get("key"),
                    "fieldId": field_id,
                    "value": value,
                },
                parent_key=issue_id,
            )

        for link in fields.get("issuelinks") or []:
            self.writer.write(
                "issue_links",
                f"{issue_id}:{link.get('id')}",
                {"issueId": issue_id, **link},
                parent_key=issue_id,
            )

        self._emit_comments(issue_id, fields.get("comment") or {})
        self._emit_watchers(issue_id, fields.get("watches") or {})

    def _emit_comments(self, issue_id: str, comment_node: dict[str, Any]) -> None:
        comments = comment_node.get("comments") or []
        total = comment_node.get("total")
        # Search results truncate the comment list. Top up only when needed.
        if isinstance(total, int) and total > len(comments):
            comments = list(
                self.client.paginate_offset(
                    f"/rest/api/3/issue/{issue_id}/comment",
                    values_key="comments",
                    page_size=100,
                    allow_status=(403, 404),
                )
            )
        for c in comments:
            self.writer.write(
                "issue_comments",
                c.get("id"),
                {"issueId": issue_id, **c},
                parent_key=issue_id,
            )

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

    # ------------------------------------------------------------- changelog

    def _emit_changelogs(self, issue_ids: list[str]) -> None:
        """Bulk-fetch changelogs for a batch of issues (up to 1000 ids per call)."""
        pages = self.client.paginate_token(
            "/rest/api/3/changelog/bulkfetch",
            json_body={"issueIdsOrKeys": issue_ids},
            values_key="issueChangeLogs",
            page_size=1000,
        )
        for entry in pages:
            issue_id = entry.get("issueId")
            for history in entry.get("changeHistories") or []:
                history_id = history.get("id")
                for idx, item in enumerate(history.get("items") or []):
                    self.writer.write(
                        "issue_changelog",
                        f"{issue_id}:{history_id}:{idx}",
                        {
                            "issueId": issue_id,
                            "historyId": history_id,
                            "itemIndex": idx,
                            "created": history.get("created"),
                            "author": history.get("author"),
                            **item,
                        },
                        parent_key=issue_id,
                    )

    # -------------------------------------------------------------- worklogs

    def extract_worklogs(self) -> None:
        """Worklogs have their own delta endpoints, including a deleted feed.

        This is the one child entity where Jira reports deletions directly, so we
        use that rather than inferring from parent snapshots. Both feeds are
        check-pointed **per page**, so a full-history worklog backfill resumes
        exactly where it stopped.
        """
        self._sync_worklog_updates()
        self._sync_worklog_deletes()

    def _worklog_since_ms(self, state_key: str) -> int:
        fallback = _iso(self.cfg.initial_load_from) or DEFAULT_BACKFILL_FROM
        wm = self.state.watermark(state_key)
        start = window_start(wm, self.cfg.lookback, fallback)
        return max(int(start.timestamp() * 1000), 0)

    def _worklog_pages(
        self, path: str, since_ms: int
    ) -> Iterator[tuple[list[dict[str, Any]], int, bool]]:
        """Yield (values, until_ms, is_last_page), one page at a time.

        Quirks handled here:

        * both feeds deliberately omit anything changed in the minute preceding
          the request, so the newest edits are invisible on the first look. The
          lookback overlap re-reads them next run;
        * pages cap at 1000 items, oldest to youngest, and `until` is the
          timestamp of the youngest item on the page. Advancing `since` to
          `until` can re-read rows sharing that millisecond, which is harmless -
          but we stop if `until` fails to advance, so a millisecond holding more
          than 1000 worklogs cannot loop forever.
        """
        while True:
            body = self.client.get(path, params={"since": since_ms})
            if not isinstance(body, dict):
                return
            values = body.get("values") or []
            until = body.get("until")
            last = body.get("lastPage") is True
            yield values, (until if isinstance(until, int) else since_ms), last

            if last or not values:
                return
            if not isinstance(until, int) or until <= since_ms:
                log.warning("worklog feed %s: `until` did not advance - stopping", path)
                return
            since_ms = until
            if self.out_of_time:
                log.warning("worklog feed %s: time budget spent, resuming next run", path)
                return

    def _sync_worklog_updates(self) -> None:
        since_ms = self._worklog_since_ms(S_WORKLOGS)
        landed = 0
        pages = 0

        for values, until, last in self._worklog_pages(
            "/rest/api/3/worklog/updated", since_ms
        ):
            ids = [v["worklogId"] for v in values]
            for chunk in _chunks(ids, self.cfg.worklog_batch):
                body = self.client.post("/rest/api/3/worklog/list", {"ids": chunk})
                for wl in body or []:
                    self.writer.write(
                        "issue_worklogs", wl.get("id"), wl, parent_key=wl.get("issueId")
                    )
                    landed += 1
            pages += 1
            # On the last page `until` is the youngest row we saw, which can be
            # well behind now. Check-point at run_start instead so the watermark
            # keeps up; the lookback still covers the feed's blind minute.
            self.state.advance(
                S_WORKLOGS,
                self.run_start if last else _ms_to_dt(until),
                run_id=self.cfg.run_id,
                rows_landed=landed,
                notes=f"pages={pages} last_page={last}",
            )

        log.info("worklogs: %s updated across %s page(s)", landed, pages)

    def _sync_worklog_deletes(self) -> None:
        since_ms = self._worklog_since_ms(S_WORKLOGS_DELETED)
        deleted = 0
        pages = 0

        for values, until, last in self._worklog_pages(
            "/rest/api/3/worklog/deleted", since_ms
        ):
            for v in values:
                self.writer.tombstone("issue_worklogs", v["worklogId"])
                deleted += 1
            pages += 1
            self.state.advance(
                S_WORKLOGS_DELETED,
                self.run_start if last else _ms_to_dt(until),
                run_id=self.cfg.run_id,
                rows_landed=deleted,
                notes=f"pages={pages} last_page={last}",
            )

        log.info("worklogs: %s deleted across %s page(s)", deleted, pages)


def _ms_to_dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=UTC)


def _chunks(items: list[Any], size: int) -> Iterator[list[Any]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def extract_incremental(
    client: JiraClient, writer: LandingWriter, state: SyncState, cfg: Settings
) -> None:
    IncrementalExtractor(client, writer, state, cfg).run()


__all__ = ["IncrementalExtractor", "extract_incremental", "plan_windows"]
