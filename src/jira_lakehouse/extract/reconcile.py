"""Delete detection for issues.

Jira Cloud has no "deleted issues since X" feed and we have no webhook receiver,
so deletes are found by reconciliation: list what the token can currently see,
diff against bronze, and tombstone what is genuinely gone.

The hard part: Jira will not tell you why an issue is missing
----------------------------------------------------------------
`GET /rest/api/3/issue/{id}` returns **404 "Issue does not exist or you do not
have permission to see it."** for *all* of these:

* the issue was deleted;
* the token lost Browse Projects on that project;
* an issue security scheme now excludes the token's account;
* the token was revoked or expired;
* it is a JSM issue and the account lost agent access.

That conflation is deliberate on Atlassian's part - a 403 would leak the fact
that the issue exists. So a per-issue probe **cannot** distinguish deletion from
permission loss, and any design that treats 404 as "deleted" will silently erase
a project's history the first time somebody edits a permission scheme.

What we do instead: decide at the project level, then quarantine
---------------------------------------------------------------
Permission changes almost always happen at a granularity we *can* observe - a
project, a role, a security scheme. So:

1. **Scope every sweep to a project.** `project = "ABC" ORDER BY created ASC`
   is bounded (which enhanced search wants anyway) and tells us how many issues
   that project has *right now*.
2. **Guard per project, not globally.** A project whose live count collapses
   relative to bronze is a permission change, not a mass deletion. Skip it and
   alert. A global ratio check misses this entirely: losing one project out of
   ten is only a 10% drop, nowhere near any sane global threshold.
3. **Skip projects we cannot see at all.** If a project vanishes from
   `/project/search`, we cannot distinguish "deleted" from "hidden", so we do
   nothing. Deleting a project in Jira is rare and deliberate; operators can
   clean up explicitly.
4. **Check for moves before deleting.** An issue missing from its recorded
   project may have been moved to another one. We sweep every project anyway, so
   membership in the global live set is free to check.
5. **Quarantine.** An issue must be missing on `delete_confirm_runs` (default 2)
   *consecutive* reconcile runs before it is tombstoned. Index lag, an
   in-flight move, and a brief permission blip all resolve themselves within a
   run; a real deletion does not. This is the cheap insurance that makes the
   remaining single-issue cases (an issue security level applied to one ticket)
   non-catastrophic.

False positives remain recoverable regardless: tombstones are sequenced, so the
next incremental run that sees the issue re-lands it with a higher sequence and
AUTO CDC re-inserts it.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime

from .client import JiraClient, JiraError
from .landing import LandingWriter
from .settings import Settings
from .state import SyncState

log = logging.getLogger(__name__)

SWEEP_PAGE_SIZE = 1000  # `fields:["id"]` keeps pages small; the API cap is 5000
MIN_SWEEP_RATIO = 0.8  # per-project floor; tighter than a global one can be
MIN_ROWS_FOR_RATIO_CHECK = 50

QUARANTINE_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  issue_id           STRING NOT NULL COMMENT 'candidate for deletion',
  project_key        STRING          COMMENT 'project as recorded in bronze',
  first_missing_at   TIMESTAMP       COMMENT 'first run that could not find it',
  last_missing_at    TIMESTAMP       COMMENT 'most recent run that could not find it',
  consecutive_misses INT             COMMENT 'tombstoned once this reaches the threshold',
  last_run_id        STRING
)
USING DELTA
COMMENT 'Issues missing from the reconcile sweep, held before tombstoning.'
"""


class ReconcileAborted(RuntimeError):
    pass


# ----------------------------------------------------------------- sweeping


def visible_projects(client: JiraClient) -> dict[str, str]:
    """`{project_key: project_id}` for everything the token can currently see.

    `status=live,archived` so archiving a project is not read as deleting it.
    """
    projects = {}
    for p in client.paginate_offset(
        "/rest/api/3/project/search",
        params={"status": "live,archived"},
        page_size=50,
    ):
        if p.get("key"):
            projects[str(p["key"])] = str(p.get("id"))
    log.info("token can see %s projects", len(projects))
    return projects


def sweep_project(client: JiraClient, project_key: str) -> set[str] | None:
    """Every issue id currently visible in one project, or None if the sweep failed.

    None is important and is *not* an empty set: "I could not look" must never be
    read as "there is nothing there".
    """
    ids: set[str] = set()
    # Escape embedded quotes; project keys are alphanumeric in practice but the
    # JQL is still built by string concatenation.
    safe_key = project_key.replace('"', '\\"')
    try:
        pages = client.paginate_token(
            "/rest/api/3/search/jql",
            json_body={"jql": f'project = "{safe_key}" ORDER BY created ASC',
                       "fields": ["id"]},
            values_key="issues",
            page_size=SWEEP_PAGE_SIZE,
        )
        for issue in pages:
            if issue.get("id"):
                ids.add(str(issue["id"]))
    except JiraError as exc:
        log.error("sweep of project %s failed (%s) - skipping it this run", project_key, exc)
        return None
    return ids


# ------------------------------------------------------------------- bronze


class BronzeIssuesUnreadable(RuntimeError):
    """The curated issues table could not be read.

    Deliberately distinct from "it is empty". Both used to arrive here as an
    empty dict, and the difference matters: an empty table means there is
    genuinely nothing to reconcile, while an unreadable one means we have no idea
    what bronze holds - and reconciliation that cannot see bronze must not report
    success, because "found no deletes" and "could not look" are not the same
    answer. Same principle as the per-project guards below.
    """


def bronze_issues_by_project(state: SyncState, table: str) -> dict[str, set[str]]:
    """`{project_key: {issue_id, ...}}` from bronze.

    Raises `BronzeIssuesUnreadable` if the table cannot be read at all. An empty
    result means the table is there and holds no issues.
    """
    try:
        rows = (
            state.spark.table(table)
            .select("project_key", "issue_id")
            .where("issue_id IS NOT NULL")
            .collect()
        )
    except Exception as exc:
        # Absent on a genuine first run, misnamed after a rename, or unreadable
        # for permission reasons. The caller decides which; here we only refuse
        # to turn any of them into an empty result.
        raise BronzeIssuesUnreadable(f"cannot read {table}: {exc}") from exc

    out: dict[str, set[str]] = {}
    for project_key, issue_id in rows:
        out.setdefault(project_key or "__UNKNOWN__", set()).add(issue_id)
    return out


# --------------------------------------------------------------- quarantine


class Quarantine:
    """Holds missing issues for a few runs before they are treated as deleted."""

    def __init__(self, state: SyncState, table: str) -> None:
        self.state = state
        self.spark = state.spark
        self.table = table
        self.spark.sql(QUARANTINE_DDL.format(table=table))

    def record(self, candidates: dict[str, str], run_id: str) -> None:
        """Upsert this run's candidates; clear anything that reappeared."""
        now = datetime.now(UTC).replace(tzinfo=None)
        rows = [(iid, pkey, now, now, 1, run_id) for iid, pkey in candidates.items()]

        schema = (
            "issue_id string, project_key string, first_missing_at timestamp, "
            "last_missing_at timestamp, consecutive_misses int, last_run_id string"
        )
        df = self.spark.createDataFrame(rows, schema)
        df.createOrReplaceTempView("_jira_quarantine_candidates")

        self.spark.sql(f"""
            MERGE INTO {self.table} AS t
            USING _jira_quarantine_candidates AS s
              ON t.issue_id = s.issue_id
            WHEN MATCHED THEN UPDATE SET
              t.project_key        = s.project_key,
              t.last_missing_at    = s.last_missing_at,
              t.consecutive_misses = t.consecutive_misses + 1,
              t.last_run_id        = s.last_run_id
            WHEN NOT MATCHED THEN INSERT *
        """)

        # Anything held but found again this run is no longer a candidate. Note
        # this only clears issues in *swept* projects - a skipped project's
        # candidates keep their counter but are never confirmed, because
        # confirm() only ever sees ids we actually passed in.
        if rows:
            self.spark.sql(f"""
                DELETE FROM {self.table}
                WHERE issue_id NOT IN (SELECT issue_id FROM _jira_quarantine_candidates)
            """)
        else:
            self.spark.sql(f"DELETE FROM {self.table}")

    def confirmed(self, threshold: int) -> list[tuple[str, str]]:
        rows = (
            self.spark.table(self.table)
            .where(f"consecutive_misses >= {int(threshold)}")
            .select("issue_id", "project_key")
            .collect()
        )
        return [(r[0], r[1]) for r in rows]

    def release(self, issue_ids: list[str]) -> None:
        if not issue_ids:
            return
        ids = ",".join(f"'{i}'" for i in issue_ids)
        self.spark.sql(f"DELETE FROM {self.table} WHERE issue_id IN ({ids})")


# ------------------------------------------------------------------- driver


def reconcile_deletes(
    client: JiraClient, writer: LandingWriter, state: SyncState, cfg: Settings
) -> dict[str, int]:
    stats = {
        "projects_in_bronze": 0,
        "projects_swept": 0,
        "projects_skipped_invisible": 0,
        "projects_skipped_sweep_failed": 0,
        "projects_skipped_ratio": 0,
        "bronze_issues": 0,
        "live_issues": 0,
        "moved": 0,
        "quarantined": 0,
        "tombstoned": 0,
    }

    try:
        bronze = bronze_issues_by_project(state, cfg.issues_table)
    except BronzeIssuesUnreadable as exc:
        # A first run is the one time this is expected: the extractor has never
        # landed an issue, so the pipeline has never had anything to publish.
        # The watermark is what tells the two apart - if it exists, issues have
        # been landed before and the table should be there.
        if state.watermark("issues") is None:
            log.warning("%s. No issues watermark either, so this is a first run.", exc)
            return stats
        raise BronzeIssuesUnreadable(
            f"{exc}. The extractor has landed issues before, so this is not a first "
            f"run and the table should exist. The usual cause is a naming mismatch: "
            f"the pipeline publishes with jira.bronze_table_prefix/_suffix, and this "
            f"task resolves --bronze-table-prefix/--bronze-table-suffix to "
            f"{cfg.issues_table!r}. Reconciliation is refusing to continue rather "
            f"than report zero deletes it never looked for."
        ) from exc

    if not bronze:
        log.info("%s is empty - nothing to reconcile", cfg.issues_table)
        return stats

    stats["projects_in_bronze"] = len(bronze)
    stats["bronze_issues"] = sum(len(v) for v in bronze.values())

    visible = visible_projects(client)
    all_live: set[str] = set()
    candidates: dict[str, str] = {}
    skipped: list[str] = []

    for project_key, known_ids in sorted(bronze.items()):
        if project_key not in visible:
            # Cannot tell "project deleted" from "project hidden". Do nothing.
            stats["projects_skipped_invisible"] += 1
            skipped.append(f"{project_key}(invisible)")
            log.warning(
                "project %s holds %s issues in bronze but is not visible to the "
                "token - skipping, no deletes applied",
                project_key, len(known_ids),
            )
            continue

        live_ids = sweep_project(client, project_key)
        if live_ids is None:
            stats["projects_skipped_sweep_failed"] += 1
            skipped.append(f"{project_key}(sweep failed)")
            continue

        all_live |= live_ids
        stats["projects_swept"] += 1
        stats["live_issues"] += len(live_ids)

        # Per-project guardrail. A permission change inside a project shows up
        # here as a collapse that a global ratio would never notice.
        if (
            len(known_ids) >= MIN_ROWS_FOR_RATIO_CHECK
            and len(live_ids) < len(known_ids) * MIN_SWEEP_RATIO
        ):
            stats["projects_skipped_ratio"] += 1
            skipped.append(f"{project_key}({len(live_ids)}/{len(known_ids)})")
            log.error(
                "project %s: sweep found %s issues but bronze holds %s. That is a "
                "permission or configuration change, not mass deletion - skipping.",
                project_key, len(live_ids), len(known_ids),
            )
            continue

        for issue_id in known_ids - live_ids:
            candidates[issue_id] = project_key

    # An issue absent from its recorded project may have moved. We swept every
    # visible project, so the global live set settles it for free.
    moved = {i for i in candidates if i in all_live}
    for issue_id in moved:
        candidates.pop(issue_id, None)
    stats["moved"] = len(moved)
    if moved:
        log.info("%s issue(s) moved between projects, not deleted", len(moved))

    # Quarantine, then tombstone only what has been missing long enough.
    quarantine = Quarantine(state, f"{cfg.catalog}.{cfg.schema}.jira_delete_quarantine")
    quarantine.record(candidates, cfg.run_id)
    stats["quarantined"] = len(candidates)

    confirmed = quarantine.confirmed(cfg.delete_confirm_runs)
    confirmed = confirmed[: cfg.max_deletes_per_run]
    for issue_id, _project_key in confirmed:
        writer.tombstone("issues", issue_id)
        stats["tombstoned"] += 1
    quarantine.release([i for i, _ in confirmed])

    if skipped:
        log.warning("projects skipped this run: %s", ", ".join(skipped))

    state.advance(
        "issues_reconcile",
        datetime.now(UTC),
        run_id=cfg.run_id,
        rows_landed=stats["tombstoned"],
        notes=str(stats),
    )
    log.info("reconcile stats: %s", stats)
    return stats
