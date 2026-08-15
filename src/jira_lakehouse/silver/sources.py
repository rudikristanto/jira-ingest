"""How silver reads bronze: the five recipes, written down once.

Bronze is append-only. Every table in it holds every payload the extractor ever
landed for that entity, so nothing in bronze answers "what is true now" - each
silver dataset has to say what it means by current, and the ways of saying it are
few and shared. Left in the pipeline modules they were copied five times, and the
copies drifted: `silver_issue_scd2` and `silver_issue_scd2_changelog` carried the
same twelve lines of deletion logic with a comment on one of them explaining that
it had to stay byte for byte identical to the other. That comment is this module.

`silver_issue_scd2` has since become an AUTO CDC target and gets its deletes from
`apply_as_deletes` instead, so `deletion_state` has one caller left. It stays here
rather than moving into `15_issue_scd2_changelog.py`: the rule it spells is still
shared - the streaming tables just express it in the flow rather than in SQL - and
a copy that drifted from `apply_as_deletes` is the failure this module exists to
prevent.

    newest_row_per_key      one row per `_key`, newest wins
    newest_payload          the newest payload per issue, tombstones ignored
    deletion_state          is the newest thing we hold for this issue a tombstone
    latest_child_snapshot   an issue's current children, cascaded
    newest_run              the rows from the most recent extractor run

Ordering is always `(_seq, _row_seq)` descending. `_seq` is constant for an
extractor run and `_row_seq` increments within it, so the pair is landing order,
and landing order is the only order that is meaningful here: Jira's search index
is eventually consistent, so a payload's own `updated` timestamp cannot be used
to decide which of two payloads we saw last.

Importable without a `spark`, like `jira_lakehouse.naming` - `spark` is a
parameter rather than a global, and nothing here imports `pyspark`. Every recipe
is expressed in `selectExpr` strings for that reason, which is also why the
newest-row rules are written as a window plus a filter rather than as a
`groupBy`: Spark cannot take a window function in a `WHERE`, so the rank has to
land in a column first and be dropped again afterwards.
"""

from __future__ import annotations

from typing import Any

#: Carried onto every silver row so it can be traced back to the extractor run
#: that produced it. Duplicated from `schema.AUDIT_COLUMNS` deliberately not at
#: all - it is imported from there, so there is one list.
from .schema import AUDIT_COLUMNS

#: Landing order, newest first. The `ORDER BY` half of every rule below.
BY_ARRIVAL_DESC = "_seq DESC, _row_seq DESC"

#: A tombstone is the extractor saying "this is gone"; every other row is a
#: payload. `_op` is NULL on the vast majority of rows, so the test is written to
#: survive that rather than relying on `<> 'D'` being NULL-safe (it is not).
IS_PAYLOAD = "_op IS NULL OR _op <> 'D'"


def newest_row_per_key(spark: Any, table: str) -> Any:
    """One row per `_key`: whatever the extractor landed for it most recently.

    Every column of the landing table survives, `_op` included, so a caller can
    still tell a tombstone from a payload. Used directly by the audit log, where
    the same immutable record arrives more than once by design - each run re-reads
    a `lookback` overlap, and the windows a sweep is bisected into share their
    seams - and de-duplicating it is the difference between a correct `COUNT(*)`
    and a wrong one.
    """
    return (
        spark.read.table(table)
        .selectExpr("*", f"row_number() OVER (PARTITION BY _key ORDER BY {BY_ARRIVAL_DESC}) AS _rn")
        .where("_rn = 1")
        .drop("_rn")
    )


def newest_payload(spark: Any, table: str, audit: tuple[str, ...] = AUDIT_COLUMNS) -> Any:
    """`(issue_id, payload, audit...)` - the newest **payload** per issue.

    Tombstones are filtered out *before* the newest row is picked, not after, and
    the difference is the whole point: a deleted issue still gets a row here,
    carrying the last state we saw it in. That is what lets the two history
    tables date a delete rather than losing the issue's past along with its
    present. Use `deletion_state` alongside it to find out whether the issue is
    still alive.
    """
    return (
        spark.read.table(table)
        .where(IS_PAYLOAD)
        .selectExpr(
            "_key AS issue_id",
            "payload",
            *audit,
            f"row_number() OVER (PARTITION BY _key ORDER BY {BY_ARRIVAL_DESC}) AS _rn",
        )
        .where("_rn = 1")
        .selectExpr("issue_id", "payload", *audit)
    )


def deletion_state(spark: Any, table: str) -> Any:
    """`(issue_id, issue_is_deleted, deleted_at)` for every issue we have landed.

    Deleted iff the *newest* thing we hold is a tombstone. Stated that way round
    on purpose: a payload landing after a tombstone makes the issue alive again,
    which is how a tombstone written in error - or an issue somebody pulled back
    out of the project trash - heals itself with no intervention.

    This is the batch spelling of the rule `apply_as_deletes` applies on the two
    streaming issue tables, so `silver_issue_scd2_changelog` - which computes its
    history itself and is the one caller left - cannot disagree with them about
    who is deleted.
    """
    return (
        spark.read.table(table)
        .selectExpr(
            "_key AS issue_id",
            "_op",
            "_extracted_at AS last_seen_at",
            f"row_number() OVER (PARTITION BY _key ORDER BY {BY_ARRIVAL_DESC}) AS _rn",
        )
        .where("_rn = 1")
        .selectExpr(
            "issue_id",
            "_op = 'D' AS issue_is_deleted",
            "CASE WHEN _op = 'D' THEN last_seen_at END AS deleted_at",
        )
    )


def latest_child_snapshot(spark: Any, table: str, issues_table: str | None) -> Any:
    """An issue's children as of the last time we looked at that issue.

    Every time the extractor touches an issue it re-lands that issue's **entire**
    child collection, stamped with the run's `_seq`. So "the current state of
    issue X's comments" is simply "the rows from the highest `_seq` we hold for
    issue X" - a comment somebody deleted in Jira is absent from that snapshot and
    therefore absent from the result, with no delete feed and no extra API calls.

    Note the rank is on `_seq` alone. A child collection lands as many rows inside
    one run, so `_row_seq` differs across the rows we want to *keep* - ranking on
    the pair would return one comment per issue instead of all of them.

    `issues_table` is cascade delete, and it is spelled out at every call site
    rather than defaulted because both answers are correct somewhere:

    * **Name a table** and the `leftsemi` drops children whose issue has been
      tombstoned. That is what a dataset published at child grain wants - when an
      issue disappears its comments, watchers and field values go with it.
    * **Pass `None`** when the caller then joins the issue spine itself, which
      restricts to live issues anyway, so cascading here would be the same
      semi-join done twice. `silver_issue_scd2_changelog` passes `None` for a
      second reason and the interesting one: it is *about* deleted issues, and a
      cascade would leave every one of them with no history to replay.
    """
    children = (
        spark.read.table(table)
        .selectExpr("*", "max(_seq) OVER (PARTITION BY _parent_key) AS _latest_seq")
        .where("_seq = _latest_seq")
        .drop("_latest_seq")
    )
    if issues_table is None:
        return children
    live = spark.read.table(issues_table).selectExpr("issue_id AS _parent_key")
    return children.join(live, ["_parent_key"], "leftsemi")


def newest_run(spark: Any, table: str) -> Any:
    """The rows from the most recent extractor run, for a full-refresh entity.

    The 22 reference endpoints are re-read in full every run, so "current" means
    "the newest run's rows" and that one rule makes deletes correct for all of
    them: a project, component, sprint or group that no longer comes back is
    simply absent from the newest snapshot.

    A whole-table maximum rather than a per-key one, deliberately. Per key would
    keep a row for an entity that has since been deleted, because its newest row
    is still its newest row.
    """
    rows = spark.read.table(table)
    return rows.join(rows.selectExpr("max(_seq) AS _seq"), ["_seq"], "inner")


__all__ = [
    "BY_ARRIVAL_DESC",
    "IS_PAYLOAD",
    "deletion_state",
    "latest_child_snapshot",
    "newest_payload",
    "newest_row_per_key",
    "newest_run",
]
