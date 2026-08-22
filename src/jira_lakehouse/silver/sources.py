"""How silver reads bronze: the three recipes, written down once.

Bronze is append-only. Every table in it holds every payload the extractor ever
landed for that entity, so nothing in bronze answers "what is true now" - each
silver dataset has to say what it means by current, and the ways of saying it are
few and shared. Left in the pipeline modules they were copied, and the copies
drifted.

    newest_row_per_key      one row per `_key`, newest wins
    latest_child_snapshot   an issue's children as of its newest payload
    newest_run              the rows from the most recent extractor run

The issue tables are not on that list, and deliberately: `silver_issue_current`
and `silver_issue_scd2` are AUTO CDC targets, so "newest wins" and "the newest
thing we hold is a tombstone" are expressed in the flow - `sequence_by` and
`apply_as_deletes` - rather than in SQL here.

Ordering is always `(_seq, _row_seq)` descending. `_seq` is constant for an
extractor run and `_row_seq` increments within it, so the pair is landing order,
and landing order is the only order that is meaningful here: Jira's search index
is eventually consistent, so a payload's own `updated` timestamp cannot be used
to decide which of two payloads we saw last.

Importable without a `spark`, like `jira_lakehouse.naming` - `spark` is a
parameter rather than a global, and nothing here imports `pyspark`. Every recipe
is expressed in `selectExpr` strings for that reason, which is also why the
newest-row rule is written as a window plus a filter rather than as a `groupBy`:
Spark cannot take a window function in a `WHERE`, so the rank has to land in a
column first and be dropped again afterwards.
"""

from __future__ import annotations

from typing import Any

#: Landing order, newest first. The `ORDER BY` half of the rules below.
BY_ARRIVAL_DESC = "_seq DESC, _row_seq DESC"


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


def latest_child_snapshot(spark: Any, table: str, issues_table: str) -> Any:
    """An issue's children as of the last time we looked at that issue.

    Every time the extractor touches an issue it re-lands that issue's **entire**
    child collection, stamped with the run's `_seq`. So "the current state of
    issue X's links" is "the rows carrying the `_seq` of the last payload we
    landed for issue X" - a link somebody removed in Jira is absent from that
    snapshot and therefore absent from the result, with no delete feed and no
    extra API calls.

    The anchor is the **issue's** sequence, read off `issues_table`, and not the
    child table's own `max(_seq)` per parent. That distinction is the whole
    correctness of the rule, because the two only agree while the collection is
    non-empty:

        run 100   issue 10042 lands, two watchers land at _seq=100
        run 200   both watchers removed in Jira, issue 10042 re-lands at
                  _seq=200 - and `_emit_watchers` writes *nothing*, because
                  there is nothing to write and there are no tombstones here

    Ranking inside the child table sees a per-parent maximum still sitting at
    100 and republishes both ex-watchers forever; nothing newer ever arrives to
    displace them. Ranking against the issue's own 200 drops them, which is what
    "as of the last time we looked" has to mean. Same for links, whose last
    entry being deleted lands nothing at all.

    Note the match is on `_seq` alone, and never on `(_seq, _row_seq)`. A child
    collection lands as many rows inside one run, so `_row_seq` differs across
    the rows we want to *keep* - matching on the pair would return one link per
    issue instead of all of them.

    The join to `issues_table` is also the cascade delete: a tombstoned issue is
    not in the spine, so its children leave with it. That is why the table is a
    required argument rather than an option - both jobs need it, and a caller
    that skipped it would silently get stale children rather than an error.

    One consequence worth stating: a run where the *issue* landed but its child
    fetch failed - `/watchers` answering 403 or 404, which `_emit_watchers`
    swallows - publishes an empty collection rather than the previous one. That
    is the honest reading of the snapshot, and it matches what the tables say
    about themselves; the alternative is to keep serving a list we no longer
    have any evidence for.
    """
    parents = spark.read.table(issues_table).selectExpr(
        "issue_id AS _parent_key", "_seq AS _parent_seq"
    )
    return (
        spark.read.table(table)
        .join(parents, ["_parent_key"], "inner")
        .where("_seq = _parent_seq")
        .drop("_parent_seq")
    )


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
    "latest_child_snapshot",
    "newest_row_per_key",
    "newest_run",
]
