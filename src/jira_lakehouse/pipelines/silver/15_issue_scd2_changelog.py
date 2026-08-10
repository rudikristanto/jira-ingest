"""``silver_issue_scd2_changelog`` - issue history at Jira's granularity, not ours.

The third issue table, and the one that exists because the second has a hole in
it. `silver_issue_scd2` reconstructs state from the payloads the extractor
happened to land, so a column that changed twice between two runs shows up once:
its history is only ever as fine-grained as the schedule. Jira's changelog has no
such gap - it records every transition, with the exact time and the person who
made it, whether or not anything of ours was running. This table replays that
changelog into the SCD2 shape.

    silver_issue_current        one row per issue, now
    silver_issue_scd2           one row per state we *observed*, every column
    silver_issue_scd2_changelog one row per state Jira *recorded*, fewer columns

What a version is here
----------------------
A new row whenever a **tracked** column changes, and only then. Columns outside
the tracked set still move - they are replayed exactly the same way - but their
new values do not open a row; they are carried into whichever version the next
tracked change opens. `scd2.tracked_columns` in `conf/<env>.yml` is the setting,
shared with `silver_issue_scd2` so that "which columns are worth a version" is
stated once. Only its *resolution* differs: `*` there means every standardised
column, here every column this table publishes.

Two consequences worth being blunt about, because both look like bugs:

* **A change to an untracked column alone produces no row.** If the last thing
  that happened to an issue was an untracked change, the `is_current` row is
  older than the issue and does not carry that change. `silver_issue_current` is
  the answer for "what does it look like now"; this table answers "what did it
  look like when the tracked columns last moved".
* **The row set is not the SCD2 table's row set.** Same issues, different
  boundaries, and usually far more of them.

Which columns survive
---------------------
Only what Jira keeps history for. `payload`, the comment/watch/vote/subtask
counts, the aggregate rollups and `project_name` are **not published here** -
Jira records no history for any of them, so the only value a reconstructed row
could carry is today's, dated to last March, with nothing in the row to say so.
They are on `silver_issue_scd2`, which observed them honestly. The rest of the
column set is identical, in the same order.

The columns that are published come from four places, and
`jira_lakehouse.silver.schema` names each one so nothing is published by
accident:

============================  ==============================================
`SYSTEM_CHANGELOG_SOURCES`    replayed from the changelog
+ the canonical mapping
`CHANGELOG_IMMUTABLE_COLUMNS` `created_at`, `creator_account_id` - cannot move
`CHANGELOG_DERIVED_COLUMNS`   joined to a bronze reference table on a
                              *reconstructed* id, so they follow it through
                              history
`CHANGELOG_COMPUTED_COLUMNS`  `updated_at`, `status_changed_at` - read off the
                              version's own position in the timeline
============================  ==============================================

How the replay works
--------------------
A changelog item carries the whole prior value as well as the new one, so this is
a **lookup, not a delta replay**: the value of a scalar column at any instant is
the newest item at or before it, falling back to the `from` of the earliest item
after it, falling back to the anchor payload for a column that never changed.
Nothing accumulates, so nothing drifts.

The multi-value system fields are the exception. Jira logs `components`,
`fixVersions` and `versions` one element at a time - an add or a remove, never a
snapshot - so those *are* folded: un-apply every item backwards from the anchor
to recover the starting set, then re-apply forwards. It has to be an ordered fold
rather than set algebra, because an element added and then removed after the
instant in question cancels out under union/except and must not.

Where it reads, and why not from bronze
---------------------------------------
`raw_issues` and `raw_issue_changelog`, the same landing tables
`silver_issue_scd2` reads - not their bronze projections. Bronze cascades issue
deletes into the child tables, so `bronze.issue_changelog` has no rows at all for
a deleted issue, and reading it would give every deleted issue a single version
claiming it looked that way from creation. Reading raw is what makes the delete
semantics here identical to the SCD2 table's: the tombstone closes the last
interval and sets `is_deleted`, the history in front of it survives, and a
false-positive tombstone self-heals when the next upsert lands.

Known limits, all of them properties of the changelog rather than of this code:

* **Values are display text.** A date Jira rendered in the site's locale recovers
  as NULL rather than as a wrong date - every cast is a `try_`.
* **The canonical mapping is resolved against the issue's project *today*.** An
  issue that moved between projects has its custom fields replayed through the
  destination project's rules. Same approximation `silver_issue_change` makes.
* **The reference joins are against current reference data.** A status
  re-categorised in the workflow since then reports its category as it is now.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import expr
from pyspark.sql.functions import max as sql_max

from jira_lakehouse.naming import curated_namer, raw_namer, silver_namer
from jira_lakehouse.silver import schema as S
from jira_lakehouse.variant import ts_epoch_or_iso, v

table_name = curated_namer(spark)  # noqa: F821
raw_name = raw_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

# `globals().get`, not `__file__`: the pipeline loads this module as a notebook,
# and a notebook has no `__file__`.
CFG = S.silver_config(spark, globals().get("__file__"))  # noqa: F821

RAW_ISSUES = raw_name("issues")
RAW_CHANGELOG = raw_name("issue_changelog")
STATUS = table_name("status")
ISSUE_TYPES = table_name("issue_types")

ISSUE_SCD2_CHANGELOG = silver_name(S.ISSUE_SCD2_CHANGELOG)

AUDIT = list(S.AUDIT_COLUMNS)

#: Every column this table publishes, in the order the other two publish them.
PUBLISHED = list(CFG.changelog_columns)


def _representative_sources() -> dict:
    """`column -> ChangelogSource`, for the mode and the type-finishing template.

    A column may be fed by several rules - `story_points` reads a different field
    id on the mobile projects - but every rule for one column agrees on how the
    recovered string becomes a value, because that follows from the declared type.
    So one of them stands for all of them here; only the *field ids* differ, and
    those are resolved by the join below rather than in Python.
    """
    sources: dict = {}
    for source in CFG.changelog_site_sources:
        sources.setdefault(source.column, source)
    for _project, source in CFG.changelog_project_sources:
        sources.setdefault(source.column, source)
    return sources


RECOVERED = _representative_sources()

#: Split by how the changelog spells them: a whole new value per item, or one
#: element added or removed per item. The two need different replays.
SCALAR_COLUMNS = [c for c in CFG.changelog_recovered_columns if not RECOVERED[c].is_set]
SET_COLUMNS = [c for c in CFG.changelog_recovered_columns if RECOVERED[c].is_set]

#: Published, but nothing replays them. In practice this is a canonical field the
#: mapping does not resolve anywhere: its column is a typed NULL on every table,
#: and carrying the anchor's copy of it keeps that true here without a special
#: case. A column reaching this list that is *not* a typed NULL would be a bug in
#: the provenance tuples in `schema.py`, so it is worth knowing it is small.
CARRIED = [
    c
    for c in PUBLISHED
    if c not in RECOVERED
    and c not in S.CHANGELOG_IMMUTABLE_COLUMNS
    and c not in S.CHANGELOG_DERIVED_COLUMNS
    and c not in S.CHANGELOG_COMPUTED_COLUMNS
]

#: What the anchor payload has to supply: a fallback for every replayed column,
#: the two that cannot move, and the ones nothing replays.
ANCHOR_COLUMNS = list(RECOVERED) + list(S.CHANGELOG_IMMUTABLE_COLUMNS) + CARRIED

#: The timeline for one issue: the synthetic creation row, then every changelog
#: transaction oldest first. `_row_kind` breaks the tie when a change is stamped
#: at the issue's creation instant, and `history_id` is a numeric string, so it
#: is cast before ordering - lexicographically '1000' sorts before '999'.
BY_TIME = "PARTITION BY issue_id ORDER BY changed_at, _row_kind, try_cast(history_id AS BIGINT)"
CUMULATIVE = f"{BY_TIME} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
WHOLE = f"{BY_TIME} ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
FORWARD = f"{BY_TIME} ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"

#: A transaction opens a version when it moves the digest of the tracked columns,
#: and the creation row opens one because nothing precedes it.
#:
#: Deciding on the digest rather than on the *names* of the columns the changelog
#: item touched matters more than it looks. Four of the published columns are
#: derived from a reference table rather than replayed, so no changelog item is
#: ever named after one: a `tracked_columns` of `[status_category_key]` tested by
#: name would match nothing, publish one row per issue, and look exactly like a
#: working table. The digest sees the category move because the status did.
#:
#: It also gets the no-op right for free. Jira does log items that "change" a
#: field to the value it already held, and those are not states.
IS_BOUNDARY = "(_previous_state_hash IS NULL OR _previous_state_hash <> state_hash)"


# ---------------------------------------------------------------------------
# Per-column expression naming
# ---------------------------------------------------------------------------
# Intermediate columns are prefixed so they cannot collide with a canonical field
# somebody adds to the mapping later - `_state_story_points` is safe in a way
# that `state` next to 40 published columns is not.


def _new(column: str) -> str:
    return f"_new_{column}"


def _old(column: str) -> str:
    return f"_old_{column}"


def _delta(column: str) -> str:
    return f"_delta_{column}"


def _state(column: str) -> str:
    return f"_state_{column}"


def _prefix(column: str) -> str:
    return f"_prefix_{column}"


def _whole(column: str) -> str:
    return f"_all_{column}"


def _anchor(column: str) -> str:
    return f"_anchor_{column}"


# ---------------------------------------------------------------------------
# The anchor: what the issue looks like now
# ---------------------------------------------------------------------------


def anchor_frame():
    """The newest non-tombstone payload per issue, standardised.

    The replay hangs off this in both directions: it is the fallback for a column
    the changelog never mentions, and the starting point the multi-value folds
    run backwards from. Read from `raw_issues` rather than `bronze.issues` so a
    deleted issue still has one - bronze has already removed it, and an issue
    with no anchor would lose its whole history rather than gaining a tombstone.
    """
    landed = spark.read.table(RAW_ISSUES)  # noqa: F821
    newest = (
        landed.where("_op IS NULL OR _op <> 'D'")
        .selectExpr(
            "_key AS issue_id",
            "payload",
            *AUDIT,
            "row_number() OVER (PARTITION BY _key ORDER BY _seq DESC, _row_seq DESC) AS _rn",
        )
        .where("_rn = 1")
        .selectExpr("issue_id", "payload", *AUDIT)
    )
    return CFG.standardise(newest).selectExpr(
        "issue_id",
        *[f"{column} AS {_anchor(column)}" for column in ANCHOR_COLUMNS],
        *AUDIT,
    )


def deletion_frame():
    """Deleted iff the *newest* thing we hold for the issue is a tombstone.

    Byte for byte what `silver_issue_scd2` does, deliberately: the two history
    tables disagreeing about whether an issue is deleted would be worse than
    either of them being wrong.
    """
    return (
        spark.read.table(RAW_ISSUES)  # noqa: F821
        .selectExpr(
            "_key AS issue_id",
            "_op",
            "_extracted_at AS last_seen_at",
            "row_number() OVER (PARTITION BY _key ORDER BY _seq DESC, _row_seq DESC) AS _rn",
        )
        .where("_rn = 1")
        .selectExpr(
            "issue_id",
            "_op = 'D' AS issue_is_deleted",
            "CASE WHEN _op = 'D' THEN last_seen_at END AS deleted_at",
        )
    )


# ---------------------------------------------------------------------------
# The changelog, mapped onto silver columns
# ---------------------------------------------------------------------------


def changelog_items(spine):
    """Every changelog item, once, with the silver column(s) it feeds attached.

    Two joins rather than one, and the shape is the same as `00_field_map.py`'s:
    a site-wide lookup that covers every project, and an override lookup that
    *replaces* it for a named (project, field id). Replacement rather than
    addition is what carries the shadowing rule into the replay - in a project
    where `tshirt_size` claims `customfield_11016`, an item on that field must
    not also be replayed into `story_points` and parsed as a double.

    One item can feed several columns: a status transition feeds `status_id` and
    `status_name`, and `sprint_ids` and `sprint_names` read the two halves of one
    sprint item. That is the join fanning out, not a duplicate.
    """
    raw = spark.read.table(RAW_CHANGELOG)  # noqa: F821
    # The extractor re-lands an issue's whole changelog every time it touches the
    # issue, so most of the table is repeats. The newest snapshot per issue is
    # the complete history; older ones are prefixes of it.
    latest = raw.groupBy("_parent_key").agg(sql_max("_seq").alias("_seq"))
    items = (
        raw.join(latest, ["_parent_key", "_seq"], "inner")
        .selectExpr(
            "_parent_key AS issue_id",
            f"{v('historyId')} AS history_id",
            f"{v('itemIndex', 'int')} AS item_index",
            f"{ts_epoch_or_iso('created')} AS changed_at",
            f"{v('author.accountId')} AS author_account_id",
            f"{v('author.displayName')} AS author_display_name",
            f"{S.changelog_field_id_sql(v('fieldId'), v('field'))} AS field_id",
            f"{v('from')} AS from_value_id",
            f"{v('fromString')} AS from_value",
            f"{v('to')} AS to_value_id",
            f"{v('toString')} AS to_value",
        )
        # An item with no date cannot be placed in the timeline. Dropping it is
        # the honest outcome: ordering it anywhere would move a real transition
        # to a time it did not happen at.
        .where("changed_at IS NOT NULL AND field_id IS NOT NULL")
        # `inner`, so an issue whose payload we never landed contributes nothing:
        # there would be no anchor to replay it against.
        .join(spine, ["issue_id"], "inner")
    )

    site = spark.createDataFrame(  # noqa: F821
        [(s.field_id, s.column, s.side) for s in CFG.changelog_site_sources],
        "field_id string, silver_column string, side string",
    )
    overrides = spark.createDataFrame(  # noqa: F821
        [(p, s.field_id, s.column, s.side) for p, s in CFG.changelog_project_sources],
        "project_key string, field_id string, silver_column string, side string",
    )
    claimed = overrides.selectExpr("project_key", "field_id").distinct()

    mapped = items.join(overrides, ["project_key", "field_id"], "inner").unionByName(
        items.join(claimed, ["project_key", "field_id"], "left_anti").join(
            site, ["field_id"], "inner"
        )
    )
    return mapped.selectExpr(
        "issue_id",
        "history_id",
        "item_index",
        "changed_at",
        "author_account_id",
        "author_display_name",
        "silver_column",
        # Jira writes the machine value in from/to and the display value in the
        # *String pair. Which one this column wants was decided in `schema.py`.
        f"CASE WHEN side = '{S.SIDE_ID}' THEN from_value_id ELSE from_value END AS old_text",
        f"CASE WHEN side = '{S.SIDE_ID}' THEN to_value_id ELSE to_value END AS new_text",
    )


def transactions(items):
    """One row per (issue, changelog transaction), wide.

    Jira groups the items a single edit produced under one `historyId`, and that
    grouping is the right grain for a version: somebody who changed the status
    and the assignee in one action made one change, not two. Collapsing to it
    here also means the window below runs over transactions rather than items.
    """
    aggregates = []
    for column in SCALAR_COLUMNS:
        touched = f"CASE WHEN silver_column = '{column}' THEN named_struct"
        # The struct is the marker: it is non-NULL whenever an item touched this
        # column, *including* an item that set the column to NULL. Reading the
        # bare value could not tell "cleared" from "not mentioned".
        aggregates.append(f"max({touched}('v', new_text) END) AS {_new(column)}")
        aggregates.append(f"max({touched}('v', old_text) END) AS {_old(column)}")
    for column in SET_COLUMNS:
        aggregates.append(
            f"array_sort(collect_list(CASE WHEN silver_column = '{column}' "
            "THEN named_struct('i', item_index, 'e', coalesce(new_text, old_text), "
            f"'a', new_text IS NOT NULL) END)) AS {_delta(column)}"
        )
    aggregates += [
        "max(author_account_id) AS changed_by_account_id",
        "max(author_display_name) AS changed_by_display_name",
        "array_sort(array_distinct(collect_list(silver_column))) AS _changed_here",
    ]
    return (
        items.groupBy("issue_id", "history_id", "changed_at")
        .agg(*[expr(a) for a in aggregates])
        .selectExpr("*", "1 AS _row_kind")
    )


def creation_rows(anchor):
    """One empty transaction per issue, dated `created_at`.

    Every issue gets a version 1 whether or not it was ever edited, and this is
    how: a row that touches nothing, ordered first, so the replay evaluates every
    column with an empty history in front of it - which is the state the issue was
    created in. That falls out of the same expressions rather than needing its own
    branch, and it is also what gives an issue with no changelog at all its single
    row.
    """
    return anchor.selectExpr(
        "issue_id",
        "CAST(NULL AS STRING) AS history_id",
        f"{_anchor('created_at')} AS changed_at",
        *[f"CAST(NULL AS STRUCT<v: STRING>) AS {_new(c)}" for c in SCALAR_COLUMNS],
        *[f"CAST(NULL AS STRUCT<v: STRING>) AS {_old(c)}" for c in SCALAR_COLUMNS],
        *[
            f"CAST(NULL AS ARRAY<STRUCT<i: INT, e: STRING, a: BOOLEAN>>) AS {_delta(c)}"
            for c in SET_COLUMNS
        ],
        f"{_anchor('creator_account_id')} AS changed_by_account_id",
        "CAST(NULL AS STRING) AS changed_by_display_name",
        "CAST(array() AS ARRAY<STRING>) AS _changed_here",
        "0 AS _row_kind",
    )


# ---------------------------------------------------------------------------
# Replaying one column
# ---------------------------------------------------------------------------


def scalar_state_sql(column: str) -> str:
    """Where the value of a scalar column at this transaction comes from.

    Three answers, in order: the newest item at or before here; failing that the
    `from` of the very first item, which is what the column held before anybody
    touched it; failing that there were no items at all and the anchor is right
    for the whole of history.
    """
    return (
        f"coalesce(last_value({_new(column)}) IGNORE NULLS OVER ({CUMULATIVE}), "
        f"         first_value({_old(column)}) IGNORE NULLS OVER ({WHOLE})) AS {_state(column)}"
    )


def scalar_value_sql(column: str) -> str:
    source = RECOVERED[column]
    recovered = source.typed_sql(f"{_state(column)}.v")
    return (
        f"CASE WHEN {_state(column)} IS NULL THEN {_anchor(column)} "
        f"     ELSE {recovered} END AS {column}"
    )


def set_value_sql(column: str) -> str:
    """The multi-value fold: backwards to the beginning, then forwards to here.

    `_all_x` is every add and remove the issue ever saw for this column and
    `_prefix_x` the ones up to and including this transaction, both already in
    order. Un-applying the first from the anchor gives the set the issue was
    created with; re-applying the second walks it forward. An issue with no items
    for this column skips both folds and keeps the anchor exactly, NULL included -
    `array_union` would have turned "never set" into an empty list.
    """
    initial = (
        f"aggregate(reverse({_whole(column)}), "
        f"          array_sort(coalesce({_anchor(column)}, CAST(array() AS ARRAY<STRING>))), "
        "          (a0, d0) -> CASE WHEN d0.e IS NULL THEN a0 "
        "                           WHEN d0.a THEN array_except(a0, array(d0.e)) "
        "                           ELSE array_union(a0, array(d0.e)) END)"
    )
    forward = (
        f"aggregate({_prefix(column)}, {initial}, "
        "          (a1, d1) -> CASE WHEN d1.e IS NULL THEN a1 "
        "                           WHEN d1.a THEN array_union(a1, array(d1.e)) "
        "                           ELSE array_except(a1, array(d1.e)) END, "
        "          a2 -> array_sort(a2))"
    )
    return (
        f"CASE WHEN size({_whole(column)}) = 0 THEN {_anchor(column)} "
        f"     ELSE {forward} END AS {column}"
    )


# ---------------------------------------------------------------------------
# The table
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=ISSUE_SCD2_CHANGELOG,
    comment=(
        "One row per distinct tracked state per issue, replayed from Jira's own "
        "changelog rather than from the payloads we landed - so it sees transitions "
        "that happened between extractor runs, which "
        f"{silver_name(S.ISSUE_SCD2)} cannot. Which columns open a version is "
        "`scd2.tracked_columns` in the environment's mapping file, shared with that "
        "table; changes to untracked columns are carried into the next version rather "
        "than opening one. Columns Jira keeps no history for - `payload`, the comment, "
        "watch, vote and subtask counts, the aggregate rollups and `project_name` - are "
        f"not published here; read {silver_name(S.ISSUE_SCD2)} for those."
    ),
    cluster_by=["project_key", "issue_id"],
)
@dp.expect("interval_starts", "valid_from_at IS NOT NULL")
@dp.expect("interval_is_ordered", "valid_to_at IS NULL OR valid_to_at >= valid_from_at")
def issue_scd2_changelog():
    anchor = anchor_frame()
    # The canonical mapping is scoped by project, so the replay needs to know
    # which project each issue is in before it can decide what a custom field id
    # means there.
    spine = anchor.selectExpr("issue_id", f"{_anchor('project_key')} AS project_key")

    timeline = transactions(changelog_items(spine)).unionByName(creation_rows(anchor))

    # The replay itself: every column's value at every transaction, in one
    # projection. Everything from here to the version numbering is a window over
    # the same `PARTITION BY issue_id ORDER BY <time>`, so it costs one shuffle
    # and one sort between them rather than one each.
    replayed = timeline.selectExpr(
        "issue_id",
        "history_id",
        "changed_at",
        "_row_kind",
        "changed_by_account_id",
        "changed_by_display_name",
        "_changed_here",
        *[scalar_state_sql(c) for c in SCALAR_COLUMNS],
        *[f"flatten(collect_list({_delta(c)}) OVER ({CUMULATIVE})) AS {_prefix(c)}"
          for c in SET_COLUMNS],
        *[f"flatten(collect_list({_delta(c)}) OVER ({WHOLE})) AS {_whole(c)}"
          for c in SET_COLUMNS],
    )

    values = replayed.join(anchor, ["issue_id"], "inner").selectExpr(
        "issue_id",
        "history_id",
        "changed_at",
        "_row_kind",
        "changed_by_account_id",
        "changed_by_display_name",
        "_changed_here",
        *[scalar_value_sql(c) for c in SCALAR_COLUMNS],
        *[set_value_sql(c) for c in SET_COLUMNS],
        *[f"{_anchor(c)} AS {c}" for c in S.CHANGELOG_IMMUTABLE_COLUMNS],
        *[f"{_anchor(c)} AS {c}" for c in CARRIED],
        *AUDIT,
    )

    # The two attributes that are properties of a status or an issue type rather
    # than of the issue. Joined on the *reconstructed* id, so they follow the
    # replay: a row whose status_id is the one it held in March reports March's
    # category, not today's.
    status = spark.read.table(STATUS).selectExpr(  # noqa: F821
        "status_id", "status_category_key", "status_category_name"
    )
    issue_types = spark.read.table(ISSUE_TYPES).selectExpr(  # noqa: F821
        "issue_type_id", "hierarchy_level AS issue_type_hierarchy_level", "is_subtask"
    )
    enriched = values.join(status, ["status_id"], "left").join(
        issue_types, ["issue_type_id"], "left"
    )

    # `status_changed_at` is Jira's statuscategorychangedate: the last time the
    # *category* moved, not the status. Computed over transactions rather than
    # over versions, so it stays right even when nothing about status is tracked.
    categorised = enriched.selectExpr(
        "*",
        f"lag(status_category_key) OVER ({BY_TIME}) AS _previous_category",
        f"row_number() OVER ({BY_TIME}) AS _transaction_seq",
    )
    dated = categorised.selectExpr(
        "*",
        "last_value(CASE WHEN status_category_key <=> _previous_category "
        "                     AND _transaction_seq > 1 THEN NULL "
        "                ELSE changed_at END) IGNORE NULLS "
        f"  OVER ({CUMULATIVE}) AS status_changed_at",
    )

    # Every column now holds its value at this transaction, so the digest of the
    # tracked ones says whether this transaction is a state or not.
    hashed = dated.selectExpr("*", f"{CFG.changelog_state_hash_sql} AS state_hash")
    compared = hashed.selectExpr(
        "*", f"lag(state_hash) OVER ({BY_TIME}) AS _previous_state_hash"
    )

    # An untracked change opens no version, so its effects first surface at the
    # next tracked one. `_lands_at` is that transaction, and it is what lets a
    # version's `changed_columns` list everything it absorbed rather than only
    # what Jira logged at its own instant.
    located = compared.selectExpr(
        "*",
        f"first_value(CASE WHEN {IS_BOUNDARY} "
        "             THEN named_struct('t', changed_at, 'h', history_id) END) "
        f"  IGNORE NULLS OVER ({FORWARD}) AS _lands_at",
    )
    accumulated = located.selectExpr(
        "*",
        "array_sort(array_distinct(flatten(collect_list(_changed_here) "
        "  OVER (PARTITION BY issue_id, _lands_at)))) AS changed_columns",
    )

    # Everything above ran over every transaction. Only now do the untracked ones
    # drop out, their effects already folded into the rows that remain.
    numbered = accumulated.where(IS_BOUNDARY).selectExpr(
        "*",
        f"row_number() OVER ({BY_TIME}) AS version_number",
        "changed_at AS valid_from_at",
    )
    intervals = numbered.selectExpr(
        "*",
        "lead(valid_from_at) OVER (PARTITION BY issue_id ORDER BY version_number) "
        "AS _next_valid_from_at",
    )

    return intervals.join(deletion_frame(), ["issue_id"], "left").selectExpr(
        "issue_id",
        # `updated_at` is the timestamp of the newest change this row reflects,
        # which is the instant the version opened. Jira's own `updated` also moves
        # for comments and worklogs, which leave no changelog item, so it is the
        # nearest honest answer rather than the same number.
        *[("valid_from_at AS updated_at" if c == "updated_at" else c) for c in PUBLISHED],
        "version_number",
        "valid_from_at",
        "coalesce(_next_valid_from_at, "
        "         CASE WHEN issue_is_deleted THEN deleted_at END) AS valid_to_at",
        "_next_valid_from_at IS NULL "
        "  AND NOT coalesce(issue_is_deleted, false) AS is_current",
        "_next_valid_from_at IS NULL "
        "  AND coalesce(issue_is_deleted, false) AS is_deleted",
        # Every column Jira logged a change for since the previous version,
        # tracked or not. Empty on version 1, which nothing changed into, and
        # never naming a derived column - `status_category_key` moves because
        # `status_id` did, and it is `status_id` the changelog names.
        "changed_columns",
        "changed_by_account_id",
        "changed_by_display_name",
        "history_id AS change_history_id",
        "state_hash",
        # The extractor run that produced the anchor, not one per version: a
        # replayed state was never landed by a run of its own.
        *AUDIT,
    )
