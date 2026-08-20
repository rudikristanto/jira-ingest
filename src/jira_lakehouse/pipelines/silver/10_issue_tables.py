"""The two issue tables built from the payloads bronze landed.

``silver_issue_current`` - one row per issue id
    The standardised current state, and the spine every other silver dataset
    joins. SCD Type 1 via `AUTO CDC`, keyed on the numeric issue **id**, never the
    key: Jira issue keys change when an issue is moved between projects, and ids
    do not.

``silver_issue_scd2`` - one row per distinct tracked state per issue
    The same columns plus a validity interval. SCD Type 2 via `AUTO CDC` over the
    same stream, tracking history on the state digest alone, so a payload whose
    tracked columns are unchanged updates the open row rather than opening a new
    one.

Both carry the same columns, from the same definitions in
`jira_lakehouse.silver.schema`: Jira's system fields, the canonical custom fields
named in `conf/<env>.yml`, and bronze's verbatim `payload` for everything neither
of those named.

Both of these stream, and what that costs
-----------------------------------------
Neither issue table is a materialized view. `silver_issue_current` is an SCD1
`AUTO CDC` target and `silver_issue_scd2` an SCD2 one, both fed by a
`readStream` over `bronze_issues`, so each update does work proportional to what
arrived rather than to everything ever landed. On the SCD2 table that is the
difference between a window over every payload the extractor ever wrote and a
merge of the handful from this run.

The price is the same for both and **sharper on the SCD2 table**: a change to
`conf/<env>.yml` needs a full refresh. On `silver_issue_current` a stale mapping
means a new canonical column is NULL on every row already merged - wrong in one
column, and visibly so. On `silver_issue_scd2` the mapping feeds `state_hash`,
and `state_hash` is what decides where one version ends and the next begins, so a
stale mapping makes the **row set** wrong rather than a column. Any edit to
`issue_scd2.tracked_columns` does the same. Edit the mapping, deploy,
full-refresh both.

Why AUTO CDC and not a window over the stream
---------------------------------------------
The interval is the reason. `valid_to_at` and `is_current` are retroactive edits
to a row that was already written - a row cannot know as it is appended that it
will one day be closed - and a streaming flow appends and never revises. AUTO CDC
is the one mechanism here that merges rather than appends, so it is that or a full
recompute; there is no third shape that publishes an interval.

`track_history_column_list=["state_hash"]` is what carries `tracked_columns`
across. The digest already means "a distinct state", so tracking history on it
alone reproduces the old `lag(state_hash)` filter exactly: a tracked change moves
the digest and opens a version, an untracked one leaves it and updates the open
row in place.

That in-place update is the one behavioural change worth knowing about. An
untracked column on a **closed** interval now shows its value as the state
*ended* rather than as it began. With `tracked_columns: ["*"]` the untracked set
is `payload` and the audit tail, so this reads as "the last payload that produced
this state" instead of the first. Narrow the tracked list and it reaches further.

How a state is dated
--------------------
`sequence_by` does two jobs at once: it orders the merge **and** it becomes
`__START_AT` / `__END_AT`. Those want different answers here, so it is a struct of
both - `coalesce(updated_at, _extracted_at)` first, for the interval, then
`(_seq, _row_seq)` to break ties in landing order.

Sequencing on business time alone would be wrong for the reason `silver.sources`
gives: Jira's search index is eventually consistent, so a payload's own `updated`
cannot decide which of two payloads we saw last. Sequencing on landing order
alone would date the interval in extractor-run coordinates, which answers no
point-in-time question at all. The struct keeps both - at the cost of `__START_AT`
being a struct, which is why the table people query is a view over the streaming
one rather than the streaming one itself. That view is a pure projection: no
window, no join, no shuffle.

A tombstone carries no payload and therefore no `updated`, so its sequence dates
from `_extracted_at` - the same timestamp the old `deletion_state` join used for
`deleted_at`. A delete still closes the interval at exactly the instant it did
before.

Deletes arrive as tombstone rows (`_op = 'D'`) written by the audit sweep in
`extract/audit.py`, off the `ISSUE_DELETE` records in Jira's own audit log. On the
current table `apply_as_deletes` removes the row; on the SCD2 table it closes the
open interval and leaves the history in front of it. Because the sequence ends in
extraction order, a tombstone written in error still heals itself: the next
incremental run re-lands the issue with a higher sequence, and AUTO CDC re-inserts
it on one table and opens a new version on the other. That is also why the audit
sweep runs *after* the issue extraction within a run - see `extract.cli.extract` -
so a stale search hit can never outrank the tombstone for the same issue.

What the SCD2 table is, and is not
----------------------------------
It is **observed** state history, at extraction granularity. If a tracked column
changed twice between two hourly runs, only the later value was ever visible to
us, and the table shows one version rather than two. That is a property of
snapshot-based history and no amount of window function fixes it.

So the histories silver publishes are for different questions, and it is worth
being blunt about which is which:

* "what did this issue look like on 3 March" - `silver_issue_scd2`. It carries
  every column, including `payload`, so you can reconstruct a whole row at a
  point in time - as far as we ever saw it.
* "what did it look like on 3 March, *exactly*" - `silver_issue_scd2_changelog`
  (`15_issue_scd2_changelog.py`). Same shape, replayed from Jira's changelog
  instead, so the runs we did not make do not matter. It publishes fewer columns,
  because the changelog covers fewer.
* "when exactly did the due date move, and who moved it" - `silver_issue_change`,
  built from the same changelog at transaction grain rather than state grain.

What this table no longer publishes
-----------------------------------
`version_number`, `is_deleted`, `is_extrapolated_start` and `state_observed_at`
were each a window over an issue's whole history, and AUTO CDC computes none of
them. They were dropped rather than rebuilt in the view on top, because a window
there would put back the shuffle this shape exists to remove.

* **`version_number`** - order by `valid_from_at`. The intervals are contiguous,
  so the ordinal is a `row_number()` away for a query that wants one.
* **`is_deleted`** - never really a property of a version. A deleted issue has
  *no* open row, so `NOT EXISTS (... WHERE is_current)` answers it at issue grain,
  and `silver_issue_current` answers it by absence.
* **`is_extrapolated_start`**, and with it the backdating of version 1 to
  `created_at`. Version 1 now starts when we first observed the issue, not when
  Jira created it, so during a backfill "as of" queries return nothing for the
  window in front of an issue's first extraction. `created_at` is on every row, so
  the gap is still visible - `valid_from_at > created_at` on the earliest version
  - it is simply no longer filled in.
* **`state_observed_at`** - identical to `valid_from_at` once the backdate is
  gone, and a duplicate column is worse than none.

`silver_issue_scd2_changelog` still publishes `version_number` and `is_deleted`.
It is a materialized view computing its own history from Jira's changelog, so the
windows cost it nothing extra, and its version 1 is a synthetic creation row dated
from `created_at` - genuinely the issue's first state rather than an extrapolation
from the first payload we landed, which is why it needs no
`is_extrapolated_start` either. It is the table to reach for when the exact start
of an issue's history matters.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr, struct

from jira_lakehouse.naming import bronze_namer, silver_namer
from jira_lakehouse.silver import schema as S

bronze_name = bronze_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

# `globals().get`, not `__file__`: the pipeline loads this module as a notebook,
# and a notebook has no `__file__`. It is only the off-platform fallback for
# finding `conf/<env>.yml`; on-platform `jira.field_map_path` is set.
CFG = S.silver_config(spark, globals().get("__file__"))  # noqa: F821

BRONZE_ISSUES = bronze_name("issues")

ISSUE_CURRENT = silver_name(S.ISSUE_CURRENT)
ISSUE_SCD2 = silver_name(S.ISSUE_SCD2)
ISSUE_SCD2_STATES = silver_name(S.ISSUE_SCD2_STATES)

#: System columns then canonical columns, in a fixed order, so the tables agree
#: column for column and a `UNION` between them works.
STANDARD = list(CFG.standard_columns)
AUDIT = list(S.AUDIT_COLUMNS)

#: The audit tail with `_op` in front of it. Only the CDC flows' source views use
#: this: a flow needs the operation to decide a delete, and `except_column_list`
#: keeps it off the published tables.
CDC_AUDIT = ("_op", *S.AUDIT_COLUMNS)

#: When this state began, and - via the tail - which payload we saw last.
#:
#: `sequence_by` orders the merge *and* becomes `__START_AT` / `__END_AT`, and
#: those want different answers, so this carries both. `at` is the business
#: timestamp the interval is published from; `(seq, row_seq)` is landing order,
#: which decides ties because Jira's search index is eventually consistent and a
#: payload's own `updated` therefore cannot say which of two we saw last.
#:
#: A tombstone has no payload and so no `updated`; it dates from `_extracted_at`,
#: which is the timestamp the old `deletion_state` join published as `deleted_at`.
SEQUENCE = struct(
    expr("coalesce(updated_at, _extracted_at)").alias("at"),
    col("_seq").alias("seq"),
    col("_row_seq").alias("row_seq"),
)


# ---------------------------------------------------------------------------
# Current snapshot
# ---------------------------------------------------------------------------


# `temporary_view` is the current name; older runtimes exposed it as `dp.view`.
#
# The expectations live here, on the flow's source, rather than on the streaming
# table - `create_streaming_table` has an `expect_all` parameter in some runtimes
# and this repo does not rely on it. The catch is that a tombstone genuinely has
# no payload and therefore no `issue_key`, so an unguarded check would log a
# violation for every correctly applied delete. `_op = 'D' OR ...` exempts them,
# which also makes the assertion the more useful one: *every payload we were sent
# resolves an issue*, checked as it arrives rather than after the merge.
@dp.temporary_view(name="issue_changes")
@dp.expect("issue_key_resolves", "_op = 'D' OR issue_key IS NOT NULL")
@dp.expect("project_key_resolves", "_op = 'D' OR project_key IS NOT NULL")
def issue_changes():
    """Every landed payload, standardised, as a stream into the CDC flow.

    Standardising here rather than after the merge is what lets one set of column
    definitions serve all three issue tables. It also means a tombstone - which
    has no payload at all - arrives with every business column NULL and `_op`
    set, which is exactly what `apply_as_deletes` wants and never becomes a row.
    """
    landed = spark.readStream.table(BRONZE_ISSUES).selectExpr(  # noqa: F821
        "_key AS issue_id", "payload", *CDC_AUDIT
    )
    return CFG.standardise(landed, audit=CDC_AUDIT)


dp.create_streaming_table(
    name=ISSUE_CURRENT,
    comment=(
        "One row per Jira issue: system fields, the canonical custom fields for this "
        "environment, and the verbatim `payload` bronze landed for everything else - "
        "the ADF description, attachments, and any custom field the mapping does not "
        "claim. SCD1, keyed on the immutable numeric issue id; deleted issues are "
        "removed. A change to conf/<env>.yml needs a full refresh of this table - see "
        "the module docstring."
    ),
    cluster_by=["project_key", "issue_id"],
    # Declared rather than discovered from the flow. Seven materialized views
    # batch-read this table, and the pipeline resolves their reads during graph
    # analysis - before any flow has run - so on a schema where it has never been
    # created there is nothing to resolve them against and the first update fails
    # with TABLE_OR_VIEW_NOT_FOUND naming a table it is about to create itself.
    # Generated from the same definitions the projection uses; see
    # `SilverConfig.issue_table_ddl`.
    schema=CFG.issue_table_ddl,
)

dp.create_auto_cdc_flow(
    # The target follows the rename; `source` is the temporary view above, which
    # is not a table in the schema and so is never prefixed.
    target=ISSUE_CURRENT,
    source="issue_changes",
    keys=["issue_id"],
    # _seq is constant per extractor run; _row_seq breaks ties inside a run. No
    # business time here: SCD1 keeps one row per key and publishes no interval, so
    # landing order alone is the whole question.
    sequence_by=struct(col("_seq"), col("_row_seq")),
    apply_as_deletes=expr("_op = 'D'"),
    except_column_list=["_op"],
    stored_as_scd_type=1,
)


# ---------------------------------------------------------------------------
# Slowly changing history
# ---------------------------------------------------------------------------


# A second stream over the same bronze table rather than a second consumer of
# `issue_changes`, because the two flows want different things from it: this one
# needs `state_hash`, which the SCD1 table has no use for, and they sequence
# differently. Two streams also means two checkpoints, so the full refresh a
# mapping change forces on this side does not disturb the spine.
@dp.temporary_view(name="issue_states")
@dp.expect("state_is_dated", "coalesce(updated_at, _extracted_at) IS NOT NULL")
def issue_states():
    """The same stream, digested, on its way into the SCD2 flow.

    `state_hash` is the only column the flow tracks history on, so this projection
    is where "what counts as a state" is decided - one row-local expression over
    `issue_scd2.tracked_columns`, evaluated as the payload arrives.

    The expectation is on the sequence rather than on a business column, because
    a row whose sequence is NULL is the one failure AUTO CDC cannot report: it
    would sort ahead of every real state and be silently ignored. It replaces the
    old `interval_starts` check on the output, and catches the same thing earlier.
    """
    landed = spark.readStream.table(BRONZE_ISSUES).selectExpr(  # noqa: F821
        "_key AS issue_id", "payload", *CDC_AUDIT
    )
    standardised = CFG.standardise(landed, audit=CDC_AUDIT)
    return standardised.selectExpr("*", f"{CFG.state_hash_sql} AS state_hash")


dp.create_streaming_table(
    name=ISSUE_SCD2_STATES,
    comment=(
        f"Internal: issue states after AUTO CDC SCD2. Query `{ISSUE_SCD2}` instead - "
        "this one carries the validity interval as `__START_AT` / `__END_AT`, typed "
        "as the sequence struct rather than as the timestamps people want."
    ),
    cluster_by=["project_key", "issue_id"],
)

dp.create_auto_cdc_flow(
    target=ISSUE_SCD2_STATES,
    source="issue_states",
    keys=["issue_id"],
    sequence_by=SEQUENCE,
    # On SCD2 this closes the open interval rather than removing the row, so a
    # deleted issue keeps the history in front of its tombstone.
    apply_as_deletes=expr("_op = 'D'"),
    except_column_list=["_op"],
    stored_as_scd_type=2,
    # The digest, and nothing else. Every tracked column is already inside it, so
    # this is `issue_scd2.tracked_columns` expressed in the one place AUTO CDC
    # looks - and a change to an untracked column updates the open row in place
    # instead of opening a version nobody asked for.
    track_history_column_list=["state_hash"],
)


@dp.materialized_view(
    name=ISSUE_SCD2,
    comment=(
        "One row per distinct tracked state per issue, with a validity interval, and "
        "the verbatim `payload` that produced that state. Which columns count as a "
        f"state change is `{S.ISSUE_SCD2}.tracked_columns` in the environment's mapping "
        "file - this table's own block; the default '*' tracks every standardised "
        "column, and never `payload`. A change to that file, or to that list, needs a "
        "full refresh: it moves the state digest, so the row set goes stale and not "
        "just a column. "
        "State history is at extraction granularity - use "
        f"{silver_name(S.ISSUE_CHANGE)} for exact transition times."
    ),
    cluster_by=["project_key", "issue_id"],
)
@dp.expect("interval_starts", "valid_from_at IS NOT NULL")
@dp.expect("interval_is_ordered", "valid_to_at IS NULL OR valid_to_at >= valid_from_at")
def issue_scd2():
    """The states table with the interval unwrapped. A projection and nothing else.

    Every expression here is row-local, so this costs a scan and no shuffle - which
    is the whole reason `version_number` and the rest were dropped rather than
    rebuilt here. See the module docstring for what went and how to get it back.
    """
    return spark.read.table(ISSUE_SCD2_STATES).selectExpr(  # noqa: F821
        "issue_id",
        *STANDARD,
        # `__START_AT` and `__END_AT` are the sequence struct, so the timestamp
        # comes off its first field. An open interval has `__END_AT` NULL, and a
        # closed one was closed either by the next state or by a tombstone.
        "`__START_AT`.at AS valid_from_at",
        "`__END_AT`.at AS valid_to_at",
        "`__END_AT` IS NULL AS is_current",
        "state_hash",
        # The payload *as of this state*: the newest one that produced it, since an
        # untracked change updates the open row rather than opening a version.
        S.PAYLOAD_COLUMN,
        *AUDIT,
    )
