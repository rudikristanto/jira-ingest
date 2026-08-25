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
    one - which is also what lets a declared correction *merge* two versions, see
    below.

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

What a full refresh costs when a Jira field moved
-------------------------------------------------
The refresh above replays every payload bronze ever landed through *today's*
mapping - which is exactly what makes a mapping edit dangerous after a Jira admin
consolidates a custom field. Simplify the file to name only the new field id and
the replay reads it out of payloads that never carried it: the column is NULL
across the whole pre-migration history, and on this table the digest goes with it,
so the *versions* are lost too. `effective_from`/`effective_until` on the old rule
are what make the refresh safe - each payload resolves through the rule that was
in force when it was read. See `fieldmap`, rule 4.

Three consequences of that, none of them obvious:

* **A boundary is not automatically a version.** The digest moves only if the two
  field ids hold *different values* for that issue. A migration that copies the
  values across resolves identically on both sides and opens nothing at all. One
  that does not is a genuine change in what we observed, and a version is the
  honest answer.
* **A version opened by a boundary is dated from when we saw it**, not from
  business time. The payload that crosses the boundary is a re-*observation*, not
  an edit, so its `updated` has not moved; dating the new version from it would
  give the version it closes an interval of zero width - a state valid at no
  point in time. So a state keeps business time while business time falls inside
  the epoch that produced it, and falls back to `_extracted_at` when it does not.
  `SilverConfig.state_dated_at_sql` is the expression, `SEQUENCE` below is where
  it lands, and `docs/scd2-intervals.md` is the worked example. A dormant issue
  therefore changes value in this table on the day we re-read it, which is also
  the day we learned of the change; the first real edit after the cutover puts
  business time straight back.
* **`silver_issue_current` stays mixed, and that is correct.** Each merged row
  carries the values computed from *its own* payload's `_extracted_at`, and
  incremental extraction never re-lands an issue nobody edited. So after a cutover
  a dormant issue keeps resolving through the retired rule - reading the field
  that payload actually carried, which is the best answer available for it. No
  silver refresh changes that, because it replays the same payloads; only a full
  re-*extract* (`extract/full.py`) gives those issues a post-migration payload to
  standardise.

Correcting a value Jira got wrong
---------------------------------
The section above is about a field *moving*. The other half of the same problem
is a field being *wrong*: an issue created against a misspelled team name, thirty
days of payloads carrying it, and then a Jira admin fixing the field. That fix
repairs `silver_issue_current` on the next ordinary run - it publishes the newest
payload, and the newest payload is now right - and cannot repair this table,
which records what we observed and what we observed was wrong.

`restatement/<env>.yml` is where the correction is declared, and
`jira_lakehouse.silver.restatement` is what it becomes: one more pass of
`selectExpr` inside `CFG.standardise`, after the canonical columns and before
`state_hash`. So the correction reaches both issue tables, and on this one it
reaches every payload bronze holds.

What that does to the row set is the part worth knowing:

* **A correction can *remove* a version.** The digest is taken after the
  correction, so the thirty pre-fix payloads and the first post-fix one now
  produce the same `state_hash`, `track_history_column_list` opens nothing at the
  boundary, and the two intervals merge into one keeping the earlier
  `valid_from_at`. That is the point of the feature: the version that recorded a
  Jira *edit* rather than a business change stops existing.
* **Only for a tracked column.** The digest reads
  `issue_scd2.tracked_columns`, so correcting a column outside that list changes
  the value on both tables and merges nothing. The mapping-error table says so at
  `info` when it happens.
* **It needs the same full refresh a mapping edit needs**, and for the same
  reason: only a replay re-standardises payloads already merged.
* **`payload` keeps the original value on purpose**, so the row carries both the
  correction and the evidence for it - and deleting the entry and refreshing
  again puts the observed history back, versions and all.
* **A bounded correction is a boundary like any other.** `effective_from` /
  `effective_until` on a `restatements:` entry are the same two keys over the
  same `_extracted_at` as a `sources:` rule's, so they date a version the same
  way - see `SilverConfig.state_boundaries`, which reads both files. It matters
  when the bound is set a run early or a run late and the correction opens a
  version instead of merging one: without this, that version and the one it
  closes would both have zero width and the mis-set date would leave no trace
  anybody could see.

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
both - `(_seq, _row_seq)` first, which is landing order and decides the merge,
then `SilverConfig.state_dated_at_sql` as `at`, which is the timestamp the
interval is published from. Where neither configuration file bounds anything that
property *is* `coalesce(updated_at, _extracted_at)`, so the paragraphs below
describe the whole of it; the boundary case is the section above and
`docs/scd2-intervals.md`.

Ordering on business time would be wrong for the reason `silver.sources` gives:
Jira's search index is eventually consistent, so a payload's own `updated` cannot
decide which of two payloads we saw last - and a tombstone has no `updated` at
all. Dating in extractor-run coordinates would answer no point-in-time question.
The struct keeps both, at the cost of `__START_AT` being a struct, which is why
the table people query is a view over the streaming one rather than the streaming
one itself. That view is a pure projection: no window, no join, no shuffle.

Because the fields are ordered that way, an interval can start before the one it
replaced ended - a tombstone dated when we learned of the delete, then the issue
re-landing with an `updated` from before it. The overlap is the price of the
heal below, and it is bounded by how stale the recovered payload was. It is also
the only thing `interval_is_ordered` can now report: the *equal* case is removed
by the view rather than warned about, so a violation there means one thing.

A tombstone carries no payload and therefore no `updated`, so its sequence dates
from `_extracted_at` - the instant we learned the issue was gone. A delete
closes the interval there.

Deletes arrive as tombstone rows (`_op = 'D'`) written by the audit sweep in
`extract/audit.py`, off the `ISSUE_DELETE` records in Jira's own audit log. On the
current table `apply_as_deletes` removes the row; on the SCD2 table it closes the
open interval and leaves the history in front of it. Because the sequence *leads*
with extraction order, a tombstone written in error still heals itself: the next
incremental run re-lands the issue with a higher `_seq`, and AUTO CDC re-inserts
it on one table and opens a new version on the other - whatever `updated` the
recovered payload happens to carry. That is also why the audit sweep runs *after*
the issue extraction within a run - see `extract.cli.extract` - so a stale search
hit can never outrank the tombstone for the same issue.

What the SCD2 table is, and is not
----------------------------------
It is **observed** state history, at extraction granularity. If a tracked column
changed twice between two hourly runs, only the later value was ever visible to
us, and the table shows one version rather than two. That is a property of
snapshot-based history and no amount of window function fixes it.

It publishes **no interval of zero width**. A state that ended at the instant it
began was valid at no point in time, so the `as of` predicate this table exists
for could never return it; the ones a configuration boundary used to produce are
now dated properly instead, and anything left - a tracked field Jira moved
without moving `updated` - is filtered out by the view. The timeline stays
contiguous either way, because the version before an empty one ends exactly where
the version after it begins.

So `silver_issue_scd2` answers "what did this issue look like on 3 March, as far
as we ever saw it". It carries every column, including `payload`, so a whole row
can be reconstructed at a point in time - at the granularity the extraction
schedule gave us, and no finer.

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
#:
#: The tail is no longer only traceability. `_extracted_at` rides in it, and where
#: `conf/<env>.yml` bounds a rule with `effective_from`/`effective_until` the
#: canonical column's own `CASE` reads it - so narrowing this tuple past that
#: column stops being a cosmetic choice. `SilverConfig.standardise` refuses it
#: outright rather than letting Spark raise on a column nobody wrote.
CDC_AUDIT = ("_op", *S.AUDIT_COLUMNS)


def expect_observed_at(fn):
    """Warn if a payload arrives with no `_extracted_at`, when a published value reads it.

    Conditional, because the expectation is only meaningful when a window exists.
    With no bounded rule and no bounded correction the column is pure
    traceability and a NULL costs nothing; with either, a NULL makes every window
    predicate NULL, the branch is skipped, and the row silently takes the `ELSE`.
    For a mapping rule that is the *post*-cutover field id applied to a payload of
    unknown vintage; for a restatement it is the uncorrected value on a payload
    the correction was written for. Both are the one wrong answer these features
    can produce without saying anything, so it says something.

    `reads_observed_at` covers both files, because the two are one question here:
    what makes the check worth running is that something published is *computed*
    from this column rather than merely stamped with it.

    A warning rather than `expect_or_drop`: the row is still the best record of
    that issue we have, and every other column on it is right. Dropping it would
    trade a wrong story-point value for a missing issue.
    """
    if not CFG.reads_observed_at:
        return fn
    return dp.expect("observed_at_present", f"{S.OBSERVED_AT} IS NOT NULL")(fn)

#: When this state began, and - via the leading pair - which payload we saw last.
#:
#: `sequence_by` does two jobs: it *orders* the merge, and it *becomes*
#: `__START_AT` / `__END_AT`. Those want different answers, so this carries both,
#: and the order of the fields decides which job wins where a struct compares
#: field by field.
#:
#: Landing order leads. `_seq` is constant per extractor run and `_row_seq`
#: increments within it, so the pair says which payload we saw last - the only
#: question ordering has to answer, and the one `at` cannot: a tombstone carries
#: no payload and therefore no `updated`, so it dates from `_extracted_at`, which
#: can easily be *later* than the `updated` of the issue that re-lands after it.
#: With `at` in front, that re-landed payload sorts behind its own tombstone,
#: AUTO CDC discards it as out-of-order history, and the issue stays deleted on
#: this table while `silver_issue_current` - sequenced on landing order alone -
#: brings it back. The two tables would then disagree about whether the issue
#: exists, permanently.
#:
#: `at` still trails, and is still what the interval is published from:
#: `__START_AT`.at and `__END_AT`.at are read by name in `issue_scd2` below, so
#: the dates are business time however the fields are arranged. It also breaks
#: the ties landing order leaves, which is a real case - the same issue can land
#: twice in one run where two windows share a seam.
#:
#: `CFG.state_dated_at_sql` rather than `coalesce(updated_at, _extracted_at)`
#: written out here, because business time alone cannot date a version that a
#: *configuration* boundary opened - the crossing payload is a re-observation and
#: its `updated` has not moved. With nothing bounded in either file the property
#: returns exactly that `coalesce` and this is the expression it always was.
SEQUENCE = struct(
    col("_seq").alias("seq"),
    col("_row_seq").alias("row_seq"),
    expr(CFG.state_dated_at_sql).alias("at"),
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
@expect_observed_at
def issue_changes():
    """Every landed payload, standardised, as a stream into the CDC flow.

    Standardising here rather than after the merge is what lets one set of column
    definitions serve both issue tables. It also means a tombstone - which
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
@dp.expect("state_is_dated", f"{CFG.state_dated_at_sql} IS NOT NULL")
@expect_observed_at
def issue_states():
    """The same stream, digested, on its way into the SCD2 flow.

    `state_hash` is the only column the flow tracks history on, so this projection
    is where "what counts as a state" is decided - one row-local expression over
    `issue_scd2.tracked_columns`, evaluated as the payload arrives.

    The expectation is on the sequence rather than on a business column, because
    a row whose sequence is NULL is the one failure AUTO CDC cannot report: it
    would sort ahead of every real state and be silently ignored. It replaces the
    old `interval_starts` check on the output, and catches the same thing earlier.

    It tests `CFG.state_dated_at_sql` itself, not the `coalesce` inside it, so it
    stays the check it says it is however the file bounds things. The two agree
    today - outside every window the floor is NULL, the row keeps business time,
    and the whole expression is NULL exactly when both timestamps are - and a
    check that quietly stopped tracking the value it guards would be worth less
    than the characters it costs.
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
        "just a column. So does an entry in restatement/<env>.yml, which asserts a "
        "corrected value for a column and can therefore merge the two versions either "
        "side of a Jira fix into one - see silver_restatement. "
        "State history is at extraction granularity: a tracked column that moved "
        "twice between two runs shows one version, not two."
    ),
    cluster_by=["project_key", "issue_id"],
)
@dp.expect("interval_starts", "valid_from_at IS NOT NULL")
# The interval is *dated* from business time while the merge is *ordered* by
# landing order, so this fires if a payload ever lands with an `updated` older
# than the state it replaces - which should not happen, since every payload is
# Jira's current answer at read time. A violation here is the signal that the
# assumption broke; before, the same payload was silently discarded as
# out-of-order history and there was nothing to see.
#
# Strictly greater, not `>=`, now that the filter below removes the equal case:
# what reaches here is the *overlap* the tombstone heal can produce and nothing
# else, so a violation means one thing rather than two.
@dp.expect("interval_is_ordered", "valid_to_at IS NULL OR valid_to_at > valid_from_at")
def issue_scd2():
    """The states table with the interval unwrapped. A projection and nothing else.

    Every expression here is row-local, so this costs a scan and no shuffle - which
    is the whole reason `version_number` and the rest were dropped rather than
    rebuilt here. See the module docstring for what went and how to get it back.
    """
    states = spark.read.table(ISSUE_SCD2_STATES).selectExpr(  # noqa: F821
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
    # A state that ended at the instant it began was valid at no point in time,
    # so no `as of` query could return it and dropping it leaves the timeline
    # exactly as contiguous as it was: the version before ends where the version
    # after begins, which is the same instant twice. `state_dated_at_sql` already
    # gives every version a configuration boundary opened a real width, so what
    # survives to be filtered here is the case nothing row-local can foresee - a
    # tracked field that moved in Jira without `updated` moving with it.
    return states.where("valid_to_at IS NULL OR valid_to_at <> valid_from_at")
