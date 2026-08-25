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
* **A version opened by a boundary is dated from the boundary.** The payload that
  crosses it is a re-*observation*, not an edit, so its `updated` has not moved,
  and dating the version from business time alone would give the version it closes
  a `valid_to_at` equal to its own `valid_from_at`. A version that starts and ends
  at the same instant is not merely odd, it is unreachable: the as-of predicate is
  closed at the start and open at the end, so no date is ever inside it, and the
  pre-cutover value drops out of every point-in-time answer while still sitting in
  the table. So `SilverConfig.floor_sql` raises the date to the cutover instead -
  the version genuinely began when the rule did - and the closing version gets a
  real interval ending there. `interval_is_nonempty` reports what is left.
* **`silver_issue_current` stays mixed, and that is correct.** Each merged row
  carries the values computed from *its own* payload's `_extracted_at`, and
  incremental extraction never re-lands an issue nobody edited. So after a cutover
  a dormant issue keeps resolving through the retired rule - reading the field
  that payload actually carried, which is the best answer available for it. No
  silver refresh changes that, because it replays the same payloads; only a full
  re-*extract* - clearing the issues watermark, README §9 - gives those issues a
  post-migration payload to standardise. Not `extract/full.py`, which iterates
  `SPECS` and has no issues entry: the issue family is watermarked, never
  full-refreshed.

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

How a state is dated, and how the merge is decided
-------------------------------------------------
`sequence_by` does two jobs at once: it orders the merge **and** it becomes
`__START_AT` / `__END_AT`. Those want different answers here, so it is a struct
carrying both - and because the projection below reads the published field *by
name*, they can be two separate fields rather than one overloaded one.

`order_at` leads and decides the merge. It is business time and nothing else:
`updated`, or a tombstone's `_event_at`, raised to a rule's cutover by
`floor_sql`. The extractor's own clock is deliberately absent, because a row that
fell back to it would be stamped "now", outrank every later payload of that issue,
and discard all of them silently - one undated payload would kill a key forever.
The single exception is `_op = 'D'`, where the wall clock cannot do that: a Jira
Cloud delete is permanent, so a tombstone is the last thing that ever happens to
an issue.

`(seq, row_seq)` follows and breaks the ties, which is the common comparison
rather than the rare one. The lookback exceeds the run interval, so an unedited
issue is re-read on consecutive runs carrying an identical `updated`; those tie on
`order_at` and fall through to landing order exactly as they did before.

`at` trails, is never compared, and is what `issue_scd2` projects the interval
out of. Keeping it separate is what lets the field that *orders* refuse the wall
clock while the field that *dates* still accepts it as a last resort.

What ordering on business time buys, and what it costs
------------------------------------------------------
It buys two things, both of which were bugs:

* **A stale search hit can no longer overwrite a fresher row.** Jira's JQL index
  is eventually consistent, so a run can hand back an older copy of an issue than
  the previous run did. Sequenced on landing order, the older copy won - on
  `silver_issue_current` it moved the spine backwards, and on this table it opened
  a spurious version and rewrote the open row's `payload` to the stale copy.
  Neither healed. Now it sorts behind what we hold and is discarded.
* **A delete is terminal**, which is what Jira Cloud actually offers: there is no
  restore, so a payload arriving after a tombstone is by construction a stale
  read, and it now sorts behind the tombstone that outdates it.

It costs the self-heal a tombstone written in error used to get, and that is the
part to keep in mind. `extract/audit.py` resolves an `ISSUE_DELETE` by issue
**key** - Jira Cloud does not populate `objectItem.id` for that event, so this is
the normal path and not a fallback - and a key vacated by a project move and taken
by another issue names two of them. Get it wrong and the *live* issue is
tombstoned; its `updated` does not move, so every later payload sorts behind the
tombstone too. No incremental run, no watermark reset and no full refresh recovers
it, because all three replay the same unchanged `updated`. Only a human editing
the issue in Jira does.

Three things answer that, and all three ship with the ordering rather than after
it: `_issue_id` refuses an ambiguous key and drops any candidate it has seen alive
since the delete was recorded; `_by_key` keeps every key an id ever carried, so a
vacated key has two claimants to be ambiguous *about*; and
`silver_issue_discarded` names the issues Jira still gives us that neither table
publishes, so there is something to read rather than a silence.

Deletes arrive as tombstone rows (`_op = 'D'`) written by the audit sweep in
`extract/audit.py`, off the `ISSUE_DELETE` records in Jira's own audit log. A
tombstone carries no payload and therefore no `updated`; it dates from
`_event_at`, the `created` on the audit record, which is when Jira recorded the
delete rather than when we noticed it - the two differ by however long the sweep
lagged, a run interval in steady state and up to `audit_initial_days` after an
outage. On the current table `apply_as_deletes` removes the row; on the SCD2 table
it closes the open interval and leaves the history in front of it. The sweep still
runs *after* the issue extraction within a run - see `extract.cli.extract` - which
now matters less than it did, since a stale hit no longer wins on landing order,
but it is still the cheaper way to be right.

What the SCD2 table is, and is not
----------------------------------
It is **observed** state history, at extraction granularity. If a tracked column
changed twice between two hourly runs, only the later value was ever visible to
us, and the table shows one version rather than two. That is a property of
snapshot-based history and no amount of window function fixes it.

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
#: `_event_at` rides here and is deliberately **not** in `S.AUDIT_COLUMNS`. It is
#: Jira's own clock for the event a row reports, and today only a tombstone has
#: one - so publishing it would add a column that is NULL on every row of both
#: issue tables, since a tombstone never becomes a row on either. It is needed all
#: the same: it is what dates a delete from when Jira recorded it rather than from
#: when the sweep noticed, and `except_column_list` drops it before the merge.
CDC_AUDIT = ("_op", *S.AUDIT_COLUMNS, "_event_at")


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

#: The instant a row's state is ordered by, and the one thing that decides which
#: payload wins.
#:
#: Business time, and business time only - the extractor's own clock is not in it.
#: That is the point: `_extracted_at` is `datetime.now(UTC)` at write time, so any
#: row that fell back to it would be stamped "now", outrank every later payload of
#: that issue on the leading field, and silently discard all of them. One undated
#: payload would kill a key permanently. So the wall clock is admitted on exactly
#: one branch, `_op = 'D'`, where it cannot do that: a tombstone is the last thing
#: that ever happens to an issue, since a Jira Cloud delete is permanent.
#:
#: `_event_at` is Jira's own instant for the delete, off the `created` on the
#: `ISSUE_DELETE` record. It is the honest answer for a tombstone, which carries
#: no payload and therefore no `updated`, and `_extracted_at` behind it is the
#: fallback for a record whose `created` we could not read.
#:
#: `CFG.floor_sql` raises it to the cutover where a bounded mapping rule or a
#: bounded correction is what changed the value - see `SilverConfig.floor_sql`.
#: `greatest` skips NULLs, so with nothing bounded in time it is not emitted at
#: all and this is the coalesce alone.
_BUSINESS_AT = (
    "coalesce(updated_at, _event_at, CASE WHEN _op = 'D' THEN _extracted_at END)"
)
ORDER_AT = _BUSINESS_AT if not CFG.floor_sql else f"greatest({_BUSINESS_AT}, {CFG.floor_sql})"

#: What the interval is *published* from. The same number, with one last fallback
#: so a row that somehow reaches the flow undated still carries a date rather than
#: a NULL - the expectations below drop that row first, so this is belt and
#: braces rather than a live path.
PUBLISH_AT = f"coalesce({ORDER_AT}, _extracted_at)"

#: Four fields, doing two jobs, and the order is which job wins where a struct
#: compares field by field.
#:
#: `order_at` leads, so the merge is decided by business time: a payload that
#: Jira's search index handed back stale sorts behind what we already hold and is
#: discarded rather than overwriting it, and a payload for an issue that has been
#: deleted sorts behind its own tombstone and cannot resurrect it. Landing order
#: follows and breaks the ties, which is the common case rather than the rare one:
#: the lookback exceeds the run interval, so an unedited issue is re-read on
#: consecutive runs with an identical `updated`, ties on `order_at`, and falls
#: through to `(seq, row_seq)` exactly as it did before.
#:
#: `at` trails and is never compared, because the fields in front of it are total.
#: It is there to be read by name: `__START_AT`/`__END_AT` are this whole struct,
#: and `issue_scd2` below projects `.at` out of them. Carrying it separately is
#: what lets the field that orders refuse the wall clock while the field that
#: dates still accepts it.
#:
#: What this costs, and it is not nothing: AUTO CDC discards an out-of-order
#: record silently - there is no counter and no expectation channel for it - so
#: the discards this ordering introduces are invisible. `silver_issue_discarded`
#: in `40_audit.py` is the detector that replaces the signal `interval_is_ordered`
#: used to give.
SEQUENCE = struct(
    expr(ORDER_AT).alias("order_at"),
    col("_seq").alias("seq"),
    col("_row_seq").alias("row_seq"),
    expr(PUBLISH_AT).alias("at"),
)

#: The same ordering for the SCD1 flow, minus the published date it has no use
#: for. Both flows must lead with the same field: sequenced differently, one table
#: can hold an issue the other says was deleted, permanently and with no run that
#: reconciles them.
SEQUENCE_SCD1 = struct(
    expr(ORDER_AT).alias("order_at"),
    col("_seq").alias("seq"),
    col("_row_seq").alias("row_seq"),
)

#: A payload with no business time cannot be ordered, and under the ordering above
#: it must not be guessed at either. Dropped rather than warned about: admitted, it
#: would date from `_extracted_at` and pin the issue against everything after it.
#:
#: A tombstone is exempt and must stay exempt. It has no payload and so never has
#: `updated_at`; dropping it would mean the delete is never applied, while the
#: audit watermark has already advanced past the record it came from - so the
#: delete would be lost rather than deferred.
SEQUENCE_IS_DATED = "_op = 'D' OR updated_at IS NOT NULL"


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
# Both flows sequence on the same field, so both need the same guarantee about
# it. See `SEQUENCE_IS_DATED`.
@dp.expect_or_drop("sequence_is_dated", SEQUENCE_IS_DATED)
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
    # The same leading field as the SCD2 flow, and for a reason that has nothing
    # to do with this table publishing an interval - it does not. Sequenced on
    # landing order alone while the history table sequences on business time, the
    # two disagree the first time a stale search hit arrives after a tombstone:
    # this table takes it and brings the issue back, the history table discards it
    # and leaves it dead, and no later run reconciles them. `_seq`/`_row_seq`
    # still break the ties, which is most comparisons.
    sequence_by=SEQUENCE_SCD1,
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
@dp.expect_or_drop("sequence_is_dated", SEQUENCE_IS_DATED)
@expect_observed_at
def issue_states():
    """The same stream, digested, on its way into the SCD2 flow.

    `state_hash` is the only column the flow tracks history on, so this projection
    is where "what counts as a state" is decided - one row-local expression over
    `issue_scd2.tracked_columns`, evaluated as the payload arrives.

    The expectation is on the sequence rather than on a business column, because
    a row whose sequence cannot be trusted is the one failure AUTO CDC cannot
    report. It used to be a warning that the sequence was not NULL; it is now a
    drop, and it tests `updated_at` rather than the coalesce over it. Both changes
    follow from business time leading the struct: the old check passed on exactly
    the row that is now dangerous - a payload with no `updated` but an
    `_extracted_at`, which resolves to the extractor's wall clock and outranks
    every payload of that issue that comes after it.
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
# Not `valid_to_at >= valid_from_at`, which this used to assert and which the
# ordering above now makes unfalsifiable: a record only merges if it sorts after
# what it replaces, and `order_at` leads, so the interval cannot run backwards.
# What is still reachable is an interval of zero length - a version that starts
# and ends at the same instant, which the as-of predicate (closed at the start,
# open at the end) can never return at any date. `floor_sql` removes the two
# causes that are configuration; what is left is two genuinely different states
# sharing one `updated`, which is a denormalised name changing under a re-extract
# more often than it is anything else. Warn rather than drop: the row is real
# history and the next version carries the value on.
@dp.expect("interval_is_nonempty", "valid_to_at IS NULL OR valid_to_at > valid_from_at")
def issue_scd2():
    """The states table with the interval unwrapped. A projection and nothing else.

    Every expression here is row-local, so this costs a scan and no shuffle - which
    is the whole reason `version_number` and the rest were dropped rather than
    rebuilt here. See the module docstring for what went and how to get it back.
    """
    return spark.read.table(ISSUE_SCD2_STATES).selectExpr(  # noqa: F821
        "issue_id",
        *STANDARD,
        # `__START_AT` and `__END_AT` are the sequence struct, and the timestamp
        # comes off the field named `at` - not off a position. That is what lets
        # the struct order on one field and publish another; reading positionally
        # here would silently publish `order_at` the day the fields move. An open
        # interval has `__END_AT` NULL, and a closed one was closed either by the
        # next state or by a tombstone.
        "`__START_AT`.at AS valid_from_at",
        "`__END_AT`.at AS valid_to_at",
        "`__END_AT` IS NULL AS is_current",
        "state_hash",
        # The payload *as of this state*: the newest one that produced it, since an
        # untracked change updates the open row rather than opening a version.
        S.PAYLOAD_COLUMN,
        *AUDIT,
    )
