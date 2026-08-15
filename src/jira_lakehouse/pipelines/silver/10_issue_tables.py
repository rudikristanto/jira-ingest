"""The two issue tables built from the payloads bronze landed.

``silver_issue_current`` - one row per issue id
    The standardised current state, and the spine every other silver dataset
    joins. SCD Type 1 via `AUTO CDC`, keyed on the numeric issue **id**, never the
    key: Jira issue keys change when an issue is moved between projects, and ids
    do not.

``silver_issue_scd2`` - one row per distinct tracked state per issue
    The same columns plus a validity interval. Reads the same bronze table - every
    payload the extractor ever landed - collapses consecutive payloads whose
    *tracked* columns are identical, and dates the survivors.

Both carry the same columns, from the same definitions in
`jira_lakehouse.silver.schema`: Jira's system fields, the canonical custom fields
named in `conf/<env>.yml`, and bronze's verbatim `payload` for everything neither
of those named.

Why one of these streams and the other does not
-----------------------------------------------
`silver_issue_current` is the one dataset in silver that is not a materialized
view, and the asymmetry is worth understanding before you edit either.

It is a **streaming table fed by an AUTO CDC flow**, because "the current state"
is exactly what AUTO CDC computes: upsert on the key, sequence by arrival, and
`apply_as_deletes` for the tombstones. Each run's payloads are merged into what
is already there, so the work is proportional to what changed rather than to
everything ever landed - which matters here more than anywhere else, because this
is the biggest table in the schema and everything else joins it.

The price is that a **change to `conf/<env>.yml` needs a full refresh of this
table**. A new canonical column arrives NULL on every row the flow has already
merged; only rows that stream through afterwards get it filled in. The rest of
silver is materialized views, where the same change is picked up on the next
update for free. So: edit the mapping, deploy, then full-refresh
`silver_issue_current` - and `silver_issue_scd2` recomputes from bronze anyway, so
the two agree again afterwards.

Deletes arrive as tombstone rows (`_op = 'D'`) written by the audit sweep in
`extract/audit.py`, off the `ISSUE_DELETE` records in Jira's own audit log.
Because the sequence is extraction order, a tombstone written in error still heals
itself: the next incremental run re-lands the issue with a higher sequence and
AUTO CDC re-inserts it. That is also why the audit sweep runs *after* the issue
extraction within a run - see `extract.cli.extract` - so a stale search hit can
never outrank the tombstone for the same issue.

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

Deletes are the end of an interval, not a state. A tombstone carries no payload,
so treating it as a version would publish a row where every business column is
NULL - indistinguishable from an issue that was blanked. Instead the tombstone
closes the last interval and sets `is_deleted`, and because a later upsert simply
becomes a newer version, a false-positive tombstone self-heals here exactly as it
does on the current table.

`valid_from_at` on version 1 is the issue's `created_at`, not the `updated` on the
payload we first saw. During a backfill those differ by however long the issue
existed before ingestion started, and dating version 1 from the payload would
leave a hole in front of every issue where "as of" queries return nothing.
`is_extrapolated_start` marks the rows where that extrapolation happened, and
`state_observed_at` keeps the honest timestamp next to it.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr, struct

from jira_lakehouse.naming import bronze_namer, silver_namer
from jira_lakehouse.silver import schema as S
from jira_lakehouse.silver.sources import IS_PAYLOAD, deletion_state

bronze_name = bronze_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

# `globals().get`, not `__file__`: the pipeline loads this module as a notebook,
# and a notebook has no `__file__`. It is only the off-platform fallback for
# finding `conf/<env>.yml`; on-platform `jira.field_map_path` is set.
CFG = S.silver_config(spark, globals().get("__file__"))  # noqa: F821

BRONZE_ISSUES = bronze_name("issues")

ISSUE_CURRENT = silver_name(S.ISSUE_CURRENT)
ISSUE_SCD2 = silver_name(S.ISSUE_SCD2)

#: System columns then canonical columns, in a fixed order, so the tables agree
#: column for column and a `UNION` between them works.
STANDARD = list(CFG.standard_columns)
AUDIT = list(S.AUDIT_COLUMNS)

#: The audit tail with `_op` in front of it. Only the CDC flow's source view uses
#: this: the flow needs the operation to decide a delete, and `except_column_list`
#: keeps it off the published table.
CDC_AUDIT = ("_op", *S.AUDIT_COLUMNS)

#: Ordering for everything derived from the landing table. `_seq` is constant
#: within an extractor run and `_row_seq` breaks ties inside one, the same pair
#: the AUTO CDC flow sequences by.
BY_ARRIVAL = "PARTITION BY issue_id ORDER BY _seq, _row_seq"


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
)

dp.create_auto_cdc_flow(
    # The target follows the rename; `source` is the temporary view above, which
    # is not a table in the schema and so is never prefixed.
    target=ISSUE_CURRENT,
    source="issue_changes",
    keys=["issue_id"],
    # _seq is constant per extractor run; _row_seq breaks ties inside a run.
    sequence_by=struct(col("_seq"), col("_row_seq")),
    apply_as_deletes=expr("_op = 'D'"),
    except_column_list=["_op"],
    stored_as_scd_type=1,
)


# ---------------------------------------------------------------------------
# Slowly changing history
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=ISSUE_SCD2,
    comment=(
        "One row per distinct tracked state per issue, with a validity interval, and "
        "the verbatim `payload` that produced that state. Which columns count as a "
        f"state change is `{S.ISSUE_SCD2}.tracked_columns` in the environment's mapping "
        "file - this table's own block; the default '*' tracks every standardised "
        "column, and never `payload`. "
        "State history is at extraction granularity - use "
        f"{silver_name(S.ISSUE_CHANGE)} for exact transition times."
    ),
    cluster_by=["project_key", "issue_id"],
)
@dp.expect("interval_starts", "valid_from_at IS NOT NULL")
@dp.expect("interval_is_ordered", "valid_to_at IS NULL OR valid_to_at >= valid_from_at")
def issue_scd2():
    landed = spark.read.table(BRONZE_ISSUES)  # noqa: F821

    # A tombstone has no payload, so it cannot be a state. It closes one.
    upserts = landed.where(IS_PAYLOAD).selectExpr("_key AS issue_id", "payload", *AUDIT)
    standardised = CFG.standardise(upserts)

    # The lookback overlap re-lands unchanged issues every run, so most of what
    # arrives here is a repeat. Hashing the tracked columns and keeping only the
    # rows that differ from their predecessor is what turns "every payload we
    # ever saw" into "every state the issue was ever in".
    hashed = standardised.selectExpr("*", f"{CFG.state_hash_sql} AS state_hash")
    states = hashed.selectExpr(
        "*", f"lag(state_hash) OVER ({BY_ARRIVAL}) AS previous_state_hash"
    ).where("previous_state_hash IS NULL OR previous_state_hash <> state_hash")

    numbered = states.selectExpr(
        "*",
        f"row_number() OVER ({BY_ARRIVAL}) AS version_number",
        # `updated` is when Jira says the issue reached this state. `_extracted_at`
        # is only a fallback for a payload with no `updated` at all.
        "coalesce(updated_at, _extracted_at) AS state_observed_at",
    )
    dated = numbered.selectExpr(
        "*",
        "CASE WHEN version_number = 1 THEN coalesce(created_at, state_observed_at) "
        "     ELSE state_observed_at END AS valid_from_at",
    )
    intervals = dated.selectExpr(
        "*",
        "lead(valid_from_at) OVER (PARTITION BY issue_id ORDER BY version_number) "
        "AS next_valid_from_at",
    )

    # Deleted iff the *newest* thing we hold for the issue is a tombstone - the
    # same rule `apply_as_deletes` applies to the current table, from the one
    # definition in `silver.sources`, so the two cannot disagree.
    return (
        intervals.join(deletion_state(spark, BRONZE_ISSUES), ["issue_id"], "left")  # noqa: F821
        .selectExpr(
            "issue_id",
            *STANDARD,
            "version_number",
            "valid_from_at",
            "coalesce(next_valid_from_at, "
            "         CASE WHEN issue_is_deleted THEN deleted_at END) AS valid_to_at",
            "next_valid_from_at IS NULL "
            "  AND NOT coalesce(issue_is_deleted, false) AS is_current",
            "next_valid_from_at IS NULL "
            "  AND coalesce(issue_is_deleted, false) AS is_deleted",
            # Version 1 claims the issue looked like this from creation. It only
            # genuinely did if we saw it before anybody edited it.
            "version_number = 1 AND created_at IS NOT NULL "
            "  AND created_at < state_observed_at AS is_extrapolated_start",
            "state_observed_at",
            "state_hash",
            # The payload *as of this state*, not the current one: the version
            # this row describes is the one that payload produced.
            S.PAYLOAD_COLUMN,
            *AUDIT,
        )
    )
