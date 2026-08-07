"""The two issue tables silver exists to publish.

``silver_issue_current`` - one row per issue id
    The standardised current state. Reads `bronze.issues`, so it inherits bronze's
    delete semantics for free: a tombstoned issue is already gone from the source.

``silver_issue_scd2`` - one row per distinct tracked state per issue
    The same columns plus a validity interval. Reads `raw_issues` - every payload
    the extractor ever landed - collapses consecutive payloads whose *tracked*
    columns are identical, and dates the survivors.

Both carry the same columns, from the same definitions in `jira_lakehouse.silver`:
Jira's system fields, the canonical custom fields named in `conf/<env>.yml`, and
`payload_fields` for every unclaimed custom field.

What the SCD2 table is, and is not
----------------------------------
It is **observed** state history, at extraction granularity. If a tracked column
changed twice between two hourly runs, only the later value was ever visible to
us, and the table shows one version rather than two. That is a property of
snapshot-based history and no amount of window function fixes it.

So the two histories are for different questions, and it is worth being blunt
about which is which:

* "what did this issue look like on 3 March" - `silver_issue_scd2`. It carries
  every column, so you can reconstruct a whole row at a point in time.
* "when exactly did the due date move, and who moved it" - `silver_issue_change`
  and `silver_issue_status_history`, built from Jira's own changelog. They see
  every transition, including the ones between our runs, but only for the fields
  Jira records history for.

Deletes are the end of an interval, not a state. A tombstone carries no payload,
so treating it as a version would publish a row where every business column is
NULL - indistinguishable from an issue that was blanked. Instead the tombstone
closes the last interval and sets `is_deleted`, and because a later upsert simply
becomes a newer version, a false-positive tombstone self-heals here exactly as it
does in bronze.

`valid_from_at` on version 1 is the issue's `created_at`, not the `updated` on the
payload we first saw. During a backfill those differ by however long the issue
existed before ingestion started, and dating version 1 from the payload would
leave a hole in front of every issue where "as of" queries return nothing.
`is_extrapolated_start` marks the rows where that extrapolation happened, and
`state_observed_at` keeps the honest timestamp next to it.
"""

from pyspark import pipelines as dp

from jira_lakehouse import silver as S
from jira_lakehouse.naming import curated_namer, raw_namer, silver_namer

table_name = curated_namer(spark)  # noqa: F821
raw_name = raw_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

# `globals().get`, not `__file__`: the pipeline loads this module as a notebook,
# and a notebook has no `__file__`. It is only the off-platform fallback for
# finding `conf/<env>.yml`; on-platform `jira.field_map_path` is set.
CFG = S.silver_config(spark, globals().get("__file__"))  # noqa: F821

ISSUES = table_name("issues")
ISSUE_FIELDS = table_name("issue_fields")
RAW_ISSUES = raw_name("issues")

ISSUE_CURRENT = silver_name(S.ISSUE_CURRENT)
ISSUE_SCD2 = silver_name(S.ISSUE_SCD2)

#: System columns then canonical columns, in a fixed order, so the two tables
#: agree column for column and a `UNION` between them works.
STANDARD = list(CFG.standard_columns)
AUDIT = list(S.AUDIT_COLUMNS)

#: Ordering for everything derived from the landing table. `_seq` is constant
#: within an extractor run and `_row_seq` breaks ties inside one, the same pair
#: bronze's AUTO CDC flows sequence by.
BY_ARRIVAL = "PARTITION BY issue_id ORDER BY _seq, _row_seq"


def _labels():
    """`field_id -> display name` for the `payload_fields` keys."""
    return S.field_label_catalogue(spark.read.table(ISSUE_FIELDS))  # noqa: F821


# ---------------------------------------------------------------------------
# Current snapshot
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=ISSUE_CURRENT,
    comment=(
        "One row per Jira issue: system fields, the canonical custom fields for this "
        "environment, and payload_fields for every custom field the mapping does not "
        "claim. Deleted issues are absent - this reads the bronze issues table, which "
        "has already had tombstones applied."
    ),
    cluster_by=["project_key", "issue_id"],
)
@dp.expect("issue_key_resolves", "issue_key IS NOT NULL")
@dp.expect("project_key_resolves", "project_key IS NOT NULL")
def issue_current():
    # Standardise from `payload` rather than from bronze's already-projected
    # columns, so this and the SCD2 build share one set of column definitions.
    source = spark.read.table(ISSUES).selectExpr("issue_id", "payload", *AUDIT)  # noqa: F821
    standardised = CFG.standardise(source)
    extras = CFG.payload_field_map(standardised, ("issue_id",), _labels())
    return standardised.join(extras, ["issue_id"], "left").selectExpr(
        "issue_id", *STANDARD, S.PAYLOAD_FIELDS_COLUMN, *AUDIT
    )


# ---------------------------------------------------------------------------
# Slowly changing history
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=ISSUE_SCD2,
    comment=(
        "One row per distinct tracked state per issue, with a validity interval. "
        "Which columns count as a state change is `scd2.tracked_columns` in the "
        "environment's mapping file; the default '*' tracks every standardised "
        "column. State history is at extraction granularity - use "
        f"{silver_name(S.ISSUE_CHANGE)} for exact transition times."
    ),
    cluster_by=["project_key", "issue_id"],
)
@dp.expect("interval_starts", "valid_from_at IS NOT NULL")
@dp.expect("interval_is_ordered", "valid_to_at IS NULL OR valid_to_at >= valid_from_at")
def issue_scd2():
    landed = spark.read.table(RAW_ISSUES)  # noqa: F821

    # A tombstone has no payload, so it cannot be a state. It closes one.
    upserts = landed.where("_op IS NULL OR _op <> 'D'").selectExpr(
        "_key AS issue_id", "payload", *AUDIT
    )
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

    # Deleted iff the *newest* thing we hold for the issue is a tombstone. An
    # upsert landing afterwards makes it alive again, which is how a false
    # positive from the reconcile sweep heals itself.
    latest = (
        landed.selectExpr(
            "_key AS issue_id",
            "_op",
            "_extracted_at AS last_seen_at",
            "row_number() OVER (PARTITION BY _key ORDER BY _seq DESC, _row_seq DESC) AS rn",
        )
        .where("rn = 1")
        .selectExpr(
            "issue_id",
            "_op = 'D' AS issue_is_deleted",
            "CASE WHEN _op = 'D' THEN last_seen_at END AS deleted_at",
        )
    )

    extras = CFG.payload_field_map(intervals, ("issue_id", "version_number"), _labels())

    return (
        intervals.join(latest, ["issue_id"], "left")
        .join(extras, ["issue_id", "version_number"], "left")
        .selectExpr(
            "issue_id",
            *STANDARD,
            S.PAYLOAD_FIELDS_COLUMN,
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
            *AUDIT,
        )
    )
