"""`silver_audit_records` - the Jira audit log, and where issue deletes come from.

One row per audit record, from `GET /rest/api/3/auditing/record`. The whole
stream is landed, not just the issue events: the categories this table carries
that nothing else in silver does - permission scheme edits, project
configuration, role and group membership, user management - are exactly the ones
that explain *why* the rest of the model changed shape. An issue that vanished
from `silver_issue_current` and a project whose permission scheme was edited an
hour earlier is a very different story from one that was not, and this is the only
table where both halves are visible.

It is also the delete feed. `extract/audit.py` reads `object_item_type_name =
'ISSUE_DELETE'` out of this same stream and writes a tombstone against the issues
entity, so the rows behind every delete the pipeline applied stay queryable here
afterwards:

    SELECT created_at, object_item_name, author_account_id
    FROM   silver_audit_records
    WHERE  is_issue_delete
    ORDER  BY created_at DESC;

Why the de-duplication
----------------------
Audit records are immutable and identified by `id`, but the same record lands
more than once by design. Every run re-reads a `lookback` overlap, and the
windows a sweep is split into share their seams, so a record can arrive twice
within a single run as well as across runs. `newest_row_per_key` collapses both
cases - `_seq` is constant per run and `_row_seq` breaks ties inside it, so
newest-wins on the pair, the same rule `silver_issue_current` is merged with.

Nothing about that changes what a row *says*, since the source rows are
identical. It changes the grain, which is the part that would quietly break a
`COUNT(*)`.
"""

from pyspark import pipelines as dp

from jira_lakehouse.naming import bronze_namer, silver_namer
from jira_lakehouse.silver import schema as S
from jira_lakehouse.silver.sources import newest_row_per_key
from jira_lakehouse.variant import JIRA_TS, v, vv

bronze_name = bronze_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

AUDIT_RECORDS = silver_name(S.AUDIT_RECORDS)
BRONZE_AUDIT_RECORDS = bronze_name(S.AUDIT_RECORDS)

ISSUE_DISCARDED = silver_name(S.ISSUE_DISCARDED)
BRONZE_ISSUES = bronze_name("issues")
ISSUE_CURRENT = silver_name(S.ISSUE_CURRENT)

# `2026-08-06T07:48:49.976+0000` - the same offset-carrying shape as the issue
# endpoints, so JIRA_TS parses it. The ISO fallback is cheap insurance: this is
# the one endpoint whose records we cannot re-fetch once retention expires, so a
# format we failed to parse would not be recoverable later.
CREATED_AT = (
    f'coalesce(try_to_timestamp({v("created")}, "{JIRA_TS}"), '
    f'try_to_timestamp({v("created")}))'
)

AUDIT_COLS = [
    "_key AS audit_record_id",
    f"{v('summary')} AS summary",
    f"{v('description')} AS description",
    # Display text, both of them, and localised to the admin language of the site.
    # Filter on `object_item_type_name` instead - see `is_issue_delete` below.
    f"{v('category')} AS category",
    f"{v('eventSource')} AS event_source",
    f"{CREATED_AT} AS created_at",
    f"{v('remoteAddress')} AS remote_address",
    f"{v('authorAccountId')} AS author_account_id",
    # Deprecated by Atlassian's GDPR migration and empty on current sites; kept
    # because it is what older records in a 6-month retention window still carry.
    f"{v('authorKey')} AS author_key",
    # The thing the record is *about*. `object_item_id` is documented but is not
    # populated for every event type, which is why extract/audit.py falls back to
    # resolving `object_item_name` against the landed issue payloads.
    f"{v('objectItem.id')} AS object_item_id",
    f"{v('objectItem.name')} AS object_item_name",
    f"{v('objectItem.typeName')} AS object_item_type_name",
    f"{v('objectItem.parentId')} AS object_item_parent_id",
    f"{v('objectItem.parentName')} AS object_item_parent_name",
    # The machine-readable name for "somebody deleted this issue", promoted to a
    # column because it is the one predicate this table exists to answer and the
    # one place the rule is worth writing down. `object_item_name` is the issue
    # key at the moment it died; the issue is gone, so there is nothing to join to.
    f"({v('objectItem.typeName')} = 'ISSUE_DELETE') AS is_issue_delete",
    # Genuinely nested and genuinely variable in shape - a permission scheme edit
    # and a user deactivation put entirely different things in here - so they stay
    # VARIANT and get exploded at query time.
    f"{vv('changedValues')} AS changed_values",
    f"{vv('associatedItems')} AS associated_items",
    # The same tail every snapshot-based silver dataset ends with.
    *S.SNAPSHOT_TAIL,
]


@dp.materialized_view(
    name=AUDIT_RECORDS,
    comment=(
        "Jira audit log, one row per record, every category. The source of "
        "issue deletes: rows with is_issue_delete are what tombstoned an issue."
    ),
    cluster_by=["created_at", "object_item_type_name"],
)
def audit_records():
    return newest_row_per_key(spark, BRONZE_AUDIT_RECORDS).selectExpr(*AUDIT_COLS)  # noqa: F821


# ---------------------------------------------------------------------------
# What the flows threw away
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=ISSUE_DISCARDED,
    comment=(
        "Issues bronze still holds a live payload for that `silver_issue_current` "
        "does not publish. Empty in normal operation. A row here means an AUTO CDC "
        "flow discarded that payload as out-of-order - in practice a tombstone that "
        "outranks it - so it is the detector for a delete resolved to the wrong "
        "issue id, which is the one failure the flows cannot report themselves."
    ),
)
def issue_discarded():
    """Live in bronze, absent from silver. There is exactly one way that happens.

    Both issue flows sequence on business time, so a payload that sorts behind
    what the table already holds is dropped rather than merged - and AUTO CDC
    counts none of those anywhere. The scenario worth catching is a tombstone
    written against an id that was not the one deleted: `extract/audit.py` resolves
    an `ISSUE_DELETE` by issue **key**, because Jira Cloud does not populate
    `objectItem.id` for that event, and a key that was vacated by a project move
    and taken by another issue names two of them. `_issue_id` refuses the
    ambiguous ones and drops candidates it has seen alive since the delete, which
    is what makes this table empty rather than merely small - but neither guard is
    a proof, and a wrong tombstone is now permanent: the issue's `updated` does not
    move, so every later payload sorts behind the tombstone too, and no re-extract
    or full refresh recovers it. Only a human editing the issue in Jira does.

    So this exists to say *which* issue to edit. `docs/queries.md` has the runbook.

    The predicate is deliberately about the newest bronze row rather than about
    the `D` to `U` transition the old resurrection query looked for. A transition
    still occurs whenever a stale search hit lands after a tombstone, and under
    this ordering that is *correct* and healthy - the hit is discarded, the issue
    stays deleted, and reporting it would be noise. What is not healthy is Jira
    going on telling us an issue exists while we publish nothing for it.
    """
    newest = newest_row_per_key(spark, BRONZE_ISSUES)  # noqa: F821
    live = newest.where("_op IS NULL OR _op <> 'D'").selectExpr(
        "_key AS issue_id",
        "try_variant_get(payload, '$.key', 'string') AS issue_key",
        "_extracted_at AS last_landed_at",
        "_run_id AS last_run_id",
    )
    published = spark.read.table(ISSUE_CURRENT).selectExpr("issue_id")  # noqa: F821
    return live.join(published, on="issue_id", how="left_anti")
