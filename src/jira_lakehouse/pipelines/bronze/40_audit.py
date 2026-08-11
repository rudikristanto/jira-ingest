"""bronze.audit_records - the Jira audit log, and where issue deletes come from.

One row per audit record, from `GET /rest/api/3/auditing/record`. The whole
stream is landed, not just the issue events: the categories this table carries
that nothing else in bronze does - permission scheme edits, project
configuration, role and group membership, user management - are exactly the ones
that explain *why* the rest of the model changed shape. An issue that vanished
from `issues` and a project whose permission scheme was edited an hour earlier is
a very different story from one that was not, and this is the only table where
both halves are visible.

It is also the delete feed. `extract/audit.py` reads `object_item_type_name =
'ISSUE_DELETE'` out of this same stream and writes a tombstone against
`bronze.issues`, so the rows behind every delete the pipeline applied stay
queryable here afterwards:

    SELECT created_at, object_item_name, author_account_id
    FROM   bronze.audit_records
    WHERE  is_issue_delete
    ORDER  BY created_at DESC;

Why the de-duplication
----------------------
Audit records are immutable and identified by `id`, but the same record lands
more than once by design. Every run re-reads a `lookback` overlap, and the
windows a sweep is split into share their seams, so a record can arrive twice
within a single run as well as across runs. `_seq` is constant per run and
`_row_seq` breaks ties inside it, so newest-wins on the pair collapses both cases
- the same rule `silver_issue_scd2` picks its current row with.

Nothing about that changes what a row *says*, since the source rows are
identical. It changes the grain, which is the part that would quietly break a
`COUNT(*)`.
"""

from pyspark import pipelines as dp

from jira_lakehouse.naming import curated_namer, raw_namer
from jira_lakehouse.variant import JIRA_TS, v, vv

# Two independent prefix/suffix pairs - curated and raw - as everywhere else in
# this layer. See naming.py for why they are not one knob.
table_name = curated_namer(spark)  # noqa: F821
raw_name = raw_namer(spark)  # noqa: F821

AUDIT_RECORDS = table_name("audit_records")
RAW_AUDIT_RECORDS = raw_name("audit_records")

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
    # resolving `object_item_name` against bronze.issues.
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
    "payload",
    "_seq",
    "_extracted_at",
    "_run_id",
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
    return (
        spark.read.table(RAW_AUDIT_RECORDS)  # noqa: F821
        .selectExpr(
            "*",
            "row_number() OVER (PARTITION BY _key ORDER BY _seq DESC, _row_seq DESC) AS _rn",
        )
        .where("_rn = 1")
        .selectExpr(*AUDIT_COLS)
    )
