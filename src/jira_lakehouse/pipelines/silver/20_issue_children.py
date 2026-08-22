"""The per-issue child collections, at their own grain.

===========================  ==================================================
``silver_issue_link``        directed, direction-resolved links
``silver_issue_watcher``     one row per (issue, watcher)
===========================  ==================================================

Both are a projection out of the payload bronze landed; `issue_link` is also a
*reshaping*, because Jira's inward/outward pair does not read as a sentence and
`link_direction` + `relationship` do. Neither aggregates. Dwell time, cycle time,
sprint commitment and hierarchy rollups all used to live beside these and have
been taken out deliberately: every one of them encodes a *definition* - when work
starts, what counts as delivered, which ancestor is "the epic" - and a definition
that half the business disagrees with does not belong in the layer everybody
reads. Silver stops at "what happened, in plain columns"; gold decides what it
means.

They are named for the row rather than for the collection - `silver_issue_link`,
not `silver_issue_links` - which is also what tells them apart from the bronze
table underneath, named for the Jira entity the extractor pulls.

Delete handling without a delete feed
-------------------------------------
Every time the extractor touches an issue it re-lands that issue's **entire**
child collection, stamped with the run sequence. So "the current state of issue
X's links" is "the rows carrying the `_seq` of the last issue payload we
landed for X". A link somebody removed in Jira is absent from that snapshot and
therefore absent from the table - no delete feed and no extra API calls needed.
That rule is `silver.sources.latest_child_snapshot`.

Both datasets pass `silver_issue_current` to it, and both need to: it is the
table the anchoring `_seq` is read from, and the join to it is also what
cascades an issue delete into the children. Anchoring inside the child table
instead - the newest `_seq` it happens to hold per parent - looks equivalent and
is not, because the case it gets wrong is the collection going *empty*: nothing
lands, so nothing displaces the old rows, and the removed links or watchers are
republished for good. `issue_link` still joins the spine again afterwards, for
`issue_key` and `project_key`; that is a second read of a table already in
memory rather than a second rule to keep in step.

Cost note: both are materialized views over bronze's full landed history, so a
refresh can recompute rather than update incrementally. That is fine at the scale
this was designed for (hundreds of thousands of issues). See docs/scaling.md for
the streaming variant if one of them outgrows it.
"""

from pyspark import pipelines as dp

from jira_lakehouse.naming import bronze_namer, silver_namer
from jira_lakehouse.silver import schema as S
from jira_lakehouse.silver.sources import latest_child_snapshot
from jira_lakehouse.variant import v

bronze_name = bronze_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

BRONZE_LINKS = bronze_name("issue_links")
BRONZE_WATCHERS = bronze_name("issue_watchers")

ISSUE_CURRENT = silver_name(S.ISSUE_CURRENT)

#: The tail every child-grain dataset ends with - the same one the dimension
#: views and the audit log end with, so it comes from `schema` rather than being
#: re-typed here. Deliberately **not** `S.AUDIT_COLUMNS`; see `S.SNAPSHOT_TAIL`
#: for why `_row_seq` is not in it.
CHILD_TAIL = list(S.SNAPSHOT_TAIL)


def issues(*columns: str):
    """A fresh read of the standardised issue table.

    A function rather than a module-level frame because `issue_link` joins the
    issue table to *itself* - a link points at another issue - and joining a
    DataFrame to something derived from the same DataFrame is where Spark starts
    reporting ambiguous column references. Two independent reads have no shared
    lineage and no ambiguity.
    """
    return spark.read.table(ISSUE_CURRENT).selectExpr(*columns)  # noqa: F821


# ---------------------------------------------------------------------------
# Traceability
# ---------------------------------------------------------------------------


#: The link as Jira spells it. `link_direction` and `relationship` are the
#: reshape this table exists for; the inward/outward *issue* columns are not
#: republished because they are recoverable from the pair - direction says which
#: side `related_issue_id` sits on, and the other side is always this issue. The
#: two `link_type_*` phrasings are a different matter and are kept: `relationship`
#: picks one of them per row, so from a published row you could never see the
#: other, and "what is the reverse wording of this link type" is a fair question.
LINK_COLS = [
    "_key AS link_row_id",
    "_parent_key AS issue_id",
    f"{v('id')} AS link_id",
    f"{v('type.id')} AS link_type_id",
    f"{v('type.name')} AS link_type_name",
    f"{v('type.inward')} AS link_type_inward",
    f"{v('type.outward')} AS link_type_outward",
    # Jira populates `outwardIssue` on the issue that holds the *outward* side
    # of the relationship - the blocker in a "blocks" pair - and `inwardIssue` on
    # the other one, so which of the two is set is what decides the direction.
    # `relationship` then picks the phrasing that reads with this issue as the
    # subject: 'blocks' on the outward row, 'is blocked by' on the inward one.
    # Reverse this pair and every row publishes the opposite sentence, which is
    # well-formed and wrong. Parenthesised rather than relying on implicit string
    # concatenation: inside a list, a forgotten comma looks exactly the same.
    (
        f"CASE WHEN {v('outwardIssue.id')} IS NOT NULL THEN 'outward' "
        "     ELSE 'inward' END AS link_direction"
    ),
    (
        f"CASE WHEN {v('outwardIssue.id')} IS NOT NULL THEN {v('type.outward')} "
        f"     ELSE {v('type.inward')} END AS relationship"
    ),
    f"coalesce({v('outwardIssue.id')}, {v('inwardIssue.id')}) AS related_issue_id",
    f"coalesce({v('outwardIssue.key')}, {v('inwardIssue.key')}) AS linked_issue_key",
    *CHILD_TAIL,
]


@dp.materialized_view(
    name=silver_name(S.ISSUE_LINK),
    comment=(
        "One row per directed link, from the issue that holds it to the issue it "
        "points at. `relationship` reads as a sentence with the issue as subject - "
        "'blocks', 'is blocked by' - which Jira's inward/outward field pair does not. "
        "The inward/outward issue columns are not republished: `link_direction` says "
        "which side `related_issue_id` is on, and the other side is always `issue_id`. "
        "`related_issue_is_unresolved` means the linked issue is not in "
        "silver_issue_current - either its project is invisible to the ingestion "
        "token, or it has been deleted and this link has not been re-read since. "
        "Those two are indistinguishable here; silver_audit_records where "
        "is_issue_delete tells them apart."
    ),
    cluster_by=["project_key", "issue_id"],
)
def issue_link():
    spine = issues(
        "issue_id", "issue_key", "project_key", "issue_type_name", "status_category_key"
    )
    related = issues(
        "issue_id AS related_issue_id",
        "issue_key AS related_issue_key",
        "project_key AS related_project_key",
        "issue_type_name AS related_issue_type_name",
        "status_category_key AS related_status_category_key",
        # An explicit marker for "this issue is in the spine", because the flag
        # below has to survive the projection being split in two. Reading it off
        # `related_issue_key IS NULL` works only while that name resolves to the
        # *input* column rather than to the `coalesce(...) AS related_issue_key`
        # alias four lines above it, and the natural refactor - two chained
        # `selectExpr` calls - flips it to a constant `false` with no error.
        "true AS related_issue_in_spine",
    )
    links = (
        latest_child_snapshot(spark, BRONZE_LINKS, ISSUE_CURRENT)  # noqa: F821
        .selectExpr(*LINK_COLS)
        .where("related_issue_id IS NOT NULL")
    )
    return (
        links.join(spine, ["issue_id"], "inner")
        .join(related, ["related_issue_id"], "left")
        .selectExpr(
            "link_row_id",
            "issue_id",
            "issue_key",
            "project_key",
            "issue_type_name",
            "link_id",
            "link_type_id",
            "link_type_name",
            "link_type_inward",
            "link_type_outward",
            "link_direction",
            "relationship",
            "related_issue_id",
            # The linked issue may not be in the spine at all, in which case only
            # the key Jira embedded in the link survives - see
            # `related_issue_is_unresolved` below for what that can mean.
            "coalesce(related_issue_key, linked_issue_key) AS related_issue_key",
            "related_project_key",
            "related_issue_type_name",
            "related_status_category_key",
            "related_issue_in_spine IS NULL AS related_issue_is_unresolved",
            *CHILD_TAIL,
        )
    )


# ---------------------------------------------------------------------------
# Who is watching
# ---------------------------------------------------------------------------


WATCHER_COLS = [
    "_key AS watcher_row_id",
    "_parent_key AS issue_id",
    f"{v('accountId')} AS account_id",
    f"{v('displayName')} AS display_name",
    f"{v('active', 'boolean')} AS is_active",
    *CHILD_TAIL,
]


@dp.materialized_view(
    name=silver_name(S.ISSUE_WATCHER),
    comment=(
        "One row per (issue, watcher), as of the last payload landed for that issue. "
        "Only fetched for issues that report a watch count above zero, so an issue "
        "absent from this table has no watchers rather than unknown ones - and an "
        "issue whose last watcher stopped watching leaves the table rather than "
        "keeping its old rows."
    ),
    cluster_by=["issue_id"],
)
def issue_watcher():
    # Nothing else joins the spine here, so the join inside `latest_child_snapshot`
    # is the only thing anchoring the snapshot to the issue's own newest payload
    # and the only thing cascading issue deletes into this table.
    return latest_child_snapshot(
        spark, BRONZE_WATCHERS, ISSUE_CURRENT  # noqa: F821
    ).selectExpr(*WATCHER_COLS)
