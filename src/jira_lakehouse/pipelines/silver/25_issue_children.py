"""Per-issue child collections: comments, field values, watchers.

The three parts of the issue family that need no reshaping. A comment is already
one row, a watcher is already one row, and a populated field is already one row -
so unlike `20_issue_facts.py`, which turns Jira's inward/outward link pair into a
direction and a sentence, these are a projection out of the payload and nothing
else. They are named for the row rather than for the collection, like the facts:
`silver_issue_comment`, not `silver_issue_comments`.

Delete handling without a delete feed
-------------------------------------
Every time the extractor touches an issue it re-lands that issue's **entire**
child collection, stamped with the run sequence. So "the current state of issue
X's comments" is simply "the rows from the highest `_seq` we have for issue X". A
comment somebody deleted in Jira is absent from that snapshot and therefore absent
from the table - no delete feed and no extra API calls needed. That rule is
`silver.sources.latest_child_snapshot`, shared with the changelog and the links.

These three publish at child grain with no issue spine joined on, so each passes
`silver_issue_current` to it and gets cascade delete from the `leftsemi`: when an
issue is tombstoned it leaves the current table, and all of its children leave
with it.

Cost note: these are materialized views over bronze's full landed history, so a
refresh can recompute rather than update incrementally. That is fine at the scale
this was designed for (hundreds of thousands of issues). If `issue_field_value`
outgrows it, see docs/scaling.md for the streaming variant.
"""

from pyspark import pipelines as dp

from jira_lakehouse.naming import bronze_namer, silver_namer
from jira_lakehouse.silver import schema as S
from jira_lakehouse.silver.sources import latest_child_snapshot
from jira_lakehouse.variant import JIRA_TS, v, vv

bronze_name = bronze_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

ISSUE_CURRENT = silver_name(S.ISSUE_CURRENT)


def ts(path: str) -> str:
    return f'to_timestamp({v(path)}, "{JIRA_TS}")'


#: Every child row carries the payload it came from and the run that landed it.
COMMON_TAIL = ["payload", "_seq", "_extracted_at", "_run_id"]

#: `silver entity -> the bronze entity it reads, its comment, its columns`. The
#: two names differ - `issue_comment` over `issue_comments` - because the bronze
#: table is named for the Jira entity the extractor pulls and the silver one for
#: the row it publishes.
CHILDREN: dict[str, dict] = {
    S.ISSUE_FIELD_VALUE: {
        "source": "issue_field_values",
        "comment": "One row per populated system or custom field, per issue. "
                   "Nulls are not materialized. This is the table "
                   "silver_field_mapping_error checks a mapped field against.",
        "cols": [
            "_parent_key AS issue_id",
            f"{v('issueKey')} AS issue_key",
            f"{v('fieldId')} AS field_id",
            f"{vv('value')} AS value",
            f"{v('value')} AS value_string",
            f"CAST({vv('value')} AS STRING) AS value_json",
            *COMMON_TAIL,
        ],
        "cluster_by": ["issue_id", "field_id"],
    },
    S.ISSUE_COMMENT: {
        "source": "issue_comments",
        "comment": "Comments attached to issues. Bodies are Atlassian Document "
                   "Format, kept as VARIANT rather than flattened to text.",
        "cols": [
            "_key AS comment_id",
            "_parent_key AS issue_id",
            f"{v('author.accountId')} AS author_account_id",
            f"{v('author.displayName')} AS author_display_name",
            f"{v('updateAuthor.accountId')} AS update_author_account_id",
            f"{v('jsdPublic', 'boolean')} AS is_jsd_public",
            f"{v('visibility.value')} AS visibility_value",
            f"{ts('created')} AS created_at",
            f"{ts('updated')} AS updated_at",
            f"{vv('body')} AS body_adf",
            *COMMON_TAIL,
        ],
        "cluster_by": ["issue_id", "comment_id"],
    },
    S.ISSUE_WATCHER: {
        "source": "issue_watchers",
        "comment": "One row per (issue, watcher). Only fetched for issues that "
                   "report a watch count above zero.",
        "cols": [
            "_key AS watcher_row_id",
            "_parent_key AS issue_id",
            f"{v('accountId')} AS account_id",
            f"{v('displayName')} AS display_name",
            f"{v('active', 'boolean')} AS is_active",
            *COMMON_TAIL,
        ],
        "cluster_by": ["issue_id"],
    },
}


def define_child(entity: str, spec: dict) -> None:
    """Factory so each closure captures its own entity (see LDP for-loop caveat).

    Decorating inside a bare loop closes over the loop variable, and every view
    ends up reading whichever entity happened to be last. Same footgun as
    `00_landing.py` and `30_dimensions.py`, same fix.
    """

    @dp.materialized_view(
        name=silver_name(entity),
        comment=spec["comment"],
        cluster_by=spec["cluster_by"],
    )
    def _child(source: str = spec["source"], cols: list[str] = spec["cols"]):
        return latest_child_snapshot(
            spark, bronze_name(source), ISSUE_CURRENT  # noqa: F821
        ).selectExpr(*cols)


for _entity, _spec in CHILDREN.items():
    define_child(_entity, _spec)
