"""Per-issue child tables: comments, links, watchers, field values, changelog.

Delete handling without a delete feed
-------------------------------------
Every time the extractor touches an issue it re-lands that issue's **entire**
child collection, stamped with the run sequence (`_seq`). So "the current state
of issue X's comments" is simply "the rows from the highest `_seq` we have for
issue X". A comment somebody deleted in Jira is absent from that snapshot and
therefore absent from the table - no delete feed and no extra API calls needed.

The `leftsemi` join against `bronze.issues` then gives cascade deletes for free:
when an issue is tombstoned it disappears from `issues`, and all of its children
disappear with it.

Cost note: these are materialized views over the full raw history, so a refresh
can recompute rather than update incrementally. That is fine at the scale this
was designed for (hundreds of thousands of issues). If `issue_field_values` or
`issue_changelog` outgrows it, see docs/scaling.md for the streaming variant.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr, struct
from pyspark.sql.functions import max as sql_max

from jira_lakehouse.naming import curated_namer, raw_namer

# Two independent prefix/suffix pairs - curated and raw - all four empty by
# default. Every read below goes through one of them, so the cascade-delete
# semi-join keeps pointing at the issues table whatever it is called.
table_name = curated_namer(spark)  # noqa: F821
raw_name = raw_namer(spark)  # noqa: F821
ISSUES = table_name("issues")
WORKLOGS_SCD = table_name("issue_worklogs_scd")
RAW_WORKLOGS = raw_name("issue_worklogs")

JIRA_TS = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"


def v(path: str, typ: str = "string") -> str:
    return f"try_variant_get(payload, '$.{path}', '{typ}')"


def vv(path: str) -> str:
    """Extract a sub-object and keep it as VARIANT (no lossy string cast)."""
    return f"try_variant_get(payload, '$.{path}')"


def ts(path: str) -> str:
    return f'to_timestamp({v(path)}, "{JIRA_TS}")'


def ts_epoch_or_iso(path: str) -> str:
    """Parse a timestamp that arrives as a *number*, falling back to JIRA_TS.

    `/rest/api/3/changelog/bulkfetch` is the one endpoint we call that dates a
    record with epoch milliseconds - `"created": 1785828935909` - rather than the
    `2026-08-05T09:15:22.123+0800` string every other Jira endpoint returns. Sent
    through JIRA_TS that yields NULL on every row, and a NULL `changed_at` does
    not read as a parse failure: it reads as a transition with no date, which is
    also what the whole silver change history is built on.

    The per-issue `/issue/{id}/changelog` endpoint spells the same field as ISO,
    so both forms are handled and switching endpoints stays a non-event.
    """
    number = f"try_variant_get(payload, '$.{path}', 'bigint')"
    text = v(path)
    return (
        f"CASE WHEN {number} IS NULL "
        f"     THEN coalesce(try_to_timestamp({text}, \"{JIRA_TS}\"), try_to_timestamp({text})) "
        # Atlassian's own bulkfetch example shows a 10-digit `created`, i.e.
        # seconds. Real responses are milliseconds. Guessing wrong dates every
        # change to 1970, so decide on the magnitude rather than on the docs.
        f"     WHEN abs({number}) >= 100000000000 THEN timestamp_millis({number}) "
        f"     ELSE timestamp_seconds({number}) END"
    )


COMMON_TAIL = ["payload", "_seq", "_extracted_at", "_run_id"]

CHILDREN: dict[str, dict] = {
    "issue_field_values": {
        "comment": "One row per populated system or custom field, per issue. "
                   "Nulls are not materialized.",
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
    "issue_comments": {
        "comment": "Comments attached to issues. Bodies are Atlassian Document Format.",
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
    "issue_links": {
        "comment": "Links between issues, as seen from the issue that was extracted.",
        "cols": [
            "_key AS link_row_id",
            f"{v('id')} AS link_id",
            "_parent_key AS issue_id",
            f"{v('type.id')} AS link_type_id",
            f"{v('type.name')} AS link_type_name",
            f"{v('type.inward')} AS link_type_inward",
            f"{v('type.outward')} AS link_type_outward",
            f"{v('inwardIssue.id')} AS inward_issue_id",
            f"{v('inwardIssue.key')} AS inward_issue_key",
            f"{v('outwardIssue.id')} AS outward_issue_id",
            f"{v('outwardIssue.key')} AS outward_issue_key",
            *COMMON_TAIL,
        ],
        "cluster_by": ["issue_id"],
    },
    "issue_watchers": {
        "comment": "One row per (issue, watcher). Only fetched for issues with watchers.",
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
    "issue_changelog": {
        "comment": "Flattened issue history: one row per changed field per transition. "
                   "This is the table the managed connector does not give you.",
        "cols": [
            "_key AS changelog_item_id",
            "_parent_key AS issue_id",
            f"{v('historyId')} AS history_id",
            f"{v('itemIndex', 'int')} AS item_index",
            # Epoch millis on this endpoint, not ISO-8601. See `ts_epoch_or_iso`.
            f"{ts_epoch_or_iso('created')} AS changed_at",
            f"{v('author.accountId')} AS author_account_id",
            f"{v('author.displayName')} AS author_display_name",
            f"{v('field')} AS field_name",
            f"{v('fieldId')} AS field_id",
            f"{v('fieldtype')} AS field_type",
            f"{v('from')} AS from_value_id",
            f"{v('fromString')} AS from_value",
            f"{v('to')} AS to_value_id",
            f"{v('toString')} AS to_value",
            *COMMON_TAIL,
        ],
        "cluster_by": ["issue_id", "changed_at"],
    },
}


def define_child(entity: str, spec: dict) -> None:
    @dp.materialized_view(
        name=table_name(entity),
        comment=spec["comment"],
        cluster_by=spec["cluster_by"],
    )
    def _child(e: str = entity, cols: list[str] = spec["cols"]):
        raw = spark.read.table(raw_name(e))  # noqa: F821
        # Latest snapshot per parent issue.
        latest = raw.groupBy("_parent_key").agg(sql_max("_seq").alias("_seq"))
        # Cascade: drop children of issues that no longer exist.
        live_issues = spark.read.table(ISSUES).select(  # noqa: F821
            col("issue_id").alias("_parent_key")
        )
        return (
            raw.join(latest, ["_parent_key", "_seq"], "inner")
            .join(live_issues, ["_parent_key"], "leftsemi")
            .selectExpr(*cols)
        )


for _entity, _spec in CHILDREN.items():
    define_child(_entity, _spec)


# ---------------------------------------------------------------------------
# Worklogs are the exception: Jira exposes /worklog/updated and
# /worklog/deleted, so we get real deletes for them and can use AUTO CDC on the
# worklog id directly. The extra materialized view only exists to cascade issue
# deletes, which the deleted-worklog feed does not report.
# ---------------------------------------------------------------------------

WORKLOG_COLS = [
    "_key AS worklog_id",
    f"{v('issueId')} AS issue_id",
    f"{v('author.accountId')} AS author_account_id",
    f"{v('updateAuthor.accountId')} AS update_author_account_id",
    f"{ts('started')} AS started_at",
    f"{ts('created')} AS created_at",
    f"{ts('updated')} AS updated_at",
    f"{v('timeSpentSeconds', 'bigint')} AS time_spent_seconds",
    f"{v('timeSpent')} AS time_spent_display",
    f"{v('visibility.value')} AS visibility_value",
    f"{vv('comment')} AS comment_adf",
    "payload",
    "_op",
    "_seq",
    "_row_seq",
    "_extracted_at",
    "_run_id",
]


# `temporary_view` is the current name; older runtimes exposed it as `dp.view`.
@dp.temporary_view(name="worklog_changes")
def worklog_changes():
    return spark.readStream.table(RAW_WORKLOGS).selectExpr(*WORKLOG_COLS)  # noqa: F821


dp.create_streaming_table(
    name=WORKLOGS_SCD,
    comment=(
        f"Internal: worklogs after AUTO CDC. Query `{table_name('issue_worklogs')}` "
        "instead - this one has not had issue deletes cascaded into it."
    ),
    cluster_by=["issue_id"],
)

dp.create_auto_cdc_flow(
    # `source` is the temporary view above: not a table in the schema, so never
    # prefixed. Only the target follows the rename.
    target=WORKLOGS_SCD,
    source="worklog_changes",
    keys=["worklog_id"],
    sequence_by=struct(col("_seq"), col("_row_seq")),
    apply_as_deletes=expr("_op = 'D'"),
    except_column_list=["_op"],
    stored_as_scd_type=1,
)


@dp.materialized_view(
    name=table_name("issue_worklogs"),
    comment="Worklogs for issues that still exist. Deletes come from /worklog/deleted.",
    cluster_by=["issue_id"],
)
def issue_worklogs():
    worklogs = spark.read.table(WORKLOGS_SCD)  # noqa: F821
    live_issues = spark.read.table(ISSUES).select(col("issue_id"))  # noqa: F821
    return worklogs.join(live_issues, ["issue_id"], "leftsemi")
