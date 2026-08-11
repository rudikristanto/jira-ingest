"""bronze.issues - the spine of the model.

SCD Type 1 via `AUTO CDC`, keyed on the numeric issue **id**, never the key.
Jira issue keys change when an issue is moved between projects; ids do not. Every
child table joins on the id for the same reason.

Deletes arrive as tombstone rows (`_op = 'D'`) written by the audit sweep in
`extract/audit.py`, off the `ISSUE_DELETE` records in Jira's own audit log, and
`apply_as_deletes` turns them into real row removals. Because the sequence is the
extraction order, a tombstone written in error still heals itself: the next
incremental run re-lands the issue with a higher sequence and AUTO CDC re-inserts
it. That is also why the audit sweep runs *after* the issue extraction within a
run - see `extract.cli.extract` - so a stale search hit can never outrank the
tombstone for the same issue.

To switch to SCD Type 2 history, change `stored_as_scd_type` to 2 - the target
table then gains `__START_AT` / `__END_AT`.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr, struct

from jira_lakehouse.naming import curated_namer, raw_namer

# Two independent prefix/suffix pairs - curated and raw - all four empty by
# default. Both are read here because this module spans the boundary: it reads a
# raw table and writes a curated one. See docs/pipeline.md 5.5.
table_name = curated_namer(spark)  # noqa: F821
raw_name = raw_namer(spark)  # noqa: F821
ISSUES = table_name("issues")
RAW_ISSUES = raw_name("issues")

# Jira renders timestamps in the API user's timezone with a +HHMM offset,
# e.g. 2026-07-30T09:15:22.123+0800. Parse the offset instead of dropping it,
# otherwise every timestamp in bronze is silently shifted.
JIRA_TS = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"


def v(path: str, typ: str = "string") -> str:
    """VARIANT extraction. Shorthand equivalent: payload:fields.summary::string"""
    return f"try_variant_get(payload, '$.{path}', '{typ}')"


def ts(path: str) -> str:
    return f'to_timestamp({v(path)}, "{JIRA_TS}")'


ISSUE_COLS = [
    "_key AS issue_id",
    f"{v('key')} AS issue_key",
    f"{v('fields.project.id')} AS project_id",
    f"{v('fields.project.key')} AS project_key",
    f"{v('fields.project.name')} AS project_name",
    f"{v('fields.issuetype.id')} AS issue_type_id",
    f"{v('fields.issuetype.name')} AS issue_type_name",
    f"{v('fields.issuetype.subtask', 'boolean')} AS is_subtask",
    f"{v('fields.parent.id')} AS parent_issue_id",
    f"{v('fields.parent.key')} AS parent_issue_key",
    f"{v('fields.summary')} AS summary",
    f"{v('fields.status.id')} AS status_id",
    f"{v('fields.status.name')} AS status_name",
    f"{v('fields.status.statusCategory.key')} AS status_category_key",
    f"{v('fields.priority.id')} AS priority_id",
    f"{v('fields.priority.name')} AS priority_name",
    f"{v('fields.resolution.id')} AS resolution_id",
    f"{v('fields.resolution.name')} AS resolution_name",
    f"{v('fields.assignee.accountId')} AS assignee_account_id",
    f"{v('fields.assignee.displayName')} AS assignee_display_name",
    f"{v('fields.reporter.accountId')} AS reporter_account_id",
    f"{v('fields.creator.accountId')} AS creator_account_id",
    f"{v('fields.security.id')} AS security_level_id",
    f"{v('fields.labels', 'array<string>')} AS labels",
    f"{ts('fields.created')} AS created_at",
    f"{ts('fields.updated')} AS updated_at",
    f"{ts('fields.resolutiondate')} AS resolved_at",
    f"{v('fields.duedate')} AS due_date",
    f"{v('fields.timeoriginalestimate', 'bigint')} AS original_estimate_seconds",
    f"{v('fields.timespent', 'bigint')} AS time_spent_seconds",
    f"{v('fields.aggregatetimespent', 'bigint')} AS aggregate_time_spent_seconds",
    f"{v('fields.watches.watchCount', 'int')} AS watch_count",
    f"{v('fields.comment.total', 'int')} AS comment_count",
    f"{v('fields.votes.votes', 'int')} AS vote_count",
    # Full payload retained: custom fields, ADF description bodies, everything.
    "payload",
    "_op",
    "_seq",
    "_row_seq",
    "_extracted_at",
    "_run_id",
]


# `temporary_view` is the current name; older runtimes exposed it as `dp.view`.
@dp.temporary_view(name="issue_changes")
def issue_changes():
    return spark.readStream.table(RAW_ISSUES).selectExpr(*ISSUE_COLS)  # noqa: F821


dp.create_streaming_table(
    name=ISSUES,
    comment=(
        "Current state of every Jira issue visible to the ingestion token. "
        "SCD1; keyed on the immutable numeric issue id. Deleted issues are removed."
    ),
    cluster_by=["project_key", "issue_id"],
)

dp.create_auto_cdc_flow(
    # The target follows the rename; `source` is the temporary view above, which
    # is not a table in the schema and so is never prefixed.
    target=ISSUES,
    source="issue_changes",
    keys=["issue_id"],
    # _seq is constant per extractor run; _row_seq breaks ties inside a run.
    sequence_by=struct(col("_seq"), col("_row_seq")),
    apply_as_deletes=expr("_op = 'D'"),
    except_column_list=["_op"],
    stored_as_scd_type=1,
)
