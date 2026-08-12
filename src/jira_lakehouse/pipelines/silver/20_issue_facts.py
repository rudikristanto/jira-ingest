"""The facts around the issue spine, at transaction grain.

Bronze holds what Jira returned, whole and in landing order. These three read the
issue family out of it at a grain and in a vocabulary that does not need a decoder
ring:

===========================  ==================================================
``silver_issue_change``      every changelog item, classified and typed
``silver_issue_link``        directed, direction-resolved links
``silver_issue_worklog``     logged effort with the issue's dimensions on it
===========================  ==================================================

Each is a projection and a join, never an aggregation. Dwell time, cycle time,
sprint commitment and hierarchy rollups all used to live here and have been taken
out deliberately: every one of them encodes a *definition* - when work starts,
what counts as delivered, which ancestor is "the epic" - and a definition that
half the business disagrees with does not belong in the layer everybody reads.
Silver stops at "what happened, in plain columns"; gold decides what it means.

`silver_issue_change` is the load-bearing one, and it is worth saying why. Jira
records a history item for every field change, with the exact time and the person
who made it, whether or not our extractor was running. `silver_issue_scd2` sees
only what a snapshot every hour can see. So: **changelog for "when did it
change", SCD2 for "what did it look like"**.

The changelog's limitation is the mirror image. It records what changed, not what
the issue was - and Jira names fields in the changelog by *display name*, which is
localised and renameable. That is what `canonical_name` is for here: it is joined
on from the mapping before anything is classified, so "the sprint field" resolves
correctly whether it is `customfield_11020` or `customfield_10560`.

`15_issue_scd2_changelog.py` is the other half of that trade: it reads the same
changelog and replays it into whole rows, so "what did it look like" gets an
answer at the changelog's granularity too. This table stays at transaction grain,
which is what you want for "who", "how often" and "how long between", and it is
the one to read when the question is about the change rather than the state.

Deletes, in all three
---------------------
Two mechanisms, and which applies depends on what Jira gives us.

Changelog items and links have no delete feed and need none. The extractor
re-lands an issue's whole collection every time it touches the issue, so the
newest snapshot per issue *is* the current state - `latest_child_snapshot` is that
rule. Cascade is free on top: both tables `inner`-join `silver_issue_current` for
their spine, and a tombstoned issue is not in it, so its items leave with it.

Worklogs are the exception. Jira exposes `/worklog/updated` and `/worklog/deleted`,
so we get real deletes for them and can use AUTO CDC on the worklog id directly -
a worklog removed from a live issue is genuinely reported, which no snapshot rule
could infer. That is what `silver_issue_worklog_scd` is: the CDC target, which has
had worklog deletes applied but not issue deletes. `silver_issue_worklog` joins the
spine and so gets the issue cascade the deleted-worklog feed does not report.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr, struct

from jira_lakehouse.naming import bronze_namer, silver_namer
from jira_lakehouse.silver import schema as S
from jira_lakehouse.silver.sources import latest_child_snapshot
from jira_lakehouse.variant import JIRA_TS, ts_epoch_or_iso, v, vv

bronze_name = bronze_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

BRONZE_CHANGELOG = bronze_name("issue_changelog")
BRONZE_LINKS = bronze_name("issue_links")
BRONZE_WORKLOGS = bronze_name("issue_worklogs")

ISSUE_CURRENT = silver_name(S.ISSUE_CURRENT)
ISSUE_CHANGE = silver_name(S.ISSUE_CHANGE)
ISSUE_WORKLOG = silver_name(S.ISSUE_WORKLOG)
ISSUE_WORKLOG_SCD = silver_name(S.ISSUE_WORKLOG_SCD)
FIELD_MAPPING = silver_name(S.FIELD_MAPPING)

#: Changelog items for one issue, oldest first. `history_id` is a numeric string,
#: so it is cast before ordering - lexicographically '1000' sorts before '999'.
BY_CHANGE = (
    "PARTITION BY issue_id ORDER BY changed_at, "
    "try_cast(history_id AS BIGINT), item_index"
)


def ts(path: str) -> str:
    return f'to_timestamp({v(path)}, "{JIRA_TS}")'


#: The tail every child-grain dataset ends with. Deliberately **not**
#: `S.AUDIT_COLUMNS`, which carries `_row_seq` as well: that column exists to
#: break ties inside one extractor run for the two entities that go through an
#: AUTO CDC flow, and the snapshot-based children never project it. Reaching for
#: the four-column constant here is an `AnalysisException` on a column the
#: projection above it dropped, so the three-column one is named once and shared.
CHILD_TAIL = ["payload", "_seq", "_extracted_at", "_run_id"]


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
# Every change, classified
# ---------------------------------------------------------------------------

#: The changelog item as Jira spells it, before anything is classified.
#: `created` is epoch millis on `/changelog/bulkfetch` and ISO-8601 on the
#: per-issue endpoint, so it goes through `ts_epoch_or_iso` rather than JIRA_TS -
#: parsed the wrong way it is NULL on every row, and a NULL `changed_at` reads as
#: a transition with no date rather than as a parse failure.
CHANGELOG_COLS = [
    "_key AS changelog_item_id",
    "_parent_key AS issue_id",
    f"{v('historyId')} AS history_id",
    f"{v('itemIndex', 'int')} AS item_index",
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
    # Everything above is the item flattened, but not *all* of it: the author is
    # projected down to two fields, and Jira attaches undocumented extras to some
    # item types. `payload` keeps them reachable, as it does everywhere else.
    *CHILD_TAIL,
]


#: The item, classified and typed, with the spine's columns joined on. Everything
#: except the three deltas below, which each read a column this pass creates.
CHANGE_COLS = [
    "issue_id",
    "issue_key",
    "project_id",
    "project_key",
    "issue_type_name",
    "changelog_item_id",
    "history_id",
    "item_index",
    "changed_at",
    f"row_number() OVER ({BY_CHANGE}) AS change_seq",
    f"lag(changed_at) OVER ({BY_CHANGE}) AS previous_changed_at",
    "author_account_id",
    "author_display_name",
    "field_id",
    "field_name",
    "field_type",
    "canonical_name",
    f"{S.CHANGE_CATEGORY_SQL} AS change_category",
    "from_value_id",
    "from_value",
    "to_value_id",
    "to_value",
    # Jira writes changelog values as display strings. These parse the two
    # shapes that carry delivery signal and leave the rest alone.
    "try_to_date(from_value) AS from_date",
    "try_to_date(to_value) AS to_date",
    "try_cast(from_value AS DOUBLE) AS from_number",
    "try_cast(to_value AS DOUBLE) AS to_number",
]

#: Read a column `CHANGE_COLS` creates, so they need a second pass.
CHANGE_DELTAS = [
    # Positive means the date moved later: a due date being pushed out.
    "datediff(to_date, from_date) AS date_shift_days",
    "to_number - from_number AS number_delta",
    (
        "unix_timestamp(changed_at) - unix_timestamp(previous_changed_at) "
        "AS seconds_since_previous_change"
    ),
]

#: Business columns, then `payload`, then the extraction stamps - the same order
#: every other silver dataset publishes in. Spelling the second pass out rather
#: than using `*` is what keeps the tail at the end; `*` would leave the three
#: deltas dangling after `_run_id`. Must be the same tail `CHANGELOG_COLS` ends
#: with, or the second pass selects a column the first one did not produce.
CHANGE_TAIL = CHILD_TAIL


@dp.materialized_view(
    name=ISSUE_CHANGE,
    comment=(
        "One row per Jira changelog item: what changed, when, and who changed it, "
        "with the project's canonical field name attached and a change_category of "
        "status / schedule / estimate / sprint / scope / assignment / resolution / "
        "classification / other. Date and numeric changes are parsed, so drift and "
        "delta are columns rather than casts in every query. This is the flattened "
        "issue history the managed Jira connector does not give you."
    ),
    cluster_by=["project_key", "issue_id"],
)
def issue_change():
    spine = issues(
        "issue_id", "issue_key", "project_id", "project_key", "issue_type_name"
    )
    # The mapping is one row per (canonical field, project), and two canonical
    # names may legitimately share a field id - sprint_ids and sprint_names read
    # the same field. Collapse to one name per (project, field) or this join
    # duplicates changelog rows.
    canonical = (
        spark.read.table(FIELD_MAPPING)  # noqa: F821
        .where("field_id IS NOT NULL")
        .selectExpr(
            "project_key",
            "field_id",
            "canonical_name",
            "row_number() OVER (PARTITION BY project_key, field_id "
            "                   ORDER BY canonical_name) AS rn",
        )
        .where("rn = 1")
        .selectExpr("project_key", "field_id", "canonical_name")
    )

    # `None` for the cascade: the `inner` join to the spine below already drops
    # items belonging to an issue that no longer exists, and doing the semi-join
    # here as well would be the same work twice.
    items = (
        latest_child_snapshot(spark, BRONZE_CHANGELOG, None)  # noqa: F821
        .selectExpr(*CHANGELOG_COLS)
        .join(spine, ["issue_id"], "inner")
        .join(canonical, ["project_key", "field_id"], "left")
    )

    typed = items.selectExpr(*CHANGE_COLS, *CHANGE_TAIL)
    # Second pass, because each delta reads a column the first pass created. The
    # projection is spelled out rather than `*` so `payload` and the stamps stay
    # at the end, where every other silver dataset keeps them.
    return typed.selectExpr(
        *[c.rpartition(" AS ")[2].strip() or c for c in CHANGE_COLS],
        *CHANGE_DELTAS,
        *CHANGE_TAIL,
    )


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
    # Jira puts the *other* issue in `outwardIssue` when this issue is on the
    # inward side of the relationship, so the direction is decided by which of
    # the two is populated. Parenthesised rather than relying on implicit string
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
        "which side `related_issue_id` is on, and the other side is always `issue_id`."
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
    )
    # `None` for the cascade, as above: the spine join does it.
    links = (
        latest_child_snapshot(spark, BRONZE_LINKS, None)  # noqa: F821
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
            # The linked issue may sit in a project the token cannot see, in which
            # case only the key Jira embedded in the link survives.
            "coalesce(related_issue_key, linked_issue_key) AS related_issue_key",
            "related_project_key",
            "related_issue_type_name",
            "related_status_category_key",
            "related_issue_key IS NULL AS related_issue_is_invisible",
            *CHILD_TAIL,
        )
    )


# ---------------------------------------------------------------------------
# Logged effort
# ---------------------------------------------------------------------------
# The one child with a real delete feed, so it is the one child that uses AUTO
# CDC rather than a snapshot rule. See the module docstring.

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
    return spark.readStream.table(BRONZE_WORKLOGS).selectExpr(*WORKLOG_COLS)  # noqa: F821


dp.create_streaming_table(
    name=ISSUE_WORKLOG_SCD,
    comment=(
        f"Internal: worklogs after AUTO CDC. Query `{ISSUE_WORKLOG}` instead - this "
        "one has had worklog deletes applied but not issue deletes, so it still "
        "holds effort logged against issues that no longer exist."
    ),
    cluster_by=["issue_id"],
)

dp.create_auto_cdc_flow(
    # `source` is the temporary view above: not a table in the schema, so never
    # prefixed. Only the target follows the rename.
    target=ISSUE_WORKLOG_SCD,
    source="worklog_changes",
    keys=["worklog_id"],
    sequence_by=struct(col("_seq"), col("_row_seq")),
    apply_as_deletes=expr("_op = 'D'"),
    except_column_list=["_op"],
    stored_as_scd_type=1,
)


@dp.materialized_view(
    name=ISSUE_WORKLOG,
    comment=(
        "Logged effort with the issue's dimensions attached, so capacity and "
        "throughput can be sliced without a join. One row per worklog entry, for "
        "issues that still exist; worklog deletes come from /worklog/deleted and "
        "issue deletes cascade through the spine."
    ),
    cluster_by=["project_key", "issue_id"],
)
def issue_worklog():
    spine = issues(
        "issue_id",
        "issue_key",
        "project_key",
        "issue_type_name",
        "status_category_key",
    )
    worklogs = spark.read.table(ISSUE_WORKLOG_SCD).selectExpr(  # noqa: F821
        "worklog_id",
        "issue_id",
        "author_account_id",
        "update_author_account_id",
        "started_at",
        "created_at AS logged_at",
        "updated_at AS logged_updated_at",
        "time_spent_seconds",
        "time_spent_display",
        "visibility_value",
        "comment_adf",
        "payload",
        "_seq",
        "_row_seq",
        "_extracted_at",
        "_run_id",
    )
    return worklogs.join(spine, ["issue_id"], "inner").selectExpr(
        "worklog_id",
        "issue_id",
        "issue_key",
        "project_key",
        "issue_type_name",
        "status_category_key",
        "author_account_id",
        "update_author_account_id",
        "started_at",
        "to_date(started_at) AS started_date",
        "logged_at",
        "logged_updated_at",
        "time_spent_seconds",
        "time_spent_seconds / 3600.0 AS time_spent_hours",
        "time_spent_display",
        "visibility_value",
        # Atlassian Document Format, kept as VARIANT rather than flattened to
        # text: a worklog comment is a document, and the one people want is
        # usually `comment_adf:content[0].content[0].text::string`.
        "comment_adf",
        "payload",
        "_seq",
        "_row_seq",
        "_extracted_at",
        "_run_id",
    )
