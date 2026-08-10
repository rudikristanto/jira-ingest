"""The facts around the issue spine, at transaction grain.

Bronze publishes what Jira returns. These republish the three per-issue child
tables at a grain and in a vocabulary that does not need a decoder ring:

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
"""

from pyspark import pipelines as dp

from jira_lakehouse.naming import curated_namer, silver_namer
from jira_lakehouse.silver import schema as S

table_name = curated_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

CHANGELOG = table_name("issue_changelog")
ISSUE_LINKS = table_name("issue_links")
ISSUE_WORKLOGS = table_name("issue_worklogs")

ISSUE_CURRENT = silver_name(S.ISSUE_CURRENT)
ISSUE_CHANGE = silver_name(S.ISSUE_CHANGE)
FIELD_MAPPING = silver_name(S.FIELD_MAPPING)

#: Changelog items for one issue, oldest first. `history_id` is a numeric string,
#: so it is cast before ordering - lexicographically '1000' sorts before '999'.
BY_CHANGE = (
    "PARTITION BY issue_id ORDER BY changed_at, "
    "try_cast(history_id AS BIGINT), item_index"
)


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


@dp.materialized_view(
    name=ISSUE_CHANGE,
    comment=(
        "One row per Jira changelog item: what changed, when, and who changed it, "
        "with the project's canonical field name attached and a change_category of "
        "status / schedule / estimate / sprint / scope / assignment / resolution / "
        "classification / other. Date and numeric changes are parsed, so drift and "
        "delta are columns rather than casts in every query."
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

    items = (
        spark.read.table(CHANGELOG)  # noqa: F821
        .selectExpr(
            "issue_id",
            "history_id",
            "item_index",
            "changed_at",
            "author_account_id",
            "author_display_name",
            "field_id",
            "field_name",
            "field_type",
            "from_value_id",
            "from_value",
            "to_value_id",
            "to_value",
        )
        .join(spine, ["issue_id"], "inner")
        .join(canonical, ["project_key", "field_id"], "left")
    )

    typed = items.selectExpr(
        "issue_id",
        "issue_key",
        "project_id",
        "project_key",
        "issue_type_name",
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
    )
    return typed.selectExpr(
        "*",
        # Positive means the date moved later: a due date being pushed out.
        "datediff(to_date, from_date) AS date_shift_days",
        "to_number - from_number AS number_delta",
        "unix_timestamp(changed_at) - unix_timestamp(previous_changed_at) "
        "AS seconds_since_previous_change",
    )


# ---------------------------------------------------------------------------
# Traceability
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=silver_name(S.ISSUE_LINK),
    comment=(
        "One row per directed link, from the issue that holds it to the issue it "
        "points at. `relationship` reads as a sentence with the issue as subject - "
        "'blocks', 'is blocked by' - which the bronze inward/outward column pair "
        "does not."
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
    links = (
        spark.read.table(ISSUE_LINKS)  # noqa: F821
        .selectExpr(
            "issue_id",
            "link_id",
            "link_type_id",
            "link_type_name",
            # Jira puts the *other* issue in `outwardIssue` when this issue is on
            # the inward side of the relationship, so the direction is decided by
            # which of the two is populated.
            "CASE WHEN outward_issue_id IS NOT NULL THEN 'outward' "
            "     ELSE 'inward' END AS link_direction",
            "CASE WHEN outward_issue_id IS NOT NULL THEN link_type_outward "
            "     ELSE link_type_inward END AS relationship",
            "coalesce(outward_issue_id, inward_issue_id) AS related_issue_id",
            "coalesce(outward_issue_key, inward_issue_key) AS linked_issue_key",
        )
        .where("related_issue_id IS NOT NULL")
    )
    return (
        links.join(spine, ["issue_id"], "inner")
        .join(related, ["related_issue_id"], "left")
        .selectExpr(
            "issue_id",
            "issue_key",
            "project_key",
            "issue_type_name",
            "link_id",
            "link_type_id",
            "link_type_name",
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
        )
    )


@dp.materialized_view(
    name=silver_name(S.ISSUE_WORKLOG),
    comment=(
        "Logged effort with the issue's dimensions attached, so capacity and "
        "throughput can be sliced without a join. One row per worklog entry."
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
    worklogs = spark.read.table(ISSUE_WORKLOGS).selectExpr(  # noqa: F821
        "worklog_id",
        "issue_id",
        "author_account_id",
        "started_at",
        "created_at AS logged_at",
        "updated_at AS logged_updated_at",
        "time_spent_seconds",
        "time_spent_display",
    )
    return worklogs.join(spine, ["issue_id"], "inner").selectExpr(
        "worklog_id",
        "issue_id",
        "issue_key",
        "project_key",
        "issue_type_name",
        "status_category_key",
        "author_account_id",
        "started_at",
        "to_date(started_at) AS started_date",
        "logged_at",
        "logged_updated_at",
        "time_spent_seconds",
        "time_spent_seconds / 3600.0 AS time_spent_hours",
        "time_spent_display",
    )
