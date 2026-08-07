"""Issue-related facts, at the grain a delivery model wants to aggregate.

Bronze publishes what Jira returns. These publish what the questions need, one
table per question shape, so that gold is aggregation rather than archaeology:

===========================  ==================================================
``silver_issue_change``      every changelog item, classified and typed
``silver_issue_status_history``  status transitions with dwell time
``silver_issue_sprint``      issue x sprint membership, with commitment flags
``silver_issue_link``        directed, direction-resolved links
``silver_issue_worklog``     logged effort with the issue's dimensions on it
``silver_issue_hierarchy``   subtask -> story -> epic -> initiative rollup
===========================  ==================================================

The changelog is the load-bearing source for four of the six, and it is worth
saying why it is preferred over the SCD2 table. Jira records a history item for
every field change, with the exact time and the person who made it, whether or
not our extractor was running. `silver_issue_scd2` sees only what a snapshot
every hour can see. So: **changelog for "when did it change", SCD2 for "what did
it look like"**.

The changelog's limitation is the mirror image. It records what changed, not what
the issue was - and Jira names fields in the changelog by *display name*, which is
localised and renameable. That is what `canonical_name` is for here: it is joined
on from the mapping before anything is classified, so "the sprint field" resolves
correctly whether it is `customfield_11020` or `customfield_10560`.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from jira_lakehouse import silver as S
from jira_lakehouse.naming import curated_namer, silver_namer

table_name = curated_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

# `globals().get`, not `__file__`: a notebook-loaded module has no `__file__`.
CFG = S.silver_config(spark, globals().get("__file__"))  # noqa: F821

CHANGELOG = table_name("issue_changelog")
ISSUE_LINKS = table_name("issue_links")
ISSUE_WORKLOGS = table_name("issue_worklogs")
STATUS = table_name("status")

ISSUE_CURRENT = silver_name(S.ISSUE_CURRENT)
ISSUE_CHANGE = silver_name(S.ISSUE_CHANGE)
FIELD_MAPPING = silver_name(S.FIELD_MAPPING)
SPRINTS = silver_name("sprints")

#: The canonical names these facts lean on. Each falls back to a typed NULL, so
#: the schemas do not change shape when a mapping does not define one.
SPRINT_IDS = CFG.canonical_or_null("sprint_ids", "ARRAY<BIGINT>")
STORY_POINTS = CFG.canonical_or_null("story_points", "DOUBLE")
EPIC_KEY = CFG.canonical_or_null("epic_key", "STRING")

#: Changelog items for one issue, oldest first. `history_id` is a numeric string,
#: so it is cast before ordering - lexicographically '1000' sorts before '999'.
BY_CHANGE = (
    "PARTITION BY issue_id ORDER BY changed_at, "
    "try_cast(history_id AS BIGINT), item_index"
)


def issues(*columns: str):
    """A fresh read of the standardised issue table.

    A function rather than a module-level frame because three of the facts below
    join the issue table to *itself* - a link points at another issue, a parent is
    another issue - and joining a DataFrame to something derived from the same
    DataFrame is where Spark starts reporting ambiguous column references. Two
    independent reads have no shared lineage and no ambiguity.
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
# Status transitions and dwell time
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=silver_name(S.ISSUE_STATUS_HISTORY),
    comment=(
        "One row per status the issue has been in, with how long it stayed there. "
        "Includes a synthetic first row from creation to the first transition, so "
        "the time an issue spent in its opening status is not silently missing. "
        "dwell_seconds runs to now for the status an issue is currently in."
    ),
    cluster_by=["project_key", "issue_id"],
)
def issue_status_history():
    spine = issues(
        "issue_id", "issue_key", "project_key", "created_at", "status_id", "status_name"
    )
    transitions = (
        spark.read.table(ISSUE_CHANGE)  # noqa: F821
        .where("change_category = 'status'")
        .selectExpr(
            "issue_id",
            "issue_key",
            "project_key",
            "changed_at AS entered_at",
            "from_value_id AS from_status_id",
            "from_value AS from_status_name",
            "to_value_id AS to_status_id",
            "to_value AS to_status_name",
            "author_account_id",
            "history_id",
            "item_index",
        )
    )

    # An issue's first transition says what it was moving *out of*, which is the
    # status it was created in. Without this row every cycle-time calculation
    # loses the time before the first transition, which for a backlog item is
    # most of its life.
    opening = (
        transitions.selectExpr(
            "*",
            "row_number() OVER (PARTITION BY issue_id ORDER BY entered_at, "
            "  try_cast(history_id AS BIGINT), item_index) AS rn",
        )
        .where("rn = 1")
        .join(issues("issue_id", "created_at"), ["issue_id"], "inner")
        .selectExpr(
            "issue_id",
            "issue_key",
            "project_key",
            "created_at AS entered_at",
            "CAST(NULL AS STRING) AS from_status_id",
            "CAST(NULL AS STRING) AS from_status_name",
            "from_status_id AS to_status_id",
            "from_status_name AS to_status_name",
            "CAST(NULL AS STRING) AS author_account_id",
            "CAST(NULL AS STRING) AS history_id",
            "CAST(NULL AS INT) AS item_index",
        )
    )
    # Issues that have never moved still have a status, and still have an age.
    never_moved = spine.join(
        transitions.selectExpr("issue_id").distinct(), ["issue_id"], "left_anti"
    ).selectExpr(
        "issue_id",
        "issue_key",
        "project_key",
        "created_at AS entered_at",
        "CAST(NULL AS STRING) AS from_status_id",
        "CAST(NULL AS STRING) AS from_status_name",
        "status_id AS to_status_id",
        "status_name AS to_status_name",
        "CAST(NULL AS STRING) AS author_account_id",
        "CAST(NULL AS STRING) AS history_id",
        "CAST(NULL AS INT) AS item_index",
    )

    # The synthetic rows carry no history id, so they must sort first within an
    # identical timestamp - an issue created and transitioned in the same second
    # is common on templated project creation.
    ordering = (
        "PARTITION BY issue_id ORDER BY entered_at, "
        "CASE WHEN history_id IS NULL THEN 0 ELSE 1 END, "
        "try_cast(history_id AS BIGINT), item_index"
    )
    history = transitions.unionByName(opening).unionByName(never_moved)
    sequenced = history.selectExpr(
        "*",
        f"row_number() OVER ({ordering}) AS status_seq",
        f"lead(entered_at) OVER ({ordering}) AS exited_at",
    )

    # The category, not the status name, is what a cycle-time definition can rest
    # on: workflow names differ per project and get renamed, `new` /
    # `indeterminate` / `done` do not.
    categories = spark.read.table(STATUS).selectExpr(  # noqa: F821
        "status_id", "status_category_key"
    )
    to_category = categories.selectExpr(
        "status_id AS to_status_id", "status_category_key AS to_status_category_key"
    )
    from_category = categories.selectExpr(
        "status_id AS from_status_id", "status_category_key AS from_status_category_key"
    )

    return (
        sequenced.join(to_category, ["to_status_id"], "left")
        .join(from_category, ["from_status_id"], "left")
        .selectExpr(
            "issue_id",
            "issue_key",
            "project_key",
            "status_seq",
            "from_status_id",
            "from_status_name",
            "from_status_category_key",
            "to_status_id",
            "to_status_name",
            "to_status_category_key",
            "entered_at",
            "exited_at",
            "coalesce(unix_timestamp(exited_at), unix_timestamp(current_timestamp())) "
            "  - unix_timestamp(entered_at) AS dwell_seconds",
            "exited_at IS NULL AS is_current_status",
            "status_seq = 1 AS is_opening_status",
            "history_id IS NULL AS is_synthetic",
            "author_account_id",
        )
    )


# ---------------------------------------------------------------------------
# Sprint membership: commitment versus reality
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=silver_name(S.ISSUE_SPRINT),
    comment=(
        "One row per (issue, sprint) the issue has ever belonged to, with when it "
        "joined and when it left. was_committed_at_start and added_after_start are "
        "the commitment-versus-reality pair: scope carried into the sprint at start "
        "versus scope injected after it began."
    ),
    cluster_by=["sprint_id", "issue_id"],
)
def issue_sprint():
    spine = issues(
        "issue_id",
        "issue_key",
        "project_key",
        "resolved_at",
        "status_category_key",
        f"{STORY_POINTS} AS story_points",
    )

    # Jira writes the Sprint field's changelog as comma-separated id lists, so a
    # transition is the difference between two sets rather than a single value.
    diffs = (
        spark.read.table(ISSUE_CHANGE)  # noqa: F821
        .where("change_category = 'sprint'")
        .selectExpr(
            "issue_id",
            "changed_at",
            "filter(transform(split(coalesce(from_value_id, ''), ','), x -> trim(x)), "
            "  v -> v <> '') AS from_ids",
            "filter(transform(split(coalesce(to_value_id, ''), ','), x -> trim(x)), "
            "  v -> v <> '') AS to_ids",
        )
    )
    added = diffs.selectExpr(
        "issue_id",
        "explode(array_except(to_ids, from_ids)) AS sprint_id",
        "changed_at AS added_at",
        "CAST(NULL AS TIMESTAMP) AS removed_at",
    )
    removed = diffs.selectExpr(
        "issue_id",
        "explode(array_except(from_ids, to_ids)) AS sprint_id",
        "CAST(NULL AS TIMESTAMP) AS added_at",
        "changed_at AS removed_at",
    )
    events = added.unionByName(removed)

    # The issue's sprint field is the authority on *current* membership, and it
    # is also the backstop for issues created straight into a sprint, which not
    # every Jira configuration writes a changelog entry for.
    def current_membership():
        return issues(
            "issue_id",
            f"explode(transform({SPRINT_IDS}, x -> CAST(x AS STRING))) AS sprint_id",
        ).selectExpr("issue_id", "sprint_id", "true AS is_current_member")

    keys = (
        events.selectExpr("issue_id", "sprint_id")
        .unionByName(current_membership().selectExpr("issue_id", "sprint_id"))
        .distinct()
    )
    timings = events.groupBy("issue_id", "sprint_id").agg(
        F.min("added_at").alias("added_at"), F.max("removed_at").alias("removed_at")
    )

    sprints = spark.read.table(SPRINTS).selectExpr(  # noqa: F821
        "sprint_id",
        "sprint_name",
        "sprint_state",
        "sprint_goal",
        "board_id",
        "start_at AS sprint_start_at",
        "end_at AS sprint_end_at",
        "complete_at AS sprint_complete_at",
    )

    return (
        keys.join(timings, ["issue_id", "sprint_id"], "left")
        .join(current_membership(), ["issue_id", "sprint_id"], "left")
        .join(spine, ["issue_id"], "inner")
        .join(sprints, ["sprint_id"], "left")
        .selectExpr(
            "issue_id",
            "issue_key",
            "project_key",
            "sprint_id",
            "sprint_name",
            "sprint_state",
            "sprint_goal",
            "board_id",
            "sprint_start_at",
            "sprint_end_at",
            "sprint_complete_at",
            "story_points",
            "added_at",
            # An issue removed and re-added would otherwise look removed: the
            # sprint field is what actually knows.
            "CASE WHEN coalesce(is_current_member, false) THEN NULL "
            "     ELSE removed_at END AS removed_at",
            "coalesce(is_current_member, false) AS is_current_member",
            "added_at IS NOT NULL AND sprint_start_at IS NOT NULL "
            "  AND added_at <= sprint_start_at AS was_committed_at_start",
            "added_at IS NOT NULL AND sprint_start_at IS NOT NULL "
            "  AND added_at > sprint_start_at AS added_after_start",
            "NOT coalesce(is_current_member, false) AND removed_at IS NOT NULL "
            "  AND (sprint_complete_at IS NULL OR removed_at < sprint_complete_at) "
            "  AS removed_before_close",
            "resolved_at IS NOT NULL AND sprint_start_at IS NOT NULL "
            "  AND resolved_at >= sprint_start_at "
            "  AND (sprint_complete_at IS NULL OR resolved_at <= sprint_complete_at) "
            "  AS resolved_in_sprint",
            "status_category_key",
        )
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
        f"{EPIC_KEY} AS epic_key",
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
        "epic_key",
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


# ---------------------------------------------------------------------------
# Portfolio rollup
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=silver_name(S.ISSUE_HIERARCHY),
    comment=(
        "Where each issue sits in the delivery tree: its parent, its epic and the "
        "root of its branch. Resolved by three bounded hops rather than a recursive "
        "walk - Jira's hierarchy is subtask, standard, epic and at most a couple of "
        "Advanced Roadmaps levels above that."
    ),
    cluster_by=["project_key", "issue_id"],
)
def issue_hierarchy():
    spine = issues(
        "issue_id",
        "issue_key",
        "project_key",
        "summary",
        "issue_type_name",
        "issue_type_hierarchy_level",
        "is_subtask",
        "parent_issue_id",
        "parent_issue_key",
        "status_category_key",
        f"{EPIC_KEY} AS epic_key",
    )

    # Company-managed projects carry the epic in a custom field keyed by *issue
    # key*; team-managed ones use the ordinary parent. Both routes are resolved,
    # and epic_issue_key below prefers whichever produced an answer.
    epic_lookup = issues(
        "issue_key AS epic_key",
        "issue_id AS epic_link_issue_id",
        "summary AS epic_link_summary",
        "status_category_key AS epic_link_status_category_key",
    )
    parent_lookup = issues(
        "issue_id AS parent_issue_id",
        "summary AS parent_summary",
        "issue_type_name AS parent_issue_type_name",
        "issue_type_hierarchy_level AS parent_hierarchy_level",
        "status_category_key AS parent_status_category_key",
        "parent_issue_id AS grandparent_issue_id",
    )
    grandparent_lookup = issues(
        "issue_id AS grandparent_issue_id",
        "issue_key AS grandparent_issue_key",
        "summary AS grandparent_summary",
        "issue_type_name AS grandparent_issue_type_name",
        "issue_type_hierarchy_level AS grandparent_hierarchy_level",
        "parent_issue_id AS great_grandparent_issue_id",
    )
    great_lookup = issues(
        "issue_id AS great_grandparent_issue_id",
        "issue_key AS great_grandparent_issue_key",
        "summary AS great_grandparent_summary",
        "issue_type_name AS great_grandparent_issue_type_name",
    )

    climbed = (
        spine.join(epic_lookup, ["epic_key"], "left")
        .join(parent_lookup, ["parent_issue_id"], "left")
        .join(grandparent_lookup, ["grandparent_issue_id"], "left")
        .join(great_lookup, ["great_grandparent_issue_id"], "left")
    )

    # hierarchy_level is Jira's own ordering: -1 sub-task, 0 standard, 1 epic,
    # 2 and above are Advanced Roadmaps levels.
    return climbed.selectExpr(
        "issue_id",
        "issue_key",
        "project_key",
        "issue_type_name",
        "issue_type_hierarchy_level",
        "is_subtask",
        "status_category_key",
        "parent_issue_id",
        "parent_issue_key",
        "parent_issue_type_name",
        "parent_summary",
        "epic_key AS epic_link_key",
        "coalesce(epic_key, "
        "         CASE WHEN parent_hierarchy_level >= 1 THEN parent_issue_key "
        "              WHEN grandparent_hierarchy_level >= 1 THEN grandparent_issue_key "
        "         END) AS epic_issue_key",
        "coalesce(epic_link_summary, "
        "         CASE WHEN parent_hierarchy_level >= 1 THEN parent_summary "
        "              WHEN grandparent_hierarchy_level >= 1 THEN grandparent_summary "
        "         END) AS epic_summary",
        "coalesce(epic_link_status_category_key, "
        "         CASE WHEN parent_hierarchy_level >= 1 THEN parent_status_category_key "
        "         END) AS epic_status_category_key",
        "grandparent_issue_key",
        "great_grandparent_issue_key",
        # The top of this issue's branch, as far as the three hops reach.
        "coalesce(great_grandparent_issue_key, grandparent_issue_key, "
        "         parent_issue_key, issue_key) AS root_issue_key",
        "coalesce(great_grandparent_issue_type_name, grandparent_issue_type_name, "
        "         parent_issue_type_name, issue_type_name) AS root_issue_type_name",
        "CASE WHEN great_grandparent_issue_key IS NOT NULL THEN 3 "
        "     WHEN grandparent_issue_key IS NOT NULL THEN 2 "
        "     WHEN parent_issue_key IS NOT NULL THEN 1 "
        "     ELSE 0 END AS ancestor_depth",
        "concat_ws(' > ', great_grandparent_issue_key, grandparent_issue_key, "
        "          parent_issue_key, issue_key) AS hierarchy_path",
        # True when the climb stopped because it ran out of hops rather than
        # because it reached the top. Rare, and worth knowing before trusting a
        # portfolio rollup built on root_issue_key.
        "great_grandparent_issue_key IS NOT NULL AS hierarchy_may_be_truncated",
    )
