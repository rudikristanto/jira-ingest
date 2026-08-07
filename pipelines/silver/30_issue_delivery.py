"""`silver_issue_delivery` - one row per issue, every delivery measure on it.

This is the table a gold model groups. It is deliberately wide and deliberately
denormalised: each column is a *measure at issue grain*, so portfolio health,
throughput, cycle time and slippage are all `GROUP BY` over one table rather than
six joins re-derived per dashboard.

What each of the questions in the brief resolves to here:

======================================  ====================================================
portfolio delivery health               `epic_issue_key` / `root_issue_key` + `is_done`,
                                        `is_overdue`, `days_overdue`, `story_points`
commitment versus reality               `original_due_date` vs `due_date`,
                                        `sprints_committed_at_start` vs
                                        `sprints_joined_after_start`, `commitment_slip_days`
schedule slippage and due-date drift    `due_date_drift_days`, `due_date_pushouts`,
                                        `target_end_date_drift_days`, `schedule_slip_days`
cycle time                              `cycle_time_days`, `lead_time_days`,
                                        `seconds_in_progress`, `reopen_count`
throughput                              `delivered_date` / `delivered_week` /
                                        `delivered_month` + `count(*)` or `sum(story_points)`
delivery traceability                   `epic_issue_key`, `root_issue_key`, and
                                        `silver_issue_link` alongside
======================================  ====================================================

Two definitions worth arguing with before you trust a number:

**Delivered** is `resolved_at` if Jira set one, otherwise the first entry into a
`done`-category status. Resolution date is the better signal where teams use it,
but plenty of workflows move an issue to Done without ever setting a resolution,
and those issues would otherwise never appear in a throughput count.

**Cycle time** starts at the first entry into an `indeterminate` (in progress)
status, not at creation - that is lead time, and it is a separate column. An
issue that was never in progress has a lead time and a NULL cycle time rather
than a zero, because averaging in a zero there is how a backlog makes a team look
fast.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from jira_lakehouse import silver as S
from jira_lakehouse.naming import silver_namer

silver_name = silver_namer(spark)  # noqa: F821

# `globals().get`, not `__file__`: a notebook-loaded module has no `__file__`.
CFG = S.silver_config(spark, globals().get("__file__"))  # noqa: F821

ISSUE_CURRENT = silver_name(S.ISSUE_CURRENT)
ISSUE_CHANGE = silver_name(S.ISSUE_CHANGE)
ISSUE_STATUS_HISTORY = silver_name(S.ISSUE_STATUS_HISTORY)
ISSUE_SPRINT = silver_name(S.ISSUE_SPRINT)
ISSUE_WORKLOG = silver_name(S.ISSUE_WORKLOG)
ISSUE_HIERARCHY = silver_name(S.ISSUE_HIERARCHY)

STORY_POINTS = CFG.canonical_or_null("story_points", "DOUBLE")
TEAM_NAME = CFG.canonical_or_null("team_name", "STRING")
SEVERITY = CFG.canonical_or_null("severity", "STRING")
START_DATE = CFG.canonical_or_null("start_date", "DATE")
TARGET_END_DATE = CFG.canonical_or_null("target_end_date", "DATE")

#: Written once and reused, because the day form and the second form of the same
#: interval must not be allowed to drift apart.
LEAD_TIME = "(unix_timestamp(delivered_at) - unix_timestamp(created_at))"
CYCLE_TIME = "(unix_timestamp(delivered_at) - unix_timestamp(first_in_progress_at))"
RESPONSE_TIME = "(unix_timestamp(first_in_progress_at) - unix_timestamp(created_at))"


def _agg(frame, *pairs):
    """`groupBy('issue_id').agg(...)` with SQL text rather than a wall of imports."""
    return frame.groupBy("issue_id").agg(
        *[F.expr(sql).alias(name) for name, sql in pairs]
    )


# Conditional aggregates, spelled once. Every measure below is one of four
# shapes, and writing them out longhand buried the definitions in `CASE WHEN`.
def _count_when(condition: str) -> str:
    return f"sum(CASE WHEN {condition} THEN 1 ELSE 0 END)"


def _sum_when(condition: str, value: str) -> str:
    return f"sum(CASE WHEN {condition} THEN {value} ELSE 0 END)"


def _first_when(condition: str, value: str) -> str:
    return f"min(CASE WHEN {condition} THEN {value} END)"


def _last_when(condition: str, value: str) -> str:
    return f"max(CASE WHEN {condition} THEN {value} END)"


def _entered(category: str) -> str:
    return f"to_status_category_key = '{category}'"


def _changed(category: str) -> str:
    return f"change_category = '{category}'"


TODO, IN_PROGRESS, DONE = _entered("new"), _entered("indeterminate"), _entered("done")


@dp.materialized_view(
    name=silver_name(S.ISSUE_DELIVERY),
    comment=(
        "One row per issue with every delivery measure attached: lead and cycle "
        "time, time by status category, due-date drift against the original "
        "commitment, sprint commitment versus injection, logged effort, and the "
        "epic and root of its branch. The table gold aggregates."
    ),
    cluster_by=["project_key", "issue_id"],
)
@dp.expect("delivered_after_created", "delivered_at IS NULL OR delivered_at >= created_at")
def issue_delivery():
    spine = spark.read.table(ISSUE_CURRENT).selectExpr(  # noqa: F821
        "issue_id",
        "issue_key",
        "project_id",
        "project_key",
        "project_name",
        "issue_type_name",
        "issue_type_hierarchy_level",
        "is_subtask",
        "status_id",
        "status_name",
        "status_category_key",
        "priority_name",
        "resolution_name",
        "assignee_account_id",
        "assignee_display_name",
        "reporter_account_id",
        "labels",
        "component_names",
        "fix_version_names",
        "created_at",
        "updated_at",
        "resolved_at",
        "due_date",
        "original_estimate_seconds",
        "time_spent_seconds",
        f"{STORY_POINTS} AS story_points",
        f"{TEAM_NAME} AS team_name",
        f"{SEVERITY} AS severity",
        f"{START_DATE} AS start_date",
        f"{TARGET_END_DATE} AS target_end_date",
    )

    # -- how long it spent where ------------------------------------------
    history = spark.read.table(ISSUE_STATUS_HISTORY)  # noqa: F821
    status = _agg(
        history,
        ("first_in_progress_at", _first_when(IN_PROGRESS, "entered_at")),
        ("first_done_at", _first_when(DONE, "entered_at")),
        ("last_done_at", _last_when(DONE, "entered_at")),
        ("seconds_in_todo", _sum_when(TODO, "dwell_seconds")),
        ("seconds_in_progress", _sum_when(IN_PROGRESS, "dwell_seconds")),
        ("seconds_in_done", _sum_when(DONE, "dwell_seconds")),
        # The synthetic opening row is not a transition anybody made.
        ("status_change_count", _count_when("NOT is_synthetic")),
        # Work that came back. One of the strongest quality signals in Jira, and
        # invisible in any current-state table.
        (
            "reopen_count",
            _count_when(
                "from_status_category_key = 'done' AND to_status_category_key <> 'done'"
            ),
        ),
        ("distinct_status_count", "count(DISTINCT to_status_id)"),
    )

    # -- what was changed, and how often -----------------------------------
    changes = spark.read.table(ISSUE_CHANGE)  # noqa: F821
    activity = _agg(
        changes,
        ("change_count", "count(*)"),
        ("first_change_at", "min(changed_at)"),
        ("last_change_at", "max(changed_at)"),
        ("contributor_count", "count(DISTINCT author_account_id)"),
        ("assignee_change_count", _count_when(_changed("assignment"))),
        ("sprint_change_count", _count_when(_changed("sprint"))),
        ("scope_change_count", _count_when(_changed("scope"))),
        ("estimate_change_count", _count_when(_changed("estimate"))),
        ("schedule_change_count", _count_when(_changed("schedule"))),
    )

    # `min_by` on the change sequence is what makes "the date this was first
    # committed to" a column: the `from` of the earliest change to the field,
    # falling back to its `to` when the field started out empty.
    due_dates = _agg(
        changes.where("field_id = 'duedate'"),
        ("original_due_date", "min_by(coalesce(from_date, to_date), change_seq)"),
        ("due_date_change_count", "count(*)"),
        ("due_date_last_changed_at", "max(changed_at)"),
        ("due_date_pushouts", _count_when("date_shift_days > 0")),
        ("due_date_pull_ins", _count_when("date_shift_days < 0")),
    )
    target_dates = _agg(
        changes.where("canonical_name = 'target_end_date'"),
        ("original_target_end_date", "min_by(coalesce(from_date, to_date), change_seq)"),
        ("target_end_date_change_count", "count(*)"),
    )

    # -- sprints -----------------------------------------------------------
    sprints = spark.read.table(ISSUE_SPRINT)  # noqa: F821
    sprint_facts = _agg(
        sprints,
        ("sprint_count", "count(*)"),
        ("sprints_committed_at_start", _count_when("was_committed_at_start")),
        ("sprints_joined_after_start", _count_when("added_after_start")),
        ("first_sprint_id", "min_by(sprint_id, coalesce(added_at, sprint_start_at))"),
        ("last_sprint_id", "max_by(sprint_id, coalesce(added_at, sprint_start_at))"),
        ("last_sprint_name", "max_by(sprint_name, coalesce(added_at, sprint_start_at))"),
    )

    # -- effort ------------------------------------------------------------
    worklogs = spark.read.table(ISSUE_WORKLOG)  # noqa: F821
    effort = _agg(
        worklogs,
        ("logged_seconds", "sum(time_spent_seconds)"),
        ("worklog_count", "count(*)"),
        ("first_worklog_at", "min(started_at)"),
        ("last_worklog_at", "max(started_at)"),
        ("worklog_contributor_count", "count(DISTINCT author_account_id)"),
    )

    hierarchy = spark.read.table(ISSUE_HIERARCHY).selectExpr(  # noqa: F821
        "issue_id",
        "parent_issue_key",
        "epic_issue_key",
        "epic_summary",
        "root_issue_key",
        "root_issue_type_name",
        "ancestor_depth",
    )

    joined = (
        spine.join(status, ["issue_id"], "left")
        .join(activity, ["issue_id"], "left")
        .join(due_dates, ["issue_id"], "left")
        .join(target_dates, ["issue_id"], "left")
        .join(sprint_facts, ["issue_id"], "left")
        .join(effort, ["issue_id"], "left")
        .join(hierarchy, ["issue_id"], "left")
    )

    # Delivery has to be settled before anything can be measured against it, and
    # SQL will not let an alias be used in the projection that defines it.
    dated = joined.selectExpr(
        "*",
        "coalesce(resolved_at, first_done_at) AS delivered_at",
        "status_category_key = 'done' AS is_done",
        # A due date the issue never had cannot have drifted; fall back to the
        # current one so `original_due_date` is never NULL where `due_date` is not.
        "coalesce(original_due_date, due_date) AS committed_due_date",
        "coalesce(original_target_end_date, target_end_date) AS committed_target_end_date",
    )

    return dated.selectExpr(
        "*",
        # -- durations -----------------------------------------------------
        f"{LEAD_TIME} AS lead_time_seconds",
        f"{LEAD_TIME} / 86400.0 AS lead_time_days",
        f"CASE WHEN first_in_progress_at IS NOT NULL THEN {CYCLE_TIME} END "
        "AS cycle_time_seconds",
        f"CASE WHEN first_in_progress_at IS NOT NULL THEN {CYCLE_TIME} / 86400.0 END "
        "AS cycle_time_days",
        f"{RESPONSE_TIME} / 86400.0 AS response_time_days",
        "datediff(coalesce(to_date(delivered_at), current_date()), to_date(created_at)) "
        "AS age_days",
        "datediff(current_date(), to_date(coalesce(last_change_at, updated_at, created_at))) "
        "AS days_since_last_change",
        # -- schedule ------------------------------------------------------
        # Positive is late. Against the *final* due date, which is what the team
        # last promised, and against the first, which is what they promised
        # originally - the gap between the two is the drift.
        "datediff(to_date(delivered_at), due_date) AS schedule_slip_days",
        "datediff(to_date(delivered_at), committed_due_date) AS commitment_slip_days",
        "datediff(due_date, committed_due_date) AS due_date_drift_days",
        "datediff(target_end_date, committed_target_end_date) AS target_end_date_drift_days",
        "delivered_at IS NULL AND due_date IS NOT NULL AND due_date < current_date() "
        "AS is_overdue",
        "CASE WHEN delivered_at IS NULL AND due_date < current_date() "
        "     THEN datediff(current_date(), due_date) END AS days_overdue",
        "delivered_at IS NOT NULL AND due_date IS NOT NULL "
        "  AND to_date(delivered_at) <= due_date AS delivered_on_time",
        # -- throughput buckets --------------------------------------------
        # Pre-computed so a throughput chart is a GROUP BY and nothing else.
        "to_date(delivered_at) AS delivered_date",
        "to_date(date_trunc('WEEK', delivered_at)) AS delivered_week",
        "to_date(date_trunc('MONTH', delivered_at)) AS delivered_month",
        "to_date(date_trunc('MONTH', created_at)) AS created_month",
        # -- effort --------------------------------------------------------
        "coalesce(logged_seconds, time_spent_seconds) / 3600.0 AS logged_hours",
        "original_estimate_seconds / 3600.0 AS original_estimate_hours",
        "coalesce(logged_seconds, time_spent_seconds) "
        "  / nullif(original_estimate_seconds, 0) AS estimate_ratio",
        # -- shape ---------------------------------------------------------
        "coalesce(sprint_count, 0) > 1 AS spilled_across_sprints",
        "coalesce(reopen_count, 0) > 0 AS was_reopened",
        "coalesce(sprints_joined_after_start, 0) > 0 AS was_injected_mid_sprint",
    )
