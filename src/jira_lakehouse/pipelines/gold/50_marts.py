"""The consumption layer: one grain per question shape.

======================  =======================================================
``gold_completion``     one row per completion event - throughput and velocity
``gold_issue_daily``    one row per (date, portfolio issue) - trend
``gold_paper``          one row per paper - the executive table
``gold_initiative``     one row per initiative, with progress both ways
``gold_permit``         one row per permit, with governance-to-execution latency
``gold_traceability``   one row per leaf issue, whole chain denormalised
======================  =======================================================

Four of the six are filters over `gold_issue` with a few columns added, because
the rollups they need were computed once in `40_issue.py`. That is the point: a
view that aggregates is a view that gets slow exactly when an executive opens it,
and a second copy of "percent complete" is a second definition nobody agreed to.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from jira_lakehouse.gold import schema as G
from jira_lakehouse.gold.model import PAPER_ROLES, gold_model, in_list
from jira_lakehouse.naming import gold_namer, silver_namer
from jira_lakehouse.silver.schema import silver_config

silver_name = silver_namer(spark)  # noqa: F821
gold_name = gold_namer(spark)  # noqa: F821

# Silver's column set is passed in every module, not only the ones that need the
# validation: `gold_model` caches per file path, so whichever module the pipeline
# loads first decides what the cached model knows. Omitting it here would make the
# `dates:` and `gates:` checks depend on module load order, which is exactly the
# kind of bug that shows up as two of these tables disagreeing.
CONFIG = silver_config(spark, globals().get("__file__"))  # noqa: F821
MODEL = gold_model(spark, globals().get("__file__"), CONFIG.standard_columns)  # noqa: F821

ISSUE = gold_name(G.ISSUE)
LINEAGE = gold_name(G.ISSUE_LINEAGE)
BASELINE = gold_name(G.BASELINE)
SCD2_CHANGELOG = silver_name("issue_scd2_changelog")
STAMP = G.build_stamp(MODEL)

SPINE_START = str(MODEL.policy_value("date_spine_start"))


def issues(*columns: str):
    """A fresh read of the issue spine. Fresh, because four of these self-join it."""
    frame = spark.read.table(ISSUE)  # noqa: F821
    return frame.selectExpr(*columns) if columns else frame


# ---------------------------------------------------------------------------
# Throughput
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=gold_name(G.COMPLETION),
    comment=(
        "One row per issue that has been completed, dated by `completed_at` from "
        "`policy.completion_event` (by default the first transition into a done "
        "status). GROUP BY completed_date for throughput and velocity: 'how many moved "
        "to done in the last 30 days' is a filter here. "
        "This is a separate table from gold_issue.is_done on purpose - an issue can be "
        "reopened, so 'how many are done now' and 'how many moved to done last month' "
        "are different numbers that get asked in nearly the same words, and keeping "
        "them apart is what stops the wrong one being served. `missed_due_date` marks "
        "the ones that landed after their plan: that is lateness, and is not the same "
        "question as a due date being pushed out, which is gold_baseline."
    ),
    cluster_by=["completed_date"],
)
def completion():
    return (
        issues()
        .where("completed_at IS NOT NULL")
        .selectExpr(
            "issue_id",
            "issue_key",
            "summary",
            "issue_role",
            "issue_type_name",
            "project_key",
            "completed_at",
            "CAST(completed_at AS DATE) AS completed_date",
            "story_points",
            "assignee_display_name",
            "team_name",
            "sprint_name",
            "primary_division_name",
            "plan_end_date",
            "baseline_end_date",
            "actual_start_at",
            "lead_time_days",
            "cycle_time_days",
            "CAST(completed_at AS DATE) > plan_end_date AS missed_due_date",
            "datediff(CAST(completed_at AS DATE), plan_end_date) AS days_late_vs_plan",
            "datediff(CAST(completed_at AS DATE), baseline_end_date) AS days_late_vs_commitment",
            "paper_key",
            "portfolio_key",
            "strategy_key",
            "initiative_key",
            "epic_key",
            *STAMP,
        )
    )


# ---------------------------------------------------------------------------
# Trend
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=gold_name(G.ISSUE_DAILY),
    comment=(
        "One row per (day, portfolio issue): papers, permits, initiatives and epics "
        "only, which is thousands of issues rather than hundreds of thousands and so a "
        "few million rows a year. GROUP BY snapshot_date for any 'over time' question - "
        "how the overdue count moved, how far the portfolio drifted from its "
        "commitments, how health shifted quarter on quarter. "
        "Built from silver_issue_scd2_changelog, which reconstructs each issue's state "
        "from Jira's own changelog and backdates version 1 to created_at, so the "
        "history is honest from before ingestion started rather than beginning on the "
        "day the pipeline was first run. Story-level trend is not here and does not "
        "need to be: throughput comes from gold_completion by completed_date and "
        "slippage from gold_baseline by set_date."
    ),
    cluster_by=["snapshot_date"],
)
def issue_daily():
    portfolio = (
        spark.read.table(LINEAGE)  # noqa: F821
        .where(G.portfolio_role_filter())
        .selectExpr(
            "issue_id",
            "issue_key AS l_issue_key",
            "issue_role",
            "space_role",
            "paper_key",
            "portfolio_key",
            "strategy_key",
            "permit_key",
            "initiative_key",
            "epic_key",
        )
    )
    # The commitment is version 1 and does not move, so it is a scalar per issue
    # rather than something that has to be looked up per day.
    commitment = (
        spark.read.table(BASELINE)  # noqa: F821
        .where("baseline_seq = 1")
        .selectExpr("issue_id AS c_issue_id", "baseline_end_date")
    )

    versions = (
        spark.read.table(SCD2_CHANGELOG)  # noqa: F821
        .join(portfolio, ["issue_id"], "inner")
        .selectExpr(
            "*",
            f"greatest(CAST(valid_from_at AS DATE), to_date('{SPINE_START}')) AS _from_date",
            # `valid_to_at` is exclusive, so the last day this version was in
            # force is the day before it. An open version runs to today.
            "least(coalesce(date_sub(CAST(valid_to_at AS DATE), 1), current_date()), "
            "      current_date()) AS _to_date",
        )
        # `sequence` raises on reversed boundaries rather than returning empty, so
        # the versions that closed before the spine starts are filtered, not
        # clamped. They are genuinely outside the window being published.
        .where("_from_date <= _to_date")
    )

    daily = versions.selectExpr(
        "issue_id",
        "l_issue_key AS issue_key",
        "issue_role",
        "space_role",
        "paper_key",
        "portfolio_key",
        "strategy_key",
        "permit_key",
        "initiative_key",
        "epic_key",
        "status_name",
        "status_category_key",
        f"{MODEL.funnel_stage_sql()} AS funnel_stage",
        f"{MODEL.date_sql('plan_end')} AS plan_end_date",
        f"{MODEL.date_sql('plan_start')} AS plan_start_date",
        "explode(sequence(_from_date, _to_date, interval 1 day)) AS snapshot_date",
    )

    return (
        daily.join(commitment, F.expr("issue_id = c_issue_id"), "left")
        .selectExpr(
            "snapshot_date",
            G.id_sql("issue_id"),
            "issue_key",
            "issue_role",
            "space_role",
            "status_name",
            "status_category_key",
            "funnel_stage",
            "plan_start_date",
            "plan_end_date",
            "baseline_end_date",
            "status_category_key = 'done' AS was_done",
            "plan_end_date < snapshot_date AND status_category_key <> 'done' AS was_overdue",
            """CASE WHEN plan_end_date < snapshot_date AND status_category_key <> 'done'
                     THEN datediff(snapshot_date, plan_end_date) ELSE 0 END AS days_overdue""",
            "datediff(plan_end_date, baseline_end_date) AS slip_days",
            "paper_key",
            "portfolio_key",
            "strategy_key",
            "permit_key",
            "initiative_key",
            "epic_key",
            *STAMP,
        )
    )


# ---------------------------------------------------------------------------
# The executive grain
# ---------------------------------------------------------------------------

#: What a permit contributes to its paper. Prefixed, because the paper already has
#: a `status_name` and a `health_status` of its own and the two must not be
#: confused on a dashboard - "the permit is approved, the paper is in review" is a
#: sentence somebody needs to be able to write.
PERMIT_COLS = [
    "issue_key AS permit_issue_key",
    "status_name AS permit_status_name",
    "funnel_stage AS permit_funnel_stage",
    "plan_start_date AS permit_start_date",
    "plan_end_date AS permit_due_date",
    "health_status AS permit_health_status",
    "actual_end_at AS permit_completed_at",
]


@dp.materialized_view(
    name=gold_name(G.PAPER),
    comment=(
        "One row per paper - strategy, project or work - and the executive table. "
        "Everything gold_issue carries, plus the permit's status and dates, plus the "
        "rollups from the whole chain below: initiative_count, descendant_count, "
        "pct_complete, descendant_off_track_count, next_milestone_date. "
        "'Which projects are most at risk right now' is ORDER BY risk_score DESC here. "
        "'Which were rebaselined more than once' is rebaseline_count > 1. "
        "`health_reason` says why any of them is red."
    ),
    cluster_by=["paper_key"],
)
def paper():
    permits = issues(*PERMIT_COLS)
    return (
        issues()
        .where(f"issue_role {in_list(PAPER_ROLES, lower=False)}")
        .join(permits, F.expr("permit_key = permit_issue_key"), "left")
        .drop("permit_issue_key")
    )


@dp.materialized_view(
    name=gold_name(G.INITIATIVE),
    comment=(
        "One row per initiative, with its paper and permit attached and progress "
        "published both ways - `pct_complete_by_count` and `pct_complete_by_points`. "
        "`pct_complete` is whichever `policy.progress_basis` names, so 'which "
        "initiatives are less than 25% complete' is one predicate. Count is the "
        "default because it never returns NULL; points are the better measure "
        "wherever they are actually filled in."
    ),
    cluster_by=["paper_key"],
)
def initiative():
    papers = issues(
        "issue_key AS p_paper_key",
        "summary AS paper_summary",
        "funnel_stage AS paper_funnel_stage",
        "health_status AS paper_health_status",
    )
    return (
        issues()
        .where("issue_role = 'initiative'")
        .join(papers, F.expr("paper_key = p_paper_key"), "left")
        .drop("p_paper_key")
    )


@dp.materialized_view(
    name=gold_name(G.PERMIT),
    comment=(
        "One row per permit to build, with its paper and the gap between the permit "
        "being granted and delivery actually starting - the governance-to-execution "
        "latency nothing else measures. A large `days_to_delivery_start` on an "
        "approved permit is capacity that was authorised and not used."
    ),
    cluster_by=["paper_key"],
)
def permit():
    papers = issues(
        "issue_key AS p_paper_key",
        "summary AS paper_summary",
        "funnel_stage AS paper_funnel_stage",
        "plan_end_date AS paper_plan_end_date",
    )
    # The earliest delivery start under the same paper: when work really began,
    # whatever the permit says.
    starts = (
        issues("paper_key", "issue_role", "actual_start_at")
        .where("issue_role IN ('initiative', 'epic') AND actual_start_at IS NOT NULL")
        .groupBy("paper_key")
        .agg(F.min("actual_start_at").alias("delivery_started_at"))
        .selectExpr("paper_key AS s_paper_key", "delivery_started_at")
    )
    return (
        issues()
        .where("issue_role = 'permit'")
        .join(papers, F.expr("paper_key = p_paper_key"), "left")
        .join(starts, F.expr("paper_key = s_paper_key"), "left")
        .selectExpr(
            "*",
            "delivery_started_at",
            "datediff(CAST(delivery_started_at AS DATE), plan_end_date) "
            "  AS days_to_delivery_start",
        )
        .drop("p_paper_key", "s_paper_key")
    )


@dp.materialized_view(
    name=gold_name(G.TRACEABILITY),
    comment=(
        "One row per issue with the whole chain denormalised - strategy, paper, permit, "
        "initiative, epic, work item, sub-task - keys *and* summaries, so the chain "
        "reads without seven joins. This is the table to export when somebody asks for "
        "evidence, and the one to answer 'show me the full chain for PPM-123' from. "
        "`lineage_status` says how complete each chain is; filter on "
        "lineage_status = 'complete' for the fully traceable subset and read the rest "
        "as the worklist."
    ),
    cluster_by=["strategy_key", "paper_key"],
)
def traceability():
    def level(prefix: str):
        return issues(
            f"issue_key AS {prefix}_join_key",
            f"summary AS {prefix}_summary",
            f"status_name AS {prefix}_status_name",
            f"health_status AS {prefix}_health_status",
        )

    frame = issues()
    for prefix, key in (
        ("strategy", "strategy_key"),
        ("paper", "paper_key"),
        ("permit", "permit_key"),
        ("initiative", "initiative_key"),
        ("epic", "epic_key"),
    ):
        frame = frame.join(level(prefix), F.expr(f"{key} = {prefix}_join_key"), "left")

    return frame.selectExpr(
        "issue_id",
        "issue_key",
        "summary",
        "issue_role",
        "issue_type_name",
        "project_key",
        "space_role",
        "lineage_status",
        "lineage_depth",
        "strategy_key",
        "strategy_summary",
        "paper_key",
        "paper_role",
        "paper_summary",
        "paper_status_name",
        "paper_health_status",
        "permit_key",
        "permit_summary",
        "permit_status_name",
        "permit_is_invisible",
        "initiative_key",
        "initiative_summary",
        "initiative_status_name",
        "initiative_health_status",
        "epic_key",
        "epic_summary",
        "epic_status_name",
        "epic_health_status",
        "work_item_key",
        "subtask_key",
        "status_name",
        "health_status",
        "plan_end_date",
        "baseline_end_date",
        "actual_end_at",
        "pct_complete",
        "primary_division_name",
        "team_name",
        *STAMP,
    )
