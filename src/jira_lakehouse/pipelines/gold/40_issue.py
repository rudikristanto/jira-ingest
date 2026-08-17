"""`gold_issue` - the wide spine, and the table most questions land on.

One row per issue, always. `silver_issue_current` plus the lineage, plus the
normalised schedule, plus the baseline, plus the health verdict, plus the counters
that would otherwise be a window function in every query.

Built in two passes, and the reason is a cycle. An issue's health depends on the
health of the work below it - a paper whose epics are all off track is not on
track, whatever its own dates say - and that is a table depending on itself.
`gold_issue_base` breaks it: it computes every measurement and a first-pass
verdict with no input from below, and `gold_issue` rolls those verdicts up and
recomputes the verdict with them. Two passes rather than a recursion, and one
level of rollup is enough because `gold_issue_lineage` has already flattened the
tree - an initiative's descendants include its stories, not only its epics, so
nothing has to propagate hop by hop.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from jira_lakehouse.gold import schema as G
from jira_lakehouse.gold.model import gold_model
from jira_lakehouse.naming import gold_namer, silver_namer
from jira_lakehouse.silver.schema import silver_config

silver_name = silver_namer(spark)  # noqa: F821
gold_name = gold_namer(spark)  # noqa: F821

CONFIG = silver_config(spark, globals().get("__file__"))  # noqa: F821
MODEL = gold_model(spark, globals().get("__file__"), CONFIG.standard_columns)  # noqa: F821

ISSUE_CURRENT = silver_name("issue_current")
ISSUE_LINK = silver_name("issue_link")
LINEAGE = gold_name(G.ISSUE_LINEAGE)
STATUS_INTERVAL = gold_name(G.STATUS_INTERVAL)
BASELINE = gold_name(G.BASELINE)
DIVISION = gold_name(G.ISSUE_DIVISION)
ISSUE_BASE = gold_name(G.ISSUE_BASE)
STAMP = G.build_stamp(MODEL)

#: The lineage columns `gold_issue` carries flat. Everything, because this is the
#: table a dashboard filters and Genie reads, and a lineage join it has to get
#: right is a lineage join it will get wrong.
LINEAGE_COLS = [
    "issue_role",
    "space_role",
    "paper_id",
    "paper_key",
    "paper_role",
    "strategy_key",
    "permit_key",
    "permit_is_invisible",
    "initiative_key",
    "epic_key",
    "work_item_key",
    "subtask_key",
    "portfolio_key",
    "lineage_status",
    "lineage_depth",
    "is_ambiguous_paper",
    "is_ambiguous_permit",
    "permit_count",
    "paper_link_count",
    "initiative_count",
]

#: The spine columns this environment actually has, and the ones it does not.
#: The list itself is `schema.ISSUE_SPINE_COLUMNS`, in the wheel, because
#: `60_conformance.py` checks the same list against the same environment - and two
#: copies is how one of them gets a column added and the other does not.
SILVER_COLS, MISSING_SILVER_COLS = G.spine_columns(CONFIG.standard_columns)


# ---------------------------------------------------------------------------
# Pass one: every measurement, and a verdict with no input from below
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=ISSUE_BASE,
    comment=(
        f"Internal: the first pass of the issue spine. Query `{gold_name(G.ISSUE)}` "
        "instead - this one has the schedule, the baseline and the health measurements "
        "but no rollup from the work below each issue, so a paper whose epics are all "
        "off track still reads as on track here."
    ),
    cluster_by=["paper_key", "issue_id"],
)
def issue_base():
    issues = spark.read.table(ISSUE_CURRENT).selectExpr(  # noqa: F821
        *SILVER_COLS, G.story_points_sql(MODEL, CONFIG.standard_columns)
    )
    lineage = spark.read.table(LINEAGE).selectExpr("issue_id", *LINEAGE_COLS)  # noqa: F821

    # Where the actual dates come from when the custom fields are empty, and the
    # two markers cycle time is defined from.
    history = (
        spark.read.table(STATUS_INTERVAL)  # noqa: F821
        .groupBy("issue_id")
        .agg(
            F.expr("min(CASE WHEN is_first_indeterminate THEN entered_at END)").alias(
                "first_indeterminate_at"
            ),
            F.expr("min(CASE WHEN is_first_done THEN entered_at END)").alias("first_done_at"),
            F.expr("min(CASE WHEN funnel_stage = 'approved' THEN entered_at END)").alias(
                "approved_at"
            ),
            F.expr("max(CASE WHEN is_open THEN duration_days END)").alias("open_status_days"),
            F.count("*").alias("status_transition_count"),
        )
        .selectExpr("issue_id AS h_issue_id", "*")
        .drop("issue_id")
    )

    # The commitment, and how often it has moved since.
    baselines = (
        spark.read.table(BASELINE)  # noqa: F821
        .groupBy("issue_id")
        .agg(
            F.expr("min(CASE WHEN baseline_seq = 1 THEN baseline_end_date END)").alias(
                "baseline_end_date"
            ),
            F.expr("min(CASE WHEN baseline_seq = 1 THEN set_at END)").alias("baseline_set_at"),
            F.expr("max(baseline_seq) - 1").alias("rebaseline_count"),
            F.expr("sum(coalesce(shift_days, 0))").alias("total_shift_days"),
        )
        .selectExpr("issue_id AS b_issue_id", "*")
        .drop("issue_id")
    )

    # Blocked means an *open* blocker. A link to something already delivered is
    # history, not a risk, and counting it would keep an issue red forever.
    blocked = (
        spark.read.table(ISSUE_LINK)  # noqa: F821
        .where("lower(relationship) LIKE '%blocked by%'")
        .where("coalesce(related_status_category_key, 'new') <> 'done'")
        .groupBy("issue_id")
        .agg(F.count("*").alias("open_blocker_count"))
        .selectExpr("issue_id AS bl_issue_id", "open_blocker_count")
    )

    divisions = (
        spark.read.table(DIVISION)  # noqa: F821
        .groupBy("issue_id")
        .agg(
            F.expr("min(division_name)").alias("primary_division_name"),
            F.expr("min(division_id)").alias("primary_division_id"),
            F.countDistinct("division_id").alias("division_count"),
        )
        .selectExpr("issue_id AS d_issue_id", "*")
        .drop("issue_id")
    )

    joined = (
        issues.join(lineage, ["issue_id"], "left")
        .join(history, F.expr("issue_id = h_issue_id"), "left")
        .join(baselines, F.expr("issue_id = b_issue_id"), "left")
        .join(blocked, F.expr("issue_id = bl_issue_id"), "left")
        .join(divisions, F.expr("issue_id = d_issue_id"), "left")
    )

    # Pass 1a: the normalised schedule. A separate projection because the
    # backstop and every health measurement read columns this pass creates, and
    # SQL cannot reference an alias defined in the same SELECT.
    scheduled = joined.selectExpr(
        *SILVER_COLS,
        "story_points",
        *LINEAGE_COLS,
        "first_indeterminate_at",
        "first_done_at",
        "approved_at",
        "open_status_days",
        "coalesce(status_transition_count, 0) AS status_transition_count",
        "baseline_end_date",
        "baseline_set_at",
        "coalesce(rebaseline_count, 0) AS rebaseline_count",
        "coalesce(total_shift_days, 0) AS total_shift_days",
        "coalesce(open_blocker_count, 0) AS open_blocker_count",
        "coalesce(open_blocker_count, 0) > 0 AS is_blocked",
        "primary_division_id",
        "primary_division_name",
        "coalesce(division_count, 0) AS division_count",
        # The newest sprint the issue has belonged to. Guarded, because the
        # sprint field is canonical and an environment whose mapping does not
        # resolve it has no such column to read.
        (
            "element_at(sprint_names, -1) AS sprint_name"
            if "sprint_names" in SILVER_COLS
            else "CAST(NULL AS STRING) AS sprint_name"
        ),
        f"{MODEL.funnel_stage_sql()} AS funnel_stage",
        # The two `actual_*` slots land under `_raw` names, so pass 1b can publish
        # the plain ones without two columns of the same name in one SELECT.
        *G.date_columns(MODEL, G.RAW_SUFFIX),
    )

    # Pass 1b: the backstopped actuals, then the measurements over them. Three
    # projections rather than one because each reads columns the previous created,
    # and SQL cannot reference an alias defined in the same SELECT.
    backstopped = scheduled.selectExpr("*", *G.backstopped_actuals(MODEL)).drop(
        *G.raw_date_columns()
    )
    measured = backstopped.selectExpr(
        "*",
        *G.health_inputs(MODEL),
        # Nothing below this issue has been counted yet, so the verdict here is
        # the issue on its own. `gold_issue` recomputes it with the rollup.
        "0 AS descendant_count",
        "0 AS descendant_off_track_count",
    )
    return measured.selectExpr(
        "*",
        f"{G.health_status_sql(MODEL)} AS base_health_status",
        f"{G.completion_at_sql(MODEL)} AS completed_at",
        *STAMP,
    )


# ---------------------------------------------------------------------------
# Pass two: the rollup, and the verdict that accounts for it
# ---------------------------------------------------------------------------

#: The three ancestor keys every issue carries, and therefore the three grains a
#: rollup can be computed at in one pass. An issue belongs to at most one of them
#: as *itself*, which is what keeps the union one row per ancestor.
ROLLUP_KEYS = ("paper_key", "initiative_key", "epic_key")


#: The rollup's columns carry an `r_` prefix all the way to the final projection,
#: so joining them onto `gold_issue_base` cannot collide with a column of the same
#: meaning already on it. The published names are assigned once, at the end.
ROLLUP_AGGREGATES = (
    ("r_descendant_count", "count(*)"),
    ("r_descendant_done_count", "sum(CASE WHEN is_done THEN 1 ELSE 0 END)"),
    (
        "r_descendant_off_track_count",
        "sum(CASE WHEN base_health_status = 'off_track' THEN 1 ELSE 0 END)",
    ),
    (
        "r_descendant_at_risk_count",
        "sum(CASE WHEN base_health_status = 'at_risk' THEN 1 ELSE 0 END)",
    ),
    ("r_descendant_points", "sum(coalesce(story_points, 0))"),
    (
        "r_descendant_points_done",
        "sum(CASE WHEN is_done THEN coalesce(story_points, 0) ELSE 0 END)",
    ),
    # The earliest date anything below this issue is due: the next thing that can
    # slip, which is what a milestone column is for.
    ("r_next_descendant_end_date", "min(plan_end_date)"),
)


def _rollup(base, key: str):
    """Descendant counts for one ancestor level.

    Excludes the ancestor itself, so a paper's `descendant_count` is the work
    under it rather than the work under it plus one.
    """
    return (
        base.where(f"{key} IS NOT NULL AND issue_key <> {key}")
        .groupBy(F.col(key).alias("ancestor_key"))
        .agg(*[F.expr(sql).alias(name) for name, sql in ROLLUP_AGGREGATES])
    )


@dp.materialized_view(
    name=gold_name(G.ISSUE),
    comment=(
        "One row per Jira issue - always exactly one - and the table to reach for "
        "first. Carries the issue as it is now, its whole portfolio ancestry "
        "(paper_key, permit_key, initiative_key, epic_key, strategy_key), a normalised "
        "schedule that means the same thing on a paper and on a sub-task "
        "(plan_start_date, plan_end_date, plan_go_live_date, actual_start_at, "
        "actual_end_at, each with a *_source column naming the field it came from), "
        "the committed baseline and how far the plan has moved from it, and one health "
        "verdict with the sentence behind it. "
        "`health_status` is delivered / cancelled / unscheduled / off_track / at_risk / "
        "late_start / on_track; `health_reason` says which rule fired; `risk_score` "
        "(0-100) is the ordering behind 'what is most at risk right now'. "
        "`days_overdue` is measured against the current plan, `slip_days` against the "
        "commitment - a project can be neither overdue nor on plan. Thresholds come "
        "from conf/gold.yml, and `_gold_model_version` says which revision of them "
        "produced these numbers."
    ),
    cluster_by=["paper_key", "issue_id"],
)
def issue():
    base = spark.read.table(ISSUE_BASE)  # noqa: F821

    rolled = _rollup(base, ROLLUP_KEYS[0])
    for key in ROLLUP_KEYS[1:]:
        rolled = rolled.unionByName(_rollup(base, key))
    # An issue is its own paper, initiative or epic in at most one of the three
    # groupings, so this is already one row per ancestor. The re-aggregate is a
    # guard against a key appearing at two levels - which would be a data defect
    # rather than a shape - not a real reshape.
    rolled = rolled.groupBy("ancestor_key").agg(
        *[
            F.expr(f"{'min' if name.endswith('_date') else 'sum'}({name})").alias(name)
            for name, _sql in ROLLUP_AGGREGATES
        ]
    )

    children = (
        base.where("parent_issue_key IS NOT NULL")
        .groupBy(F.col("parent_issue_key").alias("c_parent_key"))
        .agg(
            F.count("*").alias("c_child_count"),
            F.expr("sum(CASE WHEN is_done THEN 1 ELSE 0 END)").alias("c_child_done_count"),
        )
    )

    # The two placeholder zeroes from pass one are dropped before the real
    # numbers arrive; everything else pass one decided is kept as it stands.
    enriched = (
        spark.read.table(ISSUE_BASE)  # noqa: F821
        .drop("descendant_count", "descendant_off_track_count")
        .join(rolled, F.expr("issue_key = ancestor_key"), "left")
        .join(children, F.expr("issue_key = c_parent_key"), "left")
        .selectExpr(
            "*",
            "coalesce(r_descendant_count, 0) AS descendant_count",
            "coalesce(r_descendant_done_count, 0) AS descendant_done_count",
            "coalesce(r_descendant_off_track_count, 0) AS descendant_off_track_count",
            "coalesce(r_descendant_at_risk_count, 0) AS descendant_at_risk_count",
            "coalesce(r_descendant_points, 0) AS descendant_points",
            "coalesce(r_descendant_points_done, 0) AS descendant_points_done",
            "r_next_descendant_end_date AS next_descendant_end_date",
            "coalesce(c_child_count, 0) AS child_count",
            "coalesce(c_child_done_count, 0) AS child_done_count",
        )
        .drop(
            *[name for name, _sql in ROLLUP_AGGREGATES],
            "c_child_count",
            "c_child_done_count",
            "ancestor_key",
            "c_parent_key",
        )
    )

    # Progress, both ways. A leaf has no descendants, so its progress is its own
    # state - which is what makes an average over mixed grain behave.
    progressed = enriched.selectExpr(
        "*",
        """CASE WHEN descendant_count > 0
                 THEN round(descendant_done_count / descendant_count, 4)
                 WHEN is_done THEN 1.0 ELSE 0.0 END AS pct_complete_by_count""",
        """CASE WHEN coalesce(descendant_points, 0) > 0
                 THEN round(descendant_points_done / descendant_points, 4)
                 WHEN is_done AND coalesce(story_points, 0) > 0 THEN 1.0
                 WHEN coalesce(story_points, 0) > 0 THEN 0.0 END AS pct_complete_by_points""",
    )

    # The verdict, recomputed now that the work below each issue has been counted,
    # and the reason and the score that go with it.
    return progressed.selectExpr(
        "*",
        f"{G.health_status_sql(MODEL)} AS health_status",
        f"{G.pct_complete_sql(MODEL)} AS pct_complete",
        "coalesce(next_descendant_end_date, plan_end_date) AS next_milestone_date",
    ).selectExpr(
        "*",
        f"{G.health_reason_sql(MODEL)} AS health_reason",
        f"{G.risk_score_sql()} AS risk_score",
        f"{G.rag_disagreement_sql()} AS rag_disagrees",
    )
