"""The conformed dimensions, and the place the id cast finally happens.

Eight of them, all thin. Seven are projections over silver's dimension views with
the semantic model's vocabulary joined on - `issue_role` onto the issue types,
`space_role` onto the projects, `funnel_stage` onto the statuses - and one,
`gold_dim_date`, is generated, because nothing upstream has a row per day and
"last quarter" has to resolve to something.

Why the ids become BIGINT here
------------------------------
Silver publishes every numeric-looking key as a STRING, deliberately: seven of its
22 reference keys are not numbers at all, so a uniform cast is impossible there,
and casting only *some* of them would put the cast in two places - the fact and
the dimension, written by two different pieces of code - where a mismatch is a
join that silently returns nothing.

Gold is one layer and one author, so the cast happens once, from
`schema.id_sql`, on both sides of every join. `ORDER BY project_id` sorts the way
a person expects, and Genie stops emitting string comparisons against numbers.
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
STAMP = G.build_stamp(MODEL)


# ---------------------------------------------------------------------------
# The date spine
# ---------------------------------------------------------------------------

FISCAL_START = int(MODEL.policy_value("fiscal_year_start_month"))
SPINE_START = str(MODEL.policy_value("date_spine_start"))
SPINE_AHEAD = int(MODEL.policy_value("date_spine_end_years_ahead"))


@dp.materialized_view(
    name=gold_name(G.DIM_DATE),
    comment=(
        "One row per calendar day, from the configured spine start to a few years "
        "ahead. Carries the fiscal calendar from `policy.fiscal_year_start_month`, so "
        "'last quarter' resolves the way the business means it rather than the way the "
        "calendar does. `fiscal_year` is the calendar year the fiscal year *starts* in: "
        "with a July start, 2026-08-01 and 2027-05-01 are both fiscal_year 2026."
    ),
)
def dim_date():
    days = spark.sql(  # noqa: F821
        "SELECT explode(sequence("
        f"  to_date('{SPINE_START}'),"
        f"  add_months(current_date(), {SPINE_AHEAD * 12}),"
        "   interval 1 day)) AS date_key"
    )
    # The fiscal month index: 0 for the first month of the fiscal year, 11 for
    # the last. Everything fiscal is derived from it, so the offset arithmetic
    # exists in exactly one place.
    fiscal_month = f"pmod(month(date_key) - {FISCAL_START}, 12)"
    return days.selectExpr(
        "date_key",
        "year(date_key) AS calendar_year",
        "quarter(date_key) AS calendar_quarter",
        "month(date_key) AS calendar_month",
        "date_format(date_key, 'MMMM') AS month_name",
        "weekofyear(date_key) AS iso_week",
        "date_trunc('WEEK', date_key) AS week_start_date",
        "date_trunc('MONTH', date_key) AS month_start_date",
        "date_trunc('QUARTER', date_key) AS quarter_start_date",
        f"year(date_key) - CASE WHEN {fiscal_month} > month(date_key) - 1 "
        f"    THEN 1 ELSE 0 END AS fiscal_year",
        f"floor({fiscal_month} / 3) + 1 AS fiscal_quarter",
        f"{fiscal_month} + 1 AS fiscal_month",
        f"{MODEL.is_working_day_sql('date_key')} AS is_working_day",
        "extract(DAYOFWEEK_ISO FROM date_key) AS iso_weekday",
        "date_format(date_key, 'EEEE') AS weekday_name",
        "date_key = current_date() AS is_today",
        "date_key < current_date() AS is_past",
        *STAMP,
    )


# ---------------------------------------------------------------------------
# Issue types, statuses, projects - silver's views plus gold's vocabulary
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=gold_name(G.DIM_ISSUE_TYPE),
    comment=(
        "One row per Jira issue type, with the portfolio `issue_role` the semantic "
        "model assigns it: strategy_paper, project_paper, work_paper, permit, "
        "initiative, epic, story, task, bug, subtask - or `other` for a type "
        "conf/gold.yml names nowhere. `other` is not an error; it is the "
        "template-driven half of the estate, and gold_model_exception counts it."
    ),
)
def dim_issue_type():
    return spark.read.table(silver_name("issue_types")).selectExpr(  # noqa: F821
        G.id_sql("issue_type_id"),
        "issue_type_name",
        "issue_type_description",
        f"{MODEL.role_sql('issue_type_name')} AS issue_role",
        "hierarchy_level",
        "is_subtask",
        "scope_type",
        *STAMP,
    )


@dp.materialized_view(
    name=gold_name(G.DIM_STATUS),
    comment=(
        "One row per Jira status, with both classifications on it: Jira's own "
        "`status_category_key` (new / indeterminate / done), which is what cycle time "
        "is built on, and the `funnel_stage` conf/gold.yml assigns by name (draft / "
        "in_review / approved / rejected / cancelled / delivered), which is what the "
        "approval funnel counts. A status named nowhere gets stage `other`."
    ),
)
def dim_status():
    return spark.read.table(silver_name("status")).selectExpr(  # noqa: F821
        G.id_sql("status_id"),
        "status_name",
        "status_description",
        "status_category_key",
        "status_category_name",
        f"{MODEL.funnel_stage_sql('status_name')} AS funnel_stage",
        "scope_type",
        *STAMP,
    )


@dp.materialized_view(
    name=gold_name(G.DIM_PROJECT),
    comment=(
        "One row per Jira project, with the `space_role` conf/gold.yml assigns: "
        "planning (PPM), governance (ARB), or delivery (everything else). This is the "
        "table that answers 'which spaces are we delivering out of'."
    ),
)
def dim_project():
    return spark.read.table(silver_name("projects")).selectExpr(  # noqa: F821
        G.id_sql("project_id"),
        "project_key",
        "project_name",
        f"{MODEL.space_role_sql('project_key')} AS space_role",
        "project_type_key",
        "project_style",
        "project_category_name",
        "lead_display_name",
        "is_archived",
        "is_private",
        *STAMP,
    )


@dp.materialized_view(
    name=gold_name(G.DIM_PERSON),
    comment=(
        "One row per Atlassian account seen on this site. `account_id` is the join key "
        "everywhere gold names a person; `display_name` is what a dashboard shows and "
        "what Genie is given, because nobody asks a question about an account id."
    ),
)
def dim_person():
    return spark.read.table(silver_name("users")).selectExpr(  # noqa: F821
        "account_id",
        "display_name",
        "email_address",
        "account_type",
        "is_active",
        *STAMP,
    )


@dp.materialized_view(
    name=gold_name(G.DIM_SPRINT),
    comment=(
        "One row per sprint - silver has already collapsed Jira's (sprint, board) "
        "grain, so this joins on sprint_id without fanning out. Carries the dates "
        "velocity is bucketed by."
    ),
)
def dim_sprint():
    return spark.read.table(silver_name("sprints")).selectExpr(  # noqa: F821
        G.id_sql("sprint_id"),
        "sprint_name",
        "sprint_state",
        "sprint_goal",
        G.id_sql("origin_board_id"),
        "start_at",
        "end_at",
        "complete_at",
        "CAST(start_at AS DATE) AS start_date",
        "CAST(end_at AS DATE) AS end_date",
        *STAMP,
    )


# ---------------------------------------------------------------------------
# Team and division - built from the issues, because Jira has no endpoint for them
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=gold_name(G.DIM_TEAM),
    comment=(
        "One row per Atlassian team that appears on an issue. Built from the issues "
        "rather than from an endpoint, because the team field is a custom field and "
        "Jira exposes no team directory through the REST API this pipeline reads."
    ),
)
def dim_team():
    return (
        spark.read.table(ISSUE_CURRENT)  # noqa: F821
        .where("team_id IS NOT NULL")
        .groupBy("team_id", "team_name")
        .agg(F.count("*").alias("issue_count"))
        .selectExpr("team_id", "team_name", "issue_count", *STAMP)
    )


@dp.materialized_view(
    name=gold_name(G.DIM_DIVISION),
    comment=(
        "One row per tech delivery division, unioned from the two fields that carry it "
        "- the single-select on project and work papers, and the multi-select on "
        "strategy papers - keyed on the division id so a rename does not split it in "
        "two. This is the seam the HR and finance join lands on: when that data "
        "arrives it is a join to an existing key rather than a redesign."
    ),
)
def dim_division():
    issues = spark.read.table(ISSUE_CURRENT)  # noqa: F821
    single = issues.selectExpr(
        "CAST(tech_delivery_division_id AS BIGINT) AS division_id",
        "tech_delivery_division_name AS division_name",
        "'single_select' AS division_source",
    ).where("division_id IS NOT NULL")
    # The multi-select is two parallel arrays - ids and names, from the same
    # field, same order - so they are zipped rather than exploded separately,
    # which would produce the cross product.
    multi = (
        issues.where("tech_delivery_division_ids IS NOT NULL")
        .selectExpr(
            "explode(arrays_zip(tech_delivery_division_ids, tech_delivery_division_names)) AS z"
        )
        .selectExpr(
            "CAST(z.tech_delivery_division_ids AS BIGINT) AS division_id",
            "z.tech_delivery_division_names AS division_name",
            "'multi_select' AS division_source",
        )
        .where("division_id IS NOT NULL")
    )
    return (
        single.unionByName(multi)
        .groupBy("division_id")
        # The newest spelling of the name wins by ordering, and both sources are
        # recorded, because "why does this division only appear on strategy
        # papers" is a real question about how the two fields are used.
        .agg(
            F.max("division_name").alias("division_name"),
            F.collect_set("division_source").alias("division_sources"),
        )
        .selectExpr("division_id", "division_name", "array_sort(division_sources) AS division_sources", *STAMP)
    )
