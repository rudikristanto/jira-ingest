"""The portfolio chain, and the one relationship gold keeps as a bridge.

`gold_issue_lineage` is the most valuable table in the layer and the only
genuinely hard one: it composes the parent tree inside each space with the
"relates to" links across them, and publishes one row per issue carrying every
ancestor key. The recipe is in `jira_lakehouse.gold.lineage`, which is plain
importable Python so `tests/test_gold_lineage.py` can check the ragged shapes -
a story with no epic, an epic with no initiative - without a Spark.

`gold_issue_division` is the exception to the one-row-per-issue rule, and it is
deliberate. Divisions are a genuine many-to-many: the multi-select on a strategy
paper legitimately names three of them. So the wide table carries the single
value and a count, and this table carries the full relationship with an
allocation weight, so a division-level rollup can be made additive on purpose
rather than by accident.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from jira_lakehouse.gold import schema as G
from jira_lakehouse.gold.lineage import build_lineage
from jira_lakehouse.gold.model import gold_model
from jira_lakehouse.naming import gold_namer, silver_namer
from jira_lakehouse.silver.schema import silver_config

silver_name = silver_namer(spark)  # noqa: F821
gold_name = gold_namer(spark)  # noqa: F821

CONFIG = silver_config(spark, globals().get("__file__"))  # noqa: F821
MODEL = gold_model(spark, globals().get("__file__"), CONFIG.standard_columns)  # noqa: F821

ISSUE_CURRENT = silver_name("issue_current")
ISSUE_LINK = silver_name("issue_link")
STAMP = G.build_stamp(MODEL)

#: The role and space of every issue, which is what both datasets below start
#: from. Resolved here rather than read off `gold_issue`, because `gold_issue`
#: reads the lineage - taking it from there would be a cycle in the graph.
SPINE = [
    "issue_id",
    "issue_key",
    "project_key",
    "parent_issue_id",
    "created_at",
    f"{MODEL.role_sql()} AS issue_role",
    f"{MODEL.space_role_sql()} AS space_role",
]


@dp.materialized_view(
    name=gold_name(G.ISSUE_LINEAGE),
    comment=(
        "One row per issue - always, never more - with its whole portfolio ancestry "
        "resolved: strategy_key, paper_key, permit_key, initiative_key, epic_key, "
        "work_item_key, subtask_key, and portfolio_key (the strategy if there is one, "
        "else the paper standing alone). 'Which stories belong to PPM-123' is a WHERE "
        "clause here instead of a recursive query. Ancestors are assigned by their "
        "role, not their distance, so an epic with no initiative or a story with no "
        "epic still lands in the right slots. `lineage_status` says how completely "
        "each issue fits the model: `complete`, `no_paper`, `no_permit`, "
        "`no_initiative`, `ambiguous_paper`, `orphan`, `cycle`, `too_deep`, or "
        "`unmodelled` for an issue type conf/gold.yml names nowhere. GROUP BY it for "
        "the coverage number that belongs next to any portfolio tile."
    ),
    cluster_by=["paper_key", "issue_id"],
)
def issue_lineage():
    issues = spark.read.table(ISSUE_CURRENT).selectExpr(*SPINE)  # noqa: F821
    links = spark.read.table(ISSUE_LINK)  # noqa: F821
    return build_lineage(issues, links, MODEL).selectExpr("*", *STAMP)


@dp.materialized_view(
    name=gold_name(G.ISSUE_DIVISION),
    comment=(
        "One row per (issue, tech delivery division). The bridge for the one genuine "
        "many-to-many in the model: the multi-select on a strategy paper names several "
        "divisions and all of them are true. `allocation_weight` is 1/n, so SUM over "
        "this table is additive - a paper with three divisions contributes a third to "
        "each. Use `gold_issue.primary_division_name` for the single-value case; use "
        "this one when the rollup has to add up. Divisions are inherited down the "
        "chain: a story carries its paper's divisions, because the division is a "
        "property of the funded work rather than of the ticket."
    ),
    cluster_by=["division_id", "issue_id"],
)
def issue_division():
    issues = spark.read.table(ISSUE_CURRENT).selectExpr(  # noqa: F821
        "issue_id",
        "issue_key",
        "tech_delivery_division_id",
        "tech_delivery_division_name",
        "tech_delivery_division_ids",
        "tech_delivery_division_names",
    )
    lineage = spark.read.table(gold_name(G.ISSUE_LINEAGE)).selectExpr(  # noqa: F821
        "issue_id", "issue_key AS l_issue_key", "issue_role", "paper_id", "paper_key"
    )

    # An issue's own divisions, from whichever of the two fields carries them.
    # The multi-select's two arrays are zipped rather than exploded separately -
    # separate explodes would produce the cross product of ids and names.
    single = issues.where("tech_delivery_division_id IS NOT NULL").selectExpr(
        "issue_id",
        "CAST(tech_delivery_division_id AS BIGINT) AS division_id",
        "tech_delivery_division_name AS division_name",
    )
    multi = (
        issues.where("size(coalesce(tech_delivery_division_ids, array())) > 0")
        .selectExpr(
            "issue_id",
            "explode(arrays_zip(tech_delivery_division_ids, tech_delivery_division_names)) AS z",
        )
        .selectExpr(
            "issue_id",
            "CAST(z.tech_delivery_division_ids AS BIGINT) AS division_id",
            "z.tech_delivery_division_names AS division_name",
        )
    )
    own = single.unionByName(multi).where("division_id IS NOT NULL").distinct()

    # The paper's divisions, which everything under it inherits. Joined on
    # paper_id rather than climbed again: the lineage already did the climb, and
    # doing it twice is where two answers to the same question come from.
    paper_divisions = own.selectExpr(
        "issue_id AS pd_paper_id", "division_id AS pd_division_id", "division_name AS pd_division_name"
    )
    resolved = (
        lineage.join(own, ["issue_id"], "left")
        .join(paper_divisions, F.expr("paper_id = pd_paper_id"), "left")
        .selectExpr(
            "issue_id",
            "l_issue_key AS issue_key",
            "issue_role",
            "paper_key",
            "coalesce(division_id, pd_division_id) AS division_id",
            "coalesce(division_name, pd_division_name) AS division_name",
            "CASE WHEN division_id IS NOT NULL THEN 'own' ELSE 'inherited' END AS division_origin",
        )
        .where("division_id IS NOT NULL")
        .distinct()
    )
    return resolved.selectExpr(
        "*",
        "count(*) OVER (PARTITION BY issue_id) AS division_count",
        "1.0 / count(*) OVER (PARTITION BY issue_id) AS allocation_weight",
        *STAMP,
    )
