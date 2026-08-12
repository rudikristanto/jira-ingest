"""The 22 dimension views: `silver_projects`, `silver_status`, `silver_users`, ...

Every entity in `jira_lakehouse.specs` that Jira only offers as a full re-read
lands in bronze as VARIANT payloads and surfaces here as a dimension with real
columns. One view per entity, driven off the registry, so a new `FullSpec` gains
its dimension on the next deploy exactly as it gains its bronze table.

Current means "the newest extractor run"
----------------------------------------
Every run re-reads these endpoints in full, so `silver.sources.newest_run` is the
whole delete story for all 22 tables: a project, component, sprint or group that
no longer comes back is simply absent from the newest snapshot. No tombstones, no
reconciliation, no per-entity special cases.

That is a whole-table maximum on `_seq`, not a per-key one, and the difference is
the point. Per key would keep the last row of an entity that has since been
deleted, because its newest row is still its newest row.

Where the columns come from
---------------------------
`jira_lakehouse.silver.reference`, in the wheel, so the 300 lines of column lists
are importable and unit-tested rather than executable only inside a pipeline. It
is also where the reasoning lives - why the ids stay STRING, why the fan-out
stamps are read on four tables and nowhere else, and what happens to an entity
that has no projection yet.

Materialized views, not views. Lakeflow publishes tables and materialized views;
there is no declarative published-`VIEW` dataset. The MV also brings a schema and
a comment into Unity Catalog that a plain view would not.

`sprints` is the one exception to the one-view-per-entity loop, and it is a real
improvement rather than a liberty - see below.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from jira_lakehouse.naming import bronze_namer, silver_namer
from jira_lakehouse.silver import reference as R
from jira_lakehouse.silver import schema as S
from jira_lakehouse.silver.sources import newest_run

bronze_name = bronze_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

#: `sprints` is republished at a different grain, so it is defined by hand below
#: rather than by the loop.
RESHAPED = {"sprints"}


def define_dimension(entity: str) -> None:
    """Factory so each closure captures its own entity (see the LDP for-loop caveat).

    Decorating inside a bare loop closes over the loop variable, and every view
    ends up reading whichever entity happened to be last - 22 views, all holding
    projects. Same footgun as `00_landing.py` and `25_issue_children.py`, same fix.
    """
    columns, note = R.projection(entity)
    # Joined rather than interpolated: `note` is empty for the 22 entities that
    # have a real projection and `comment` is empty for most FullSpecs, and
    # f-stringing them anyway leaves double spaces in the table comment.
    comment = " ".join(
        part
        for part in (
            f"Jira `{entity}` as of the latest extractor run.",
            note,
            R.SPEC_COMMENTS.get(entity, ""),
        )
        if part
    )

    @dp.materialized_view(
        # The table may be renamed by the prefix/suffix; the comment always names
        # the Jira entity, which is the thing that does not move.
        name=silver_name(entity),
        comment=comment,
    )
    def _dimension(source: str = entity, cols: list[str] = columns):
        return newest_run(spark, bronze_name(source)).selectExpr(*cols)  # noqa: F821


for _entity in S.dimension_entities():
    if _entity not in RESHAPED:
        define_dimension(_entity)


# ---------------------------------------------------------------------------
# sprints: one row per sprint, not one row per (sprint, board)
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=silver_name("sprints"),
    comment=(
        "One row per sprint. Jira returns sprints per board, so a sprint surfaced "
        "by two boards lands twice - this picks one row per sprint and keeps every "
        "board that surfaced it in `board_ids`. Joining anything to the landed "
        "grain on sprint_id alone would fan out; joining to this view does not."
    ),
)
def sprints():
    landed = newest_run(spark, bronze_name("sprints")).selectExpr(  # noqa: F821
        *R.REFERENCE["sprints"]
    )

    # Nothing is lost: the boards that surfaced the sprint become a column.
    boards = landed.groupBy("sprint_id").agg(
        F.expr("sort_array(collect_set(board_id))").alias("board_ids"),
        F.expr("count(*)").alias("board_count"),
    )
    # Prefer the row from the board the sprint was created on, and fall back to
    # any other board rather than filtering. `WHERE board_id = origin_board_id`
    # reads cleaner but silently drops every sprint whose origin board has been
    # deleted or is invisible to the ingestion token - exactly the sprints you
    # are least likely to notice missing.
    deduplicated = (
        landed.selectExpr(
            "*",
            "row_number() OVER (PARTITION BY sprint_id ORDER BY "
            "  CASE WHEN board_id = origin_board_id THEN 0 ELSE 1 END, board_id) AS rn",
        )
        .where("rn = 1")
        .drop("rn")
    )
    return deduplicated.join(boards, ["sprint_id"], "inner")
