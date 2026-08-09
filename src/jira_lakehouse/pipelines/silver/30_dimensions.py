"""Silver dimension views over the bronze reference tables.

One view per reference entity, same grain, same columns - `silver_projects`,
`silver_status`, `silver_users` and so on. They exist so a silver query never has
to reach across layers to name a status or a project lead, and so that a future
gold model has one place to point at.

They are deliberately thin. Bronze already gives each of these 22 entities its own
projection (`../bronze/30_reference.py`), so re-projecting here would be a second
copy of the same decisions, drifting from the first. `payload` and the
extraction stamps come through too: silver is not where audit columns get dropped,
and a NULL column is much easier to explain when the payload it came from is one
join away.

Driven off `jira_lakehouse.specs`, so a new `FullSpec` gains its silver view on
the next deploy exactly as it gains its bronze table.

Materialized views, not views. Lakeflow publishes tables and materialized views;
there is no declarative published-`VIEW` dataset. For a projection this thin the
refresh is close to free, and the MV brings a schema and a comment in Unity
Catalog that a plain view would not.

`sprints` is the one exception, and it is a real improvement rather than a
liberty - see below.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from jira_lakehouse.naming import curated_namer, silver_namer
from jira_lakehouse.silver import schema as S

table_name = curated_namer(spark)  # noqa: F821
silver_name = silver_namer(spark)  # noqa: F821

#: `sprints` is republished at a different grain, so it is defined by hand below
#: rather than by the loop.
RESHAPED = {"sprints"}


def define_dimension(entity: str) -> None:
    """Factory so each closure captures its own entity (see the LDP for-loop caveat).

    Decorating inside a bare loop closes over the loop variable, and every view
    ends up reading whichever entity happened to be last - 22 views, all holding
    projects. Same footgun as `00_raw.py` and `30_reference.py`, same fix.
    """

    @dp.materialized_view(
        name=silver_name(entity),
        comment=(
            f"Silver dimension over bronze `{entity}`: same grain, same columns. "
            "Thin by design - the projection lives in the bronze layer's "
            "30_reference.py so there is only one copy of it."
        ),
    )
    def _dimension(source: str = entity):
        return spark.read.table(table_name(source))  # noqa: F821


for _entity in S.dimension_entities():
    if _entity not in RESHAPED:
        define_dimension(_entity)


# ---------------------------------------------------------------------------
# sprints: one row per sprint, not one row per (sprint, board)
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=silver_name("sprints"),
    comment=(
        "One row per sprint. Bronze `sprints` is one row per (sprint, board) - a "
        "sprint surfaced by two boards lands twice - so this picks one row per "
        "sprint and keeps every board that surfaced it in `board_ids`. Joining "
        "anything to bronze.sprints on sprint_id alone would fan out; joining to "
        "this view does not."
    ),
)
def sprints():
    bronze = spark.read.table(table_name("sprints"))  # noqa: F821

    # Nothing is lost: the boards that surfaced the sprint become a column.
    boards = bronze.groupBy("sprint_id").agg(
        F.expr("sort_array(collect_set(board_id))").alias("board_ids"),
        F.expr("count(*)").alias("board_count"),
    )
    # Prefer the row from the board the sprint was created on, and fall back to
    # any other board rather than filtering. `WHERE board_id = origin_board_id`
    # reads cleaner but silently drops every sprint whose origin board has been
    # deleted or is invisible to the ingestion token - exactly the sprints you
    # are least likely to notice missing.
    deduplicated = (
        bronze.selectExpr(
            "*",
            "row_number() OVER (PARTITION BY sprint_id ORDER BY "
            "  CASE WHEN board_id = origin_board_id THEN 0 ELSE 1 END, board_id) AS rn",
        )
        .where("rn = 1")
        .drop("rn")
    )
    return deduplicated.join(boards, ["sprint_id"], "inner")
