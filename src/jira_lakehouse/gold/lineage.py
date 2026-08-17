"""The portfolio chain, resolved once, at exactly one row per issue.

Two graphs have to be composed. Inside a space, `parent_issue_id` gives a tree:
initiative -> epic -> story/task/bug -> sub-task in a delivery space, and project
paper -> strategy paper in the planning space. Across spaces, "relates to" issue
links give two edges: paper -> permit (1:1) and paper -> initiative (1:N).

    strategy paper                      PPM, planning
        |  parent
    project paper  ---- link 1:1 ---->  permit to build      ARB, governance
        |
        '------------- link 1:N ---->   initiative           delivery space
                                            |  parent
                                          epic
                                            |  parent
                                       story / task / bug
                                            |  parent
                                         sub-task

The output is one row per issue carrying every ancestor key, so "which stories
belong to PPM-123" is a `WHERE` clause rather than a recursive query somebody has
to get right inside a dashboard.

One row per issue, always
-------------------------
Not "usually". Executives roll up, and if a story appears twice because its
initiative was linked to two papers, every count, every point sum and every
capacity number is silently inflated on a dashboard nobody will reconcile against
Jira. A join that fans out is not a bug you find; it is a number you believe.

So every many-to-many is resolved to one deterministically chosen value plus a
count and an `is_ambiguous_*` flag, and the violation is published as a row in
`gold_model_exception` rather than resolved away in silence.
"""

from __future__ import annotations

from typing import Any

from pyspark.sql import functions as F

from .model import DELIVERY_ROLES, DELIVERY_SLOTS, PAPER_ROLES, GoldModel, in_list, sql_literal

#: How far the parent climb walks. The delivery tree is four levels
#: (initiative -> epic -> work item -> sub-task) and the planning tree is two, so
#: four hops reaches every real ancestor with one to spare. A bound rather than a
#: recursive CTE on purpose: it is cheaper, it cannot loop, and the one thing
#: recursion would buy - unbounded depth - does not exist in a Jira hierarchy.
HOPS = 4

#: Every ancestor slot the climb fills, as `(slot, the roles that land in it)`.
#: The four delivery levels, plus the strategy paper above a project paper.
#: Story, task and bug share `work_item` because they are siblings under an epic,
#: not levels of their own.
SLOTS: tuple[tuple[str, tuple[str, ...]], ...] = DELIVERY_SLOTS + (
    ("strategy", ("strategy_paper",)),
)


def _slot_sql(part: str, roles: tuple[str, ...]) -> str:
    """`CASE` picking the nearest self-or-ancestor whose role is one of `roles`.

    `part` is `id` or `key`, naming which half of the ancestor to return.

    This is the whole trick of the climb, and it is what makes the table survive
    the estate as it actually is rather than as it was drawn. A story sitting
    directly under an initiative with no epic, an epic with no initiative, a
    sub-task hung off an epic - each is one hop short or long, and assigning
    ancestors to slots by *hop count* would file an initiative key under
    `epic_key`. Assigning by *role* is correct for every ragged shape, including
    the ones nobody has created yet.

    Self first, so an epic's own `epic_key` is itself. That is what lets a rollup
    group by `epic_key` and have the epic included in its own numbers.
    """
    tested = in_list(roles, lower=False)
    branches = [f"WHEN issue_role {tested} THEN issue_{part}"]
    branches += [f"WHEN h{hop}_role {tested} THEN h{hop}_{part}" for hop in range(1, HOPS + 1)]
    return "CASE " + " ".join(branches) + " END"


def climb(issues: Any) -> Any:
    """Walk `parent_issue_id` up to `HOPS` times, collecting the ancestors.

    `issues` needs `issue_id`, `issue_key`, `issue_role`, `parent_issue_id`.

    Left joins, so an issue with no parent keeps its row with NULL ancestors -
    the alternative loses every top-level issue, which is every paper and most
    initiatives. Each hop's columns carry a unique prefix, so the four joins can
    never produce an ambiguous column reference.
    """
    lookup = issues.selectExpr(
        "issue_id AS _id", "issue_key AS _key", "issue_role AS _role", "parent_issue_id AS _parent"
    )
    acc = issues.selectExpr("issue_id", "issue_key", "issue_role", "parent_issue_id AS h0_parent")
    for hop in range(1, HOPS + 1):
        ancestors = lookup.selectExpr(
            f"_id AS h{hop}_id",
            f"_key AS h{hop}_key",
            f"_role AS h{hop}_role",
            f"_parent AS h{hop}_parent",
        )
        acc = acc.join(ancestors, F.expr(f"h{hop - 1}_parent = h{hop}_id"), "left")

    projections = ["issue_id", "issue_key", "issue_role", "h0_parent AS parent_issue_id"]
    for slot, roles in SLOTS:
        projections.append(f"{_slot_sql('id', roles)} AS {slot}_id")
        projections.append(f"{_slot_sql('key', roles)} AS {slot}_key")

    # How many real ancestors were found, and the two ways a climb ends badly.
    # `depth_exceeded` means the tree is deeper than HOPS, which on a Jira
    # hierarchy means something is wrong with the data rather than with the cap.
    depth = " + ".join(
        f"CASE WHEN h{hop}_id IS NOT NULL THEN 1 ELSE 0 END" for hop in range(1, HOPS + 1)
    )
    cycle = " OR ".join(f"h{hop}_id = issue_id" for hop in range(1, HOPS + 1))
    projections += [
        f"({depth}) AS lineage_depth",
        f"coalesce({cycle}, false) AS has_parent_cycle",
        f"h{HOPS}_parent IS NOT NULL AS depth_exceeded",
    ]
    return acc.selectExpr(*projections)


def portfolio_edges(links: Any, roles: Any, model: GoldModel) -> Any:
    """Every portfolio link, in both orientations, with a role on each end.

    Three properties of `silver_issue_link` decide how this works.

    **A link appears twice.** Silver publishes one directed row from each issue
    that holds it, so a visible paper-initiative link is two rows. This emits
    both orientations of every edge deliberately and lets the callers below
    select the role pair they want and de-duplicate; reading `link_direction`
    instead would keep both rows and fan out every rollup built on top.

    **The link type does not identify the edge.** paper -> permit and
    paper -> initiative are both "relates to". The pair of *roles* is what
    distinguishes them, so `links.portfolio_link_types` is only an allowlist and
    an empty list is a legitimate configuration.

    **The far end may be invisible.** A link into a project the token cannot see
    has no role, because there is no issue row to join to - but Jira embeds the
    key in the link, so the project prefix survives it. `b_role` falls back to
    `permit` when that prefix belongs to the governance space, and `b_invisible`
    marks the row. That keeps the governance chain intact through a permissions
    gap while saying, in a column, that it was inferred rather than read.
    """
    near = roles.selectExpr("issue_id AS _nid", "issue_role AS _nrole")
    far = roles.selectExpr("issue_id AS _fid", "issue_role AS _frole")

    governance = tuple(model.spaces.get("governance", ()))
    inferred = (
        f"CASE WHEN upper(substring_index(b_key, '-', 1)) "
        f"{in_list(governance, lower=False)} THEN {sql_literal('permit')} END"
        if governance
        else "CAST(NULL AS STRING)"
    )

    base = (
        links.where(model.link_type_filter())
        .where("related_issue_id IS NOT NULL")
        .selectExpr(
            "issue_id AS a_id",
            "issue_key AS a_key",
            "related_issue_id AS b_id",
            "related_issue_key AS b_key",
            "coalesce(related_issue_is_invisible, false) AS b_invisible",
        )
    )
    forward = (
        base.join(near, F.expr("a_id = _nid"), "left")
        .join(far, F.expr("b_id = _fid"), "left")
        .selectExpr(
            "a_id",
            "a_key",
            "_nrole AS a_role",
            "b_id",
            "b_key",
            f"coalesce(_frole, {inferred}) AS b_role",
            "b_invisible",
        )
        .where("a_role IS NOT NULL AND b_role IS NOT NULL")
    )
    mirrored = forward.selectExpr(
        "b_id AS a_id",
        "b_key AS a_key",
        "b_role AS a_role",
        "a_id AS b_id",
        "a_key AS b_key",
        "a_role AS b_role",
        # The near end is by definition visible - we joined a role to it - so the
        # mirror of an invisible far end is a visible one.
        "false AS b_invisible",
    )
    return forward.unionByName(mirrored)


def _pick_one(edges: Any, key: str, order: str, count_as: str) -> Any:
    """Collapse a one-to-many edge set to one row per `key`, keeping the count.

    Oldest first, by the far end's creation date, then by key: the first link
    made is nearly always the real one, and the tie-break on key means two runs
    over the same data always choose the same row. The count is kept rather than
    discarded, so the ambiguity stays visible instead of being resolved away.
    """
    return (
        edges.selectExpr(
            "*",
            f"row_number() OVER (PARTITION BY {key} ORDER BY {order}) AS _rn",
            f"count(*) OVER (PARTITION BY {key}) AS {count_as}",
        )
        .where("_rn = 1")
        .drop("_rn")
    )


def build_lineage(issues: Any, links: Any, model: GoldModel) -> Any:
    """One row per issue, with its whole portfolio ancestry attached.

    `issues` needs `issue_id`, `issue_key`, `project_key`, `parent_issue_id`,
    `issue_role`, `space_role` and `created_at`. `links` is `silver_issue_link`.

    Four passes: climb the parent trees, classify the link edges, build one row
    per paper carrying its strategy and its permit, then attach that paper to
    every issue underneath it.
    """
    papers = in_list(PAPER_ROLES, lower=False)
    climbed = climb(issues)
    roles = issues.selectExpr("issue_id", "issue_role")
    created = issues.selectExpr("issue_id AS _cid", "created_at AS _created_at")
    edges = portfolio_edges(links, roles, model)

    # --- paper -> permit, one per paper ------------------------------------
    # Grouped before the pick so `permit_count` counts distinct permits rather
    # than link rows: one pair arrives from both orientations, and the two rows
    # can disagree about visibility.
    permit_edges = (
        edges.where(f"a_role {papers} AND b_role = 'permit'")
        .join(created, F.expr("b_id = _cid"), "left")
        .groupBy(
            F.col("a_id").alias("paper_id"),
            F.col("b_id").alias("permit_id"),
            F.col("b_key").alias("permit_key"),
        )
        .agg(
            F.min("b_invisible").alias("permit_is_invisible"),
            F.min("_created_at").alias("permit_created_at"),
        )
    )
    paper_permit = _pick_one(
        permit_edges, "paper_id", "permit_created_at NULLS LAST, permit_key", "permit_count"
    ).selectExpr(
        "paper_id AS pp_paper_id",
        "permit_id AS pp_permit_id",
        "permit_key AS pp_permit_key",
        "permit_is_invisible AS pp_permit_invisible",
        "permit_count AS pp_permit_count",
    )

    # --- initiative -> paper, one per initiative ---------------------------
    initiative_edges = (
        edges.where(f"a_role = 'initiative' AND b_role {papers}")
        .join(created, F.expr("b_id = _cid"), "left")
        .selectExpr(
            "a_id AS initiative_id",
            "b_id AS paper_id",
            "b_key AS paper_key",
            "_created_at AS paper_created_at",
        )
        .distinct()
    )
    initiative_paper = _pick_one(
        initiative_edges,
        "initiative_id",
        "paper_created_at NULLS LAST, paper_key",
        "paper_link_count",
    ).selectExpr(
        "initiative_id AS ip_initiative_id",
        "paper_id AS ip_paper_id",
        "paper_link_count AS ip_paper_count",
    )

    # How many initiatives a paper reached, for the `no_initiative` check.
    # Counted over the edges rather than over the issues, because an initiative
    # linked to two papers has to count once for each of them.
    paper_initiatives = (
        initiative_edges.groupBy("paper_id")
        .agg(F.countDistinct("initiative_id").alias("initiative_count"))
        .selectExpr("paper_id AS pi_paper_id", "initiative_count AS pi_initiative_count")
    )

    # --- one row per paper, carrying its strategy and its permit -----------
    paper_facts = (
        climbed.where(f"issue_role {papers}")
        .selectExpr(
            "issue_id AS pf_paper_id",
            "issue_key AS pf_paper_key",
            "issue_role AS pf_paper_role",
            "strategy_id AS pf_strategy_id",
            "strategy_key AS pf_strategy_key",
        )
        .join(paper_permit, F.expr("pf_paper_id = pp_paper_id"), "left")
        .join(paper_initiatives, F.expr("pf_paper_id = pi_paper_id"), "left")
        .drop("pp_paper_id", "pi_paper_id")
    )

    # --- attach the paper to every issue underneath it ---------------------
    # A paper is its own; a permit takes the paper that links to it; anything in
    # the delivery tree takes the paper of its initiative. Everything else has
    # none, which is the honest answer rather than a guess.
    permit_paper = paper_permit.selectExpr(
        "pp_permit_id AS permit_of_id", "pp_paper_id AS permit_paper_id"
    )
    with_paper = (
        climbed.join(initiative_paper, F.expr("initiative_id = ip_initiative_id"), "left")
        .join(permit_paper, F.expr("issue_id = permit_of_id"), "left")
        .selectExpr(
            "*",
            f"""CASE WHEN issue_role {papers} THEN issue_id
                     WHEN issue_role = 'permit' THEN permit_paper_id
                     ELSE ip_paper_id END AS paper_id""",
        )
    )

    spine = issues.selectExpr("issue_id AS s_id", "project_key AS project_key", "space_role")
    return (
        with_paper.join(paper_facts, F.expr("paper_id = pf_paper_id"), "left")
        .join(spine, F.expr("issue_id = s_id"), "left")
        .selectExpr(
            "issue_id",
            "issue_key",
            "issue_role",
            "space_role",
            "project_key",
            "parent_issue_id",
            # the delivery tree
            "initiative_id",
            "initiative_key",
            "epic_id",
            "epic_key",
            "work_item_id",
            "work_item_key",
            "subtask_id",
            "subtask_key",
            # the planning and governance chain
            "paper_id",
            "pf_paper_key AS paper_key",
            "pf_paper_role AS paper_role",
            "pf_strategy_id AS strategy_id",
            "pf_strategy_key AS strategy_key",
            "pp_permit_id AS permit_id",
            "pp_permit_key AS permit_key",
            "coalesce(pp_permit_invisible, false) AS permit_is_invisible",
            # the grouping executives think in: the strategy if there is one,
            # otherwise the paper standing on its own.
            "coalesce(pf_strategy_key, pf_paper_key) AS portfolio_key",
            # counts, kept so ambiguity is visible rather than resolved away
            "coalesce(pp_permit_count, 0) AS permit_count",
            "coalesce(ip_paper_count, 0) AS paper_link_count",
            "coalesce(pi_initiative_count, 0) AS initiative_count",
            "coalesce(ip_paper_count, 0) > 1 AS is_ambiguous_paper",
            "coalesce(pp_permit_count, 0) > 1 AS is_ambiguous_permit",
            "lineage_depth",
            "has_parent_cycle",
            "depth_exceeded",
            _lineage_status_sql(),
        )
    )


def _lineage_status_sql() -> str:
    """One verdict per issue on how completely it fits the portfolio model.

    Ordered worst-first: a cycle is a structural defect, an unmodelled issue type
    is a configuration gap, and the rest are degrees of missing chain. The point
    of the column is that `WHERE lineage_status <> 'complete'` is the worklist
    and `GROUP BY lineage_status` is the coverage number that belongs next to any
    portfolio tile - a view built on 60% of the estate should say so on the tile,
    not in a footnote.
    """
    papers = in_list(PAPER_ROLES, lower=False)
    delivery = in_list(DELIVERY_ROLES, lower=False)
    return f"""CASE
        WHEN has_parent_cycle                             THEN 'cycle'
        WHEN depth_exceeded                               THEN 'too_deep'
        WHEN issue_role = 'other'                         THEN 'unmodelled'
        WHEN coalesce(ip_paper_count, 0) > 1              THEN 'ambiguous_paper'
        WHEN coalesce(pp_permit_count, 0) > 1             THEN 'ambiguous_permit'
        WHEN issue_role {delivery} AND paper_id IS NULL   THEN 'no_paper'
        WHEN issue_role {delivery} AND issue_role <> 'initiative'
             AND parent_issue_id IS NULL                  THEN 'orphan'
        WHEN issue_role = 'project_paper'
             AND pp_permit_key IS NULL                    THEN 'no_permit'
        WHEN issue_role IN ('project_paper', 'work_paper')
             AND coalesce(pi_initiative_count, 0) = 0     THEN 'no_initiative'
        WHEN issue_role {papers} OR issue_role = 'permit'
             OR paper_id IS NOT NULL                      THEN 'complete'
        ELSE 'complete'
    END AS lineage_status"""


__all__ = ["HOPS", "SLOTS", "build_lineage", "climb", "portfolio_edges"]
