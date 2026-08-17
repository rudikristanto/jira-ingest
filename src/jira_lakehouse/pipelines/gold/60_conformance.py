"""How much of the estate the model actually fits, and where it does not.

Same idea as `silver_field_mapping_error`, one layer up, and for the same reason:
the failure being guarded against is a dashboard quietly built on 60% of the work.
Two differences.

**Empty is not the expected state here.** Jira data never is. This is a worklist
with counts, not an assertion, and the coverage percentage belongs on the
executive dashboard itself rather than in a runbook.

**Two kinds of row land in one table.** The configuration problems come from
`conf/gold.yml` and are known before anything is queried; the data problems - a
paper with two permits, an issue type nobody named - are queries. Both go here,
because "why is this portfolio missing work" has one place to look and the answer
is as often a configuration gap as a Jira one.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from jira_lakehouse.gold import schema as G
from jira_lakehouse.gold.model import (
    EXCEPTION_SCHEMA,
    PAPER_ROLES,
    gold_model,
    in_list,
    sql_literal,
)
from jira_lakehouse.naming import gold_namer, silver_namer
from jira_lakehouse.silver.schema import silver_config

silver_name = silver_namer(spark)  # noqa: F821
gold_name = gold_namer(spark)  # noqa: F821

CONFIG = silver_config(spark, globals().get("__file__"))  # noqa: F821
MODEL = gold_model(spark, globals().get("__file__"), CONFIG.standard_columns)  # noqa: F821

ISSUE = gold_name(G.ISSUE)
LINEAGE = gold_name(G.ISSUE_LINEAGE)
VALUE_CHANGE = gold_name(G.VALUE_CHANGE)
APPROVAL = gold_name(G.APPROVAL)
STAMP = G.build_stamp(MODEL)

PAPERS = in_list(PAPER_ROLES, lower=False)

#: `(check, severity, predicate, message)` for the checks that name an offending
#: issue. One row per issue, which is affordable because every one of them is
#: bounded by the portfolio grain - there are hundreds of papers, not hundreds of
#: thousands.
#: Messages are parenthesised rather than relying on implicit concatenation:
#: inside a tuple, a forgotten comma looks exactly the same and silently fuses a
#: message into the predicate beside it.
PER_ISSUE_CHECKS: tuple[tuple[str, str, str, str], ...] = (
    (
        "paper_with_multiple_permits",
        "error",
        "permit_count > 1",
        (
            "the model says one permit per paper. The oldest permit is the one gold "
            "attached; the others are ignored, so any query about the permit is "
            "answering about that one."
        ),
    ),
    (
        "initiative_with_multiple_papers",
        "error",
        "is_ambiguous_paper",
        (
            "this initiative is linked to more than one paper. The oldest paper was "
            "chosen so the rollups stay one row per issue - if two papers are "
            "legitimate here, the division bridge is the pattern to copy and the "
            "portfolio numbers need an allocation weight."
        ),
    ),
    (
        "parent_cycle",
        "error",
        "has_parent_cycle",
        (
            "the parent chain returns to this issue. The climb stopped at the hop cap "
            "and the ancestry on this row is incomplete."
        ),
    ),
    (
        "too_deep",
        "error",
        "depth_exceeded",
        (
            "the parent chain is deeper than the four levels the delivery model has, "
            "so the top of it was not reached. Usually an issue parented to the wrong "
            "level."
        ),
    ),
    (
        "invisible_link_target",
        "error",
        "permit_is_invisible",
        (
            "the permit is in a project the ingestion token cannot see. The key was "
            "recovered from the link and the role inferred from the project prefix, so "
            "the chain is intact but the permit's own status and dates are not "
            "available. This is a permissions problem that otherwise looks exactly "
            "like missing data."
        ),
    ),
    (
        "paper_without_permit",
        "warning",
        "issue_role = 'project_paper' AND permit_key IS NULL",
        (
            "a project paper with no permit to build. Either governance has not been "
            "through yet, or the 'relates to' link was never made."
        ),
    ),
    (
        "paper_without_initiative",
        "warning",
        "issue_role IN ('project_paper', 'work_paper') AND initiative_count = 0",
        (
            "a paper with no delivery linked to it. Nothing under this paper will "
            "appear in any progress or throughput number."
        ),
    ),
    (
        "initiative_without_paper",
        "warning",
        "issue_role = 'initiative' AND paper_key IS NULL",
        (
            "delivery with no planning ancestry, so this initiative and everything "
            "under it is invisible to every portfolio rollup."
        ),
    ),
    (
        "orphan_delivery_issue",
        "warning",
        "lineage_status = 'orphan'",
        "a delivery issue with no parent and no link, so it belongs to nothing.",
    ),
)


def lineage_frame():
    return spark.read.table(LINEAGE)  # noqa: F821


def _rows(frame, check: str, severity: str, message: str):
    """One exception row per issue in `frame`.

    The message goes through `sql_literal` rather than an f-string: several of
    these quote a Jira link type - "the 'relates to' link was never made" - and an
    unescaped apostrophe there is a syntax error in generated SQL, which is the
    one class of bug in this file that would fail the update rather than produce a
    wrong row.
    """
    return frame.selectExpr(
        f"{sql_literal(severity)} AS severity",
        f"{sql_literal(check)} AS check_name",
        "issue_key AS subject",
        "issue_role AS subject_role",
        f"concat(issue_key, ': ', {sql_literal(message)}) AS message",
        "CAST(1 AS BIGINT) AS issue_count",
    )


def _aggregate(frame, check: str, severity: str, subject: str, role: str, message: str):
    """One exception row per distinct value, with the count of issues behind it.

    The shape for the estate-wide checks. A row per issue would be hundreds of
    thousands of rows saying the same thing; the count is the number somebody
    acts on.
    """
    return (
        frame.groupBy(F.expr(subject).alias("subject"), F.expr(role).alias("subject_role"))
        .agg(F.count("*").alias("issue_count"))
        .selectExpr(
            f"'{severity}' AS severity",
            f"'{check}' AS check_name",
            "CAST(subject AS STRING) AS subject",
            "CAST(subject_role AS STRING) AS subject_role",
            f"concat({message}) AS message",
            "issue_count",
        )
    )


@dp.materialized_view(
    name=gold_name(G.MODEL_EXCEPTION),
    comment=(
        "Every way the estate does not fit the portfolio model, and every way "
        "conf/gold.yml does not resolve. Empty is not the expected state - this is a "
        "worklist. `severity` is the triage axis: `error` means a number is being "
        "computed from a guess (a paper with two permits, an initiative with two "
        "papers), `warning` means a chain is incomplete and work is missing from "
        "rollups, `info` records something worth knowing (an issue type nobody has "
        "classified, a status nobody has named). `issue_count` is 1 on the per-issue "
        "checks and the real count on the estate-wide ones. "
        "SELECT check_name, sum(issue_count) FROM ... GROUP BY 1 ORDER BY 2 DESC is "
        "the first query to run after any change to conf/gold.yml."
    ),
)
def model_exception():
    # The configuration problems, known before anything is queried - plus the
    # cross-layer one: a spine column this environment's field map does not
    # publish. It is dropped rather than NULL-filled, so a query for it fails with
    # "column not found" and this row is the reason sitting next to it. Nearly
    # always a canonical field that exists in dev.yml and not in this file.
    missing = [
        (
            "error",
            "missing_silver_column",
            column,
            None,
            (
                f"gold_issue names {column!r}, which conf/{CONFIG.environment}.yml does "
                "not publish, so the column is dropped from the spine. Add the field to "
                "that environment's mapping with its own field id."
            ),
            None,
        )
        for column in G.spine_columns(CONFIG.standard_columns)[1]
    ]
    configured = spark.createDataFrame(  # noqa: F821
        MODEL.problem_rows() + missing or [], EXCEPTION_SCHEMA
    )

    frames = [configured]
    lineage = lineage_frame()
    for check, severity, predicate, message in PER_ISSUE_CHECKS:
        frames.append(_rows(lineage.where(predicate), check, severity, message))

    # An issue type conf/gold.yml names nowhere. Not an error - the
    # template-driven half of the estate is real work - but its size is the
    # honest caveat on every portfolio number, so it is counted.
    issues = spark.read.table(ISSUE)  # noqa: F821
    frames.append(
        _aggregate(
            issues.where("issue_role = 'other'"),
            "unmodelled_issue_type",
            "info",
            "issue_type_name",
            "'other'",
            "'issue type ', subject, ' is not mapped to a role in conf/gold.yml, so its "
            "', issue_count, ' issues are outside every portfolio rollup'",
        )
    )
    frames.append(
        _aggregate(
            spark.read.table(ISSUE).where("funnel_stage = 'other'"),  # noqa: F821
            "unknown_status",
            "info",
            "status_name",
            "issue_role",
            "'status ', subject, ' is not named in conf/gold.yml funnel:, so its ', "
            "issue_count, ' issues have no funnel stage'",
        )
    )
    # The denominator behind every health number: an issue with no planned end
    # date cannot be on track or off it.
    frames.append(
        _aggregate(
            spark.read.table(ISSUE).where(  # noqa: F821
                "plan_end_date IS NULL AND NOT is_done AND issue_role <> 'other'"
            ),
            "missing_plan_end_date",
            "info",
            "issue_role",
            "issue_role",
            "issue_count, ' ', subject, ' issues have no planned end date and are not "
            "done, so they are health_status = unscheduled rather than on or off track'",
        )
    )
    # Papers the HR and finance join will not reach.
    frames.append(
        _aggregate(
            spark.read.table(ISSUE).where(  # noqa: F821
                f"issue_role {PAPERS} AND coalesce(division_count, 0) = 0"
            ),
            "missing_division",
            "info",
            "issue_role",
            "issue_role",
            "issue_count, ' ', subject, ' issues carry no tech delivery division, so "
            "they will not appear in any division rollup'",
        )
    )
    # Changelog date text the parse could not read. This one matters more than it
    # looks: the baseline is built from exactly these rows, so an unparsed
    # schedule change is a commitment gold cannot see moving.
    frames.append(
        _aggregate(
            spark.read.table(VALUE_CHANGE).where(  # noqa: F821
                "change_category = 'schedule' AND to_value IS NOT NULL AND to_date IS NULL"
            ),
            "unparsed_schedule_change",
            "warning",
            "changed_column",
            "issue_role",
            "issue_count, ' changes to ', subject, ' could not be parsed as dates. Jira "
            "writes custom date fields into the changelog as display text, so a site "
            "rendering 30/Jul/26 recovers as NULL - these are baseline moves gold "
            "cannot see'",
        )
    )
    # The workflow status says approved, a gate says it is not. Whichever is
    # right, the two disagreeing is a process question rather than a data one.
    approved_papers = (
        spark.read.table(APPROVAL)  # noqa: F821
        .where("gate_state <> 'granted'")
        .join(
            spark.read.table(ISSUE)  # noqa: F821
            .where("funnel_stage = 'approved'")
            .selectExpr("issue_key AS a_issue_key", "issue_role AS a_issue_role"),
            F.expr("issue_key = a_issue_key"),
            "inner",
        )
    )
    frames.append(
        _aggregate(
            approved_papers,
            "funnel_gate_disagreement",
            "warning",
            "gate_name",
            "a_issue_role",
            "issue_count, ' papers are in an approved status with the ', subject, "
            "' gate not granted. Either the gate vocabulary in conf/gold.yml is wrong "
            "or the workflow and the fields are being used inconsistently'",
        )
    )

    stacked = frames[0]
    for frame in frames[1:]:
        stacked = stacked.unionByName(frame)
    return stacked.selectExpr("*", *STAMP)


@dp.materialized_view(
    name=gold_name(G.COVERAGE),
    comment=(
        "What share of the estate the portfolio model actually reaches, by space and "
        "role. This is the number to put next to any portfolio tile: a view built on "
        "60% of the work should say so on the tile rather than in a footnote. "
        "`complete_pct` counts issues whose whole chain resolved; `unmodelled_pct` is "
        "the template-driven work that fits no role."
    ),
)
def coverage():
    return (
        lineage_frame()
        .groupBy("space_role", "issue_role")
        .agg(
            F.count("*").alias("issue_count"),
            F.expr("sum(CASE WHEN lineage_status = 'complete' THEN 1 ELSE 0 END)").alias(
                "complete_count"
            ),
            F.expr("sum(CASE WHEN lineage_status = 'unmodelled' THEN 1 ELSE 0 END)").alias(
                "unmodelled_count"
            ),
            F.expr("sum(CASE WHEN paper_key IS NOT NULL THEN 1 ELSE 0 END)").alias(
                "with_paper_count"
            ),
            F.expr("sum(CASE WHEN permit_key IS NOT NULL THEN 1 ELSE 0 END)").alias(
                "with_permit_count"
            ),
            F.countDistinct("paper_key").alias("distinct_paper_count"),
        )
        .selectExpr(
            "current_date() AS as_of_date",
            "space_role",
            "issue_role",
            "issue_count",
            "complete_count",
            "unmodelled_count",
            "with_paper_count",
            "with_permit_count",
            "distinct_paper_count",
            "round(complete_count / issue_count, 4) AS complete_pct",
            "round(unmodelled_count / issue_count, 4) AS unmodelled_pct",
            "round(with_paper_count / issue_count, 4) AS with_paper_pct",
            *STAMP,
        )
    )
