"""Event grain: the four tables every headline number is taken apart with.

=========================  ====================================================
``gold_status_interval``   one row per issue per status period
``gold_value_change``      one row per field change, narrated
``gold_baseline``          one row per issue per baseline version
``gold_approval``          one row per issue per approval gate
=========================  ====================================================

All four are built from `silver_issue_change` rather than from
`silver_issue_scd2_changelog`, and that is a decision worth stating. The SCD2
changelog table would give the same status intervals - but only if
`issue_scd2_changelog.tracked_columns` were narrowed to `[status_id]`, and that
setting is global to the table and serves other purposes. Deriving the intervals
here means gold's cycle time cannot be moved by somebody widening a silver config
knob for an unrelated reason.

`silver_issue_change` is also the only source with Jira's own granularity: it
records every transition whether or not the extractor was running, so an issue
moved through three statuses between two hourly runs has three rows here and one
in the observed-state table.

Fresh reads, not shared frames
------------------------------
Every helper below re-reads its source rather than closing over one DataFrame,
for the reason `20_issue_facts.py` spells out: joining a frame to something
derived from the same frame is where Spark starts reporting ambiguous column
references. Two independent reads have no shared lineage and no ambiguity.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from jira_lakehouse.gold import schema as G
from jira_lakehouse.gold.model import PAPER_ROLES, gold_model, in_list, sql_literal
from jira_lakehouse.naming import gold_namer, silver_namer
from jira_lakehouse.silver.schema import silver_config

silver_name = silver_namer(spark)  # noqa: F821
gold_name = gold_namer(spark)  # noqa: F821

CONFIG = silver_config(spark, globals().get("__file__"))  # noqa: F821
MODEL = gold_model(spark, globals().get("__file__"), CONFIG.standard_columns)  # noqa: F821

ISSUE_CURRENT = silver_name("issue_current")
ISSUE_CHANGE = silver_name("issue_change")
LINEAGE = gold_name(G.ISSUE_LINEAGE)
DIM_STATUS = gold_name(G.DIM_STATUS)
STAMP = G.build_stamp(MODEL)

#: Ordering inside one issue's history. `history_id` breaks ties within a
#: timestamp - Jira stamps every item of one edit with the same `created` - and is
#: cast because it is a numeric string, where '1000' sorts before '999'.
BY_CHANGE = "PARTITION BY issue_id ORDER BY changed_at, try_cast(history_id AS BIGINT)"
BY_ENTERED = "PARTITION BY issue_id ORDER BY entered_at, try_cast(history_id AS BIGINT)"

#: The lineage columns every event table carries, so a bottleneck or a slipped
#: date can be sliced by portfolio without a join. Denormalised deliberately:
#: these tables are what Genie and the dashboards read, and a join they have to
#: get right is a join they will get wrong.
LINEAGE_COLS = [
    "issue_role",
    "space_role",
    "project_key",
    "paper_key",
    "portfolio_key",
    "strategy_key",
    "permit_key",
    "initiative_key",
    "epic_key",
]


def issues(*columns: str):
    """A fresh read of the standardised issue table, with the role resolved."""
    return spark.read.table(ISSUE_CURRENT).selectExpr(  # noqa: F821
        f"{MODEL.role_sql()} AS issue_role", *columns
    )


def lineage():
    """The lineage, projected for a join on `issue_id`."""
    return spark.read.table(LINEAGE).selectExpr("issue_id", *LINEAGE_COLS)  # noqa: F821


def changes(*columns: str):
    """A fresh read of the flattened changelog."""
    return spark.read.table(ISSUE_CHANGE).selectExpr(*columns)  # noqa: F821


# ---------------------------------------------------------------------------
# Status intervals
# ---------------------------------------------------------------------------

STATUS_CHANGE_COLS = [
    "issue_id",
    "changed_at",
    "history_id",
    "from_value_id",
    "from_value",
    "to_value_id",
    "to_value",
    "author_account_id",
    "author_display_name",
]


@dp.materialized_view(
    name=gold_name(G.STATUS_INTERVAL),
    comment=(
        "One row per issue per status period, at Jira's granularity rather than the "
        "extractor's: every transition is here whether or not a run fell between two "
        "of them. `entered_at`/`exited_at` bound the period, `duration_days` and "
        "`working_days` measure it, and `is_open` marks the status the issue is in "
        "now. The first interval is synthetic, running from `created_at` to the first "
        "transition, so an issue's history starts where the issue does. "
        "AVG(duration_days) GROUP BY status_name is the bottleneck query; the open "
        "intervals with a large duration_days are where work is stalled right now."
    ),
    cluster_by=["issue_id"],
)
def status_interval():
    transitions = changes(*STATUS_CHANGE_COLS, "change_category").where(
        "change_category = 'status'"
    )

    # The interval each transition opens.
    entered = transitions.selectExpr(
        "issue_id",
        "changed_at AS entered_at",
        "history_id",
        "to_value_id AS status_id",
        "to_value AS status_name",
        "author_account_id AS entered_by_account_id",
        "author_display_name AS entered_by_display_name",
    )

    # The interval the issue was created into, recovered from the *first*
    # transition's `from` side. A changelog item carries the whole prior value,
    # so this is a lookup rather than a reconstruction.
    first_transition = (
        changes(*STATUS_CHANGE_COLS, "change_category")
        .where("change_category = 'status'")
        .selectExpr("*", f"row_number() OVER ({BY_CHANGE}) AS rn")
        .where("rn = 1")
        .selectExpr("issue_id AS ft_issue_id", "from_value_id AS ft_status_id", "from_value AS ft_status_name")
    )
    created = (
        issues("issue_id", "created_at", "status_id", "status_name")
        .join(first_transition, F.expr("issue_id = ft_issue_id"), "left")
        .selectExpr(
            "issue_id",
            "created_at AS entered_at",
            "CAST(NULL AS STRING) AS history_id",
            # An issue that never changed status is still in the status it was
            # created into, which is the one it has now.
            "coalesce(ft_status_id, status_id) AS status_id",
            "coalesce(ft_status_name, status_name) AS status_name",
            "CAST(NULL AS STRING) AS entered_by_account_id",
            "CAST(NULL AS STRING) AS entered_by_display_name",
        )
    )

    statuses = spark.read.table(DIM_STATUS).selectExpr(  # noqa: F821
        "status_id AS dim_status_id", "status_category_key", "funnel_stage"
    )
    keys = issues("issue_id", "issue_key").selectExpr("issue_id AS k_issue_id", "issue_key")

    sequenced = created.unionByName(entered).selectExpr(
        "*",
        f"row_number() OVER ({BY_ENTERED}) AS interval_seq",
        f"lead(entered_at) OVER ({BY_ENTERED}) AS exited_at",
    )
    joined = (
        sequenced.join(keys, F.expr("issue_id = k_issue_id"), "inner")
        .join(statuses, F.expr("try_cast(status_id AS BIGINT) = dim_status_id"), "left")
        .join(lineage(), ["issue_id"], "left")
    )

    # The open interval runs to now, so a stalled issue's dwell time grows
    # without the row having to be rewritten.
    closed_at = "coalesce(exited_at, current_timestamp())"
    # `first` is per issue and per category, so a reopened issue keeps the
    # original start of its cycle rather than gaining a second one.
    by_category = "PARTITION BY issue_id, status_category_key ORDER BY entered_at"
    return joined.selectExpr(
        G.id_sql("issue_id"),
        "issue_key",
        "interval_seq",
        G.id_sql("status_id"),
        "status_name",
        "status_category_key",
        "funnel_stage",
        "entered_at",
        "exited_at",
        "exited_at IS NULL AS is_open",
        f"round((unix_timestamp({closed_at}) - unix_timestamp(entered_at)) / 3600.0, 2) "
        "AS duration_hours",
        f"datediff(CAST({closed_at} AS DATE), CAST(entered_at AS DATE)) AS duration_days",
        f"{G.working_days_sql(MODEL, 'entered_at', closed_at)} AS working_days",
        "entered_by_account_id",
        "entered_by_display_name",
        f"status_category_key = 'indeterminate' AND row_number() OVER ({by_category}) = 1 "
        "AS is_first_indeterminate",
        f"status_category_key = 'done' AND row_number() OVER ({by_category}) = 1 "
        "AS is_first_done",
        *LINEAGE_COLS,
        *STAMP,
    )


# ---------------------------------------------------------------------------
# Value changes
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=gold_name(G.VALUE_CHANGE),
    comment=(
        "One row per field change on any issue, with the portfolio lineage attached "
        "and `change_narrative` - a readable sentence like 'due_date moved from "
        "2026-03-01 to 2026-04-15 (+45d) by Jane Doe'. That column is what makes "
        "'show me the full history of PPM-123' a timeline a person can read: "
        "SELECT changed_at, change_narrative ... WHERE issue_key = 'PPM-123' ORDER BY "
        "changed_at. `changed_column` names the field in gold's vocabulary rather than "
        "Jira's, so it is `due_date` and not `duedate`. `is_material` marks the subset "
        "the business tracks and is the filter to use by default; everything is still "
        "published. `history_id` groups the items of one edit, so four fields changed "
        "in one action can be collapsed to one row. Positive `date_shift_days` means "
        "the date moved later."
    ),
    cluster_by=["issue_key", "changed_at"],
)
def value_change():
    flattened = changes(
        "issue_id",
        "issue_key",
        "changelog_item_id",
        "history_id",
        "changed_at",
        "author_account_id",
        "author_display_name",
        "field_id",
        "field_name",
        "canonical_name",
        "change_category",
        "from_value",
        "to_value",
        "from_value_id",
        "to_value_id",
        "from_date",
        "to_date",
        "date_shift_days",
        "number_delta",
        "seconds_since_previous_change",
    ).selectExpr("*", f"{G.changed_column_sql()} AS changed_column")

    return flattened.join(lineage(), ["issue_id"], "left").selectExpr(
        G.id_sql("issue_id"),
        "issue_key",
        "changelog_item_id",
        "history_id",
        "changed_at",
        "CAST(changed_at AS DATE) AS changed_date",
        "changed_column",
        "change_category",
        "field_id",
        "field_name",
        f"({G.material_change_sql(MODEL)}) AS is_material",
        "from_value",
        "to_value",
        "from_value_id",
        "to_value_id",
        "from_date",
        "to_date",
        "date_shift_days",
        "number_delta",
        "author_account_id",
        "author_display_name",
        f"{G.change_narrative_sql()} AS change_narrative",
        "seconds_since_previous_change",
        *LINEAGE_COLS,
        *STAMP,
    )


# ---------------------------------------------------------------------------
# Baselines
# ---------------------------------------------------------------------------

#: Which silver columns any role resolves `plan_end` from. A change to anything
#: else is not a rebaselining, however date-shaped it is.
PLAN_END_COLUMNS = MODEL.slot_columns("plan_end")

BASELINE_UNION_COLS = [
    "issue_id",
    "issue_key",
    "anchor_at",
    "approved_at",
    "plan_end_source",
    "baseline_seq",
    "baseline_end_date",
    "previous_end_date",
    "shift_days",
    "set_at",
    "set_by_display_name",
]


@dp.materialized_view(
    name=gold_name(G.BASELINE),
    comment=(
        "One row per issue per baseline version. Version 1 is the commitment - the "
        "planned end date as it stood at the anchor `policy.baseline_anchor` names, "
        "which by default is the moment the issue first reached an approved status - "
        "and every later change to that date opens another version. `shift_days` is "
        "how far each move pushed the date out; SUM over a period is the "
        "variance-to-committed-baseline trend, and a portfolio drifting right shows up "
        "here long before anything is formally late. `baseline_seq > 1` is a "
        "rebaselining; 'which projects were rebaselined more than once' is "
        "gold_issue.rebaseline_count > 1, and this table is the detail behind it. "
        "Only changes to the column the issue's own role plans against count, so an "
        "edit to a date nobody plans on is not a rebaselining."
    ),
    cluster_by=["issue_key"],
)
def baseline():
    anchor = str(MODEL.policy_value("baseline_anchor"))

    # The plan_end column each issue actually resolves, and its current value.
    # Computed from silver directly rather than read off `gold_issue`, which reads
    # this table - taking it from there would be a cycle in the graph.
    plan = issues(
        "issue_id",
        "issue_key",
        "created_at",
        *[c for c in CONFIG.standard_columns if c in set(PLAN_END_COLUMNS)],
    ).selectExpr(
        "issue_id",
        "issue_key",
        "created_at",
        "issue_role",
        f"{MODEL.date_sql('plan_end')} AS current_plan_end_date",
        f"{MODEL.date_source_sql('plan_end')} AS plan_end_source",
    )

    # When the commitment was made. `first_value` anchors at creation, which makes
    # both policies one rule: "the value in force at the anchor instant".
    if anchor == "approval":
        approved = (
            spark.read.table(gold_name(G.STATUS_INTERVAL))  # noqa: F821
            .where("funnel_stage = 'approved'")
            .groupBy("issue_id")
            .agg(F.min("entered_at").alias("approved_at"))
            .selectExpr("issue_id AS a_issue_id", "approved_at")
        )
        anchored = plan.join(approved, F.expr("issue_id = a_issue_id"), "left").selectExpr(
            "issue_id",
            "issue_key",
            "created_at",
            "current_plan_end_date",
            "plan_end_source",
            "approved_at",
            "coalesce(approved_at, created_at) AS anchor_at",
        )
    else:
        anchored = plan.selectExpr(
            "issue_id",
            "issue_key",
            "created_at",
            "current_plan_end_date",
            "plan_end_source",
            "CAST(NULL AS TIMESTAMP) AS approved_at",
            "created_at AS anchor_at",
        )

    # Only changes to the column this issue's role plans against.
    schedule = (
        changes(
            "issue_id",
            "changed_at",
            "history_id",
            "from_date",
            "to_date",
            "author_display_name",
            "canonical_name",
            "field_id",
        )
        .selectExpr("*", f"{G.changed_column_sql()} AS changed_column")
        .where(f"changed_column {in_list(PLAN_END_COLUMNS, lower=False)}")
    )
    relevant = schedule.join(
        anchored.selectExpr(
            "issue_id AS c_issue_id",
            "issue_key AS c_issue_key",
            "anchor_at AS c_anchor_at",
            "plan_end_source AS c_plan_end_source",
        ),
        F.expr("issue_id = c_issue_id AND changed_column = c_plan_end_source"),
        "inner",
    )

    # The two halves of "the value in force at the anchor": the newest change at
    # or before it carries that value in its `to`, and failing that the oldest
    # change after it carries the same value in its `from`.
    before = (
        relevant.where("changed_at <= c_anchor_at")
        .selectExpr(
            "*", "row_number() OVER (PARTITION BY issue_id ORDER BY changed_at DESC) AS rn"
        )
        .where("rn = 1")
        .selectExpr("issue_id AS b_issue_id", "to_date AS at_anchor_date")
    )
    after_rows = relevant.where("changed_at > c_anchor_at").selectExpr(
        "*", f"row_number() OVER ({BY_CHANGE}) AS after_seq"
    )
    first_after = (
        relevant.where("changed_at > c_anchor_at")
        .selectExpr("*", f"row_number() OVER ({BY_CHANGE}) AS rn")
        .where("rn = 1")
        .selectExpr("issue_id AS f_issue_id", "from_date AS before_first_change_date")
    )

    commitment = (
        anchored.join(before, F.expr("issue_id = b_issue_id"), "left")
        .join(first_after, F.expr("issue_id = f_issue_id"), "left")
        .selectExpr(
            "issue_id",
            "issue_key",
            "anchor_at",
            "approved_at",
            "plan_end_source",
            "1 AS baseline_seq",
            "coalesce(at_anchor_date, before_first_change_date, current_plan_end_date) "
            "  AS baseline_end_date",
            "CAST(NULL AS DATE) AS previous_end_date",
            "CAST(NULL AS INT) AS shift_days",
            "anchor_at AS set_at",
            "CAST(NULL AS STRING) AS set_by_display_name",
        )
        .where("baseline_end_date IS NOT NULL")
        .selectExpr(*BASELINE_UNION_COLS)
    )

    revisions = after_rows.selectExpr(
        "issue_id",
        "c_issue_key AS issue_key",
        "c_anchor_at AS anchor_at",
        "CAST(NULL AS TIMESTAMP) AS approved_at",
        "c_plan_end_source AS plan_end_source",
        "after_seq + 1 AS baseline_seq",
        "to_date AS baseline_end_date",
        "from_date AS previous_end_date",
        "datediff(to_date, from_date) AS shift_days",
        "changed_at AS set_at",
        "author_display_name AS set_by_display_name",
    ).selectExpr(*BASELINE_UNION_COLS)

    # `issue_role` comes from the lineage rather than from `anchored`, so the two
    # tables can never disagree about what an issue is.
    return (
        commitment.unionByName(revisions)
        .join(lineage(), ["issue_id"], "left")
        .selectExpr(
            G.id_sql("issue_id"),
            "issue_key",
            "baseline_seq",
            "baseline_seq > 1 AS is_rebaseline",
            "baseline_end_date",
            "previous_end_date",
            "shift_days",
            "set_at",
            "CAST(set_at AS DATE) AS set_date",
            "set_by_display_name",
            f"{sql_literal(anchor)} AS baseline_anchor",
            "approved_at",
            "plan_end_source",
            *LINEAGE_COLS,
            *STAMP,
        )
    )


# ---------------------------------------------------------------------------
# Approval gates
# ---------------------------------------------------------------------------

APPROVAL_COLS = [
    "issue_id",
    "issue_key",
    "gate_name",
    "gate_state",
    "gate_value",
    "granted_at",
    "granted_by_display_name",
    "days_in_gate",
]


@dp.materialized_view(
    name=gold_name(G.APPROVAL),
    comment=(
        "One row per paper per approval gate - PRF, FD, director of tech, EAB - with "
        "`gate_state` (granted / not_granted / pending), when it was granted and by "
        "whom, and how long it has been sitting. The funnel *counts* come off "
        "gold_issue.funnel_stage without touching this table; this one answers "
        "time-to-approval and which gate is the slow one. An empty value is `pending` "
        "rather than `not_granted`: a select nobody touched is not a decision. Scoped "
        "to the paper roles, because that is where the approval fields live."
    ),
    cluster_by=["issue_key"],
)
def approval():
    empty_schema = (
        "issue_id string, issue_key string, gate_name string, gate_state string, "
        "gate_value string, granted_at timestamp, granted_by_display_name string, "
        "days_in_gate int"
    )
    if not MODEL.gates:
        # No gates configured is a legitimate state, and an empty table with the
        # right schema beats a missing dataset: a tile reading zero is
        # diagnosable, a query against a table that is not there is not.
        blank = spark.createDataFrame([], empty_schema)  # noqa: F821
        return blank.join(lineage(), ["issue_id"], "left").selectExpr(
            G.id_sql("issue_id"), *APPROVAL_COLS[1:], *LINEAGE_COLS, *STAMP
        )

    papers = in_list(PAPER_ROLES, lower=False)
    per_gate = []
    for gate in MODEL.gates:
        # The first move into a granted value is the grant. A window rather than
        # `min_by`, which is not on every runtime this pipeline may land on.
        granted = (
            changes("issue_id", "changed_at", "history_id", "to_value", "canonical_name")
            .where(f"canonical_name = {sql_literal(gate.column)}")
            .where(f"lower(trim(to_value)) {in_list(gate.granted_values)}")
            .selectExpr("*", f"row_number() OVER ({BY_CHANGE}) AS rn")
            .where("rn = 1")
            .selectExpr("issue_id AS g_issue_id", "changed_at AS granted_at")
        )
        author = (
            changes("issue_id", "changed_at", "history_id", "to_value", "canonical_name", "author_display_name")
            .where(f"canonical_name = {sql_literal(gate.column)}")
            .where(f"lower(trim(to_value)) {in_list(gate.granted_values)}")
            .selectExpr("*", f"row_number() OVER ({BY_CHANGE}) AS rn")
            .where("rn = 1")
            .selectExpr("issue_id AS au_issue_id", "author_display_name AS granted_by_display_name")
        )
        per_gate.append(
            issues("issue_id", "issue_key", "created_at", gate.column)
            .where(f"issue_role {papers}")
            .selectExpr(
                "issue_id",
                "issue_key",
                "created_at",
                f"{sql_literal(gate.name)} AS gate_name",
                f"CAST({gate.column} AS STRING) AS gate_value",
                f"{MODEL.gate_state_sql(gate)} AS gate_state",
            )
            .join(granted, F.expr("issue_id = g_issue_id"), "left")
            .join(author, F.expr("issue_id = au_issue_id"), "left")
            .selectExpr(
                "issue_id",
                "issue_key",
                "gate_name",
                "gate_state",
                "gate_value",
                "granted_at",
                "granted_by_display_name",
                # Time to grant where it was granted; time waiting where it is not.
                "CASE WHEN granted_at IS NOT NULL "
                "     THEN datediff(CAST(granted_at AS DATE), CAST(created_at AS DATE)) "
                "     WHEN gate_state = 'pending' "
                "     THEN datediff(current_date(), CAST(created_at AS DATE)) "
                "END AS days_in_gate",
            )
        )

    stacked = per_gate[0]
    for frame in per_gate[1:]:
        stacked = stacked.unionByName(frame)

    return stacked.join(lineage(), ["issue_id"], "left").selectExpr(
        G.id_sql("issue_id"), *APPROVAL_COLS[1:], *LINEAGE_COLS, *STAMP
    )
