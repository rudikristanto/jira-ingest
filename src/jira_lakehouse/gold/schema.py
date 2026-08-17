"""Dataset names, and the SQL for every column gold decides rather than projects.

The split is the same one silver draws: `jira_lakehouse.gold` decides *what the
columns are*, `jira_lakehouse.pipelines.gold` decides *what to publish*. Nothing
here needs a live `spark`, which is what lets `tests/test_gold_model.py` check
the health rule, the date precedence and the narrative text without Databricks.

Every expression below reads `conf/gold.yml` through a `GoldModel`, so a
threshold is a setting rather than a number buried in a `CASE`. That is the whole
point of the layer: an executive who disagrees with "at risk" should be able to
change what it means without a pull request, and be able to see, from
`model_version`, which definition produced the number they are looking at.
"""

from __future__ import annotations

from .model import DATE_SLOTS, PORTFOLIO_ROLES, GoldModel, in_list, sql_literal

# ---------------------------------------------------------------------------
# Dataset names
# ---------------------------------------------------------------------------

#: The spine. One row per issue, always - see `lineage.build_lineage`.
ISSUE = "issue"
ISSUE_LINEAGE = "issue_lineage"

#: Internal: the issue spine before the work below each issue has been counted, so
#: its health verdict is the issue on its own. Published because a health rollup
#: would otherwise be a table depending on itself; `ISSUE` is the one to read, and
#: its comment says so. Same pattern as silver's `issue_worklog_scd`.
ISSUE_BASE = "issue_base"

#: The one genuine many-to-many, kept as a bridge with an allocation weight so a
#: division rollup can be made additive on purpose rather than by accident.
ISSUE_DIVISION = "issue_division"

#: Event grain: the tables an analyst takes a surprising tile apart with.
STATUS_INTERVAL = "status_interval"
VALUE_CHANGE = "value_change"
BASELINE = "baseline"
COMPLETION = "completion"
APPROVAL = "approval"
ISSUE_DAILY = "issue_daily"

#: The marts. Views over `ISSUE` with rollups precomputed in the build - a view
#: that aggregates is a view that gets slow exactly when an executive opens it.
PAPER = "paper"
INITIATIVE = "initiative"
PERMIT = "permit"
TRACEABILITY = "traceability"

#: Conformance. Empty is *not* the expected state here, unlike silver's mapping
#: errors: Jira data never is. It is a worklist with counts, and the coverage
#: number belongs on the executive dashboard itself.
MODEL_EXCEPTION = "model_exception"
COVERAGE = "coverage"

#: Conformed dimensions. Thin, and the place the STRING-versus-BIGINT decision
#: silver deferred finally gets made - see `id_sql`.
DIM_DATE = "dim_date"
DIM_ISSUE_TYPE = "dim_issue_type"
DIM_STATUS = "dim_status"
DIM_PROJECT = "dim_project"
DIM_PERSON = "dim_person"
DIM_TEAM = "dim_team"
DIM_SPRINT = "dim_sprint"
DIM_DIVISION = "dim_division"

DIMENSIONS = (
    DIM_DATE,
    DIM_DIVISION,
    DIM_ISSUE_TYPE,
    DIM_PERSON,
    DIM_PROJECT,
    DIM_SPRINT,
    DIM_STATUS,
    DIM_TEAM,
)

GOLD_DATASETS = (
    *DIMENSIONS,
    ISSUE,
    ISSUE_BASE,
    ISSUE_LINEAGE,
    ISSUE_DIVISION,
    STATUS_INTERVAL,
    VALUE_CHANGE,
    BASELINE,
    COMPLETION,
    APPROVAL,
    ISSUE_DAILY,
    PAPER,
    INITIATIVE,
    PERMIT,
    TRACEABILITY,
    MODEL_EXCEPTION,
    COVERAGE,
)

#: Stamped on every gold row. Not silver's `_seq` tail: a gold row is derived
#: from many silver rows and there is no single extraction that produced it, so
#: the honest stamp is when this build ran and which revision of `conf/gold.yml`
#: it ran with.
BUILD_COLUMNS = ("_gold_built_at", "_gold_model_version")


def build_stamp(model: GoldModel) -> list[str]:
    return [
        "current_timestamp() AS _gold_built_at",
        f"CAST({model.version} AS INT) AS _gold_model_version",
    ]


# ---------------------------------------------------------------------------
# Ids
# ---------------------------------------------------------------------------


#: What `gold_issue` takes from silver verbatim, in publication order. Named
#: rather than `SELECT *`, so a new canonical field in `conf/<env>.yml` does not
#: silently widen the table people build dashboards on - it is added here when
#: somebody decides it belongs.
#:
#: In the wheel rather than in the pipeline module because `60_conformance.py`
#: has to check the same list against the same environment. Two copies is how one
#: of them gets a column added and the other does not.
ISSUE_SPINE_COLUMNS: tuple[str, ...] = (
    "issue_id",
    "issue_key",
    "summary",
    "project_id",
    "project_key",
    "project_name",
    "issue_type_id",
    "issue_type_name",
    "issue_type_hierarchy_level",
    "parent_issue_id",
    "parent_issue_key",
    "status_id",
    "status_name",
    "status_category_key",
    "priority_name",
    "resolution_name",
    "assignee_account_id",
    "assignee_display_name",
    "reporter_display_name",
    "owner_display_name",
    "project_manager_display_name",
    "team_id",
    "team_name",
    "rag_status_name",
    "initiative_type_name",
    "story_type_name",
    "reason_for_on_hold",
    "labels",
    "component_names",
    "fix_version_names",
    "sprint_ids",
    "sprint_names",
    "created_at",
    "updated_at",
    "resolved_at",
    "status_changed_at",
    "due_date",
    "planned_start_date",
    "planned_end_date",
    "planned_go_live_date",
    "start_date",
    "release_date",
    "actual_start_date",
    "actual_completion_date",
    "time_spent_seconds",
    "original_estimate_seconds",
    "comment_count",
    "watch_count",
)


def spine_columns(available: tuple[str, ...]) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """`(present, missing)` for the spine against one environment's silver columns.

    Missing ones are **dropped, not NULL-filled**, and reported as
    `missing_silver_column`. NULL-filling would need a type per column and would
    publish a schema that looks complete while half of it is empty; dropping makes
    a query for that column fail with "column not found" and puts the reason -
    which is nearly always a canonical field that exists in `dev.yml` and not in
    this environment's file - in the exception table next to it.

    Passing an empty `available` skips the check, for a caller that has no silver
    config to hand.
    """
    if not available:
        return ISSUE_SPINE_COLUMNS, ()
    # `issue_id` is the key every silver issue table is built on and is not part
    # of `SilverConfig.standard_columns`, which is the system and canonical
    # *value* columns. Without this it reads as a column the environment lacks.
    known = set(available) | {"issue_id"}
    present = tuple(c for c in ISSUE_SPINE_COLUMNS if c in known)
    return present, tuple(c for c in ISSUE_SPINE_COLUMNS if c not in known)


def story_points_sql(model: GoldModel, available: tuple[str, ...]) -> str:
    """The configured point field, or a typed NULL where it does not resolve.

    Typed rather than dropped, unlike the spine columns above: every points-based
    measure sums this, and a missing column would fail the whole build for a
    metric that is already documented as untrustworthy until somebody says which
    of the site's two point fields is authoritative.
    """
    column = model.story_point_column
    if available and column not in set(available):
        return "CAST(NULL AS BIGINT) AS story_points"
    return f"CAST({column} AS BIGINT) AS story_points"


def id_sql(column: str, alias: str | None = None) -> str:
    """Silver's STRING id, cast to BIGINT, once and in one place.

    Silver keeps Jira's strings because seven of its 22 reference keys are not
    numbers at all, and a partial cast rule applied in two places - the fact and
    the dimension, written by two different pieces of code - is a join that
    silently returns nothing. Gold is one layer and one author, so the cast is
    cheap here and it is done for facts and dimensions from this one function.

    `try_cast`, not `cast`: an id that is somehow not numeric becomes NULL and
    shows up as an unjoinable row, rather than failing the update.
    """
    return f"try_cast({column} AS BIGINT) AS {alias or column}"


# ---------------------------------------------------------------------------
# The normalised schedule
# ---------------------------------------------------------------------------


#: The two slots whose value can come from the status history as well as from a
#: custom field, and which therefore go through `backstopped_actuals`.
BACKSTOPPED_SLOTS = ("actual_start", "actual_end")

#: What the un-backstopped reading of those two slots is called in the first
#: projection. The published column keeps the plain name, so nothing downstream
#: has to know the backstop exists.
RAW_SUFFIX = "_raw"


def date_columns(model: GoldModel, raw_suffix: str = "") -> list[str]:
    """Every normalised date slot, each with the column that supplied it.

    Nine roles carry eight different date fields between them and every one is
    nullable, so without this every health query is a `CASE` over issue type that
    somebody has to remember to extend. The `_source` column is not decoration:
    a normalised date is a date somebody will eventually not recognise, and
    "which field is this" should not require reading `conf/gold.yml`.

    `raw_suffix` renames the two backstopped slots, so the projection that fills
    them from the status history can publish the plain name without two columns
    of the same name colliding in one `SELECT`.
    """
    columns: list[str] = []
    for slot, typ in DATE_SLOTS.items():
        unit = "at" if typ == "TIMESTAMP" else "date"
        tail = raw_suffix if slot in BACKSTOPPED_SLOTS else ""
        columns.append(f"{model.date_sql(slot)} AS {slot}_{unit}{tail}")
        columns.append(f"{model.date_source_sql(slot)} AS {slot}_source{tail}")
    return columns


def raw_date_columns() -> list[str]:
    """The `_raw` columns to drop once the backstop has consumed them."""
    return [
        f"{slot}_{'at' if DATE_SLOTS[slot] == 'TIMESTAMP' else 'date'}{RAW_SUFFIX}"
        for slot in BACKSTOPPED_SLOTS
    ] + [f"{slot}_source{RAW_SUFFIX}" for slot in BACKSTOPPED_SLOTS]


def backstopped_actuals(model: GoldModel, raw_suffix: str = RAW_SUFFIX) -> list[str]:
    """Fill an empty actual start / end from the status history.

    The custom date fields are optional and frequently blank. Cycle time computed
    only from the issues whose fields were filled in is not a metric, it is a
    survey of who fills forms in - so where the field is NULL, the first
    transition into `indeterminate` and into `done` stand in, and the `_source`
    column says `status_history` rather than naming a field.

    Turned off by `policy.backstop_actual_dates: false`, in which case these are
    exactly the custom fields and nothing else.
    """
    start, end = f"actual_start_at{raw_suffix}", f"actual_end_at{raw_suffix}"
    start_src, end_src = f"actual_start_source{raw_suffix}", f"actual_end_source{raw_suffix}"
    if not model.policy_value("backstop_actual_dates"):
        return [
            f"{start} AS actual_start_at",
            f"{start_src} AS actual_start_source",
            f"{end} AS actual_end_at",
            f"{end_src} AS actual_end_source",
        ]
    # Parenthesised rather than relying on implicit concatenation: inside a list,
    # a forgotten comma looks exactly the same and silently fuses two columns.
    return [
        f"coalesce({start}, first_indeterminate_at) AS actual_start_at",
        (
            f"coalesce({start_src}, CASE WHEN first_indeterminate_at IS NOT NULL "
            "THEN 'status_history' END) AS actual_start_source"
        ),
        f"coalesce({end}, first_done_at) AS actual_end_at",
        (
            f"coalesce({end_src}, CASE WHEN first_done_at IS NOT NULL "
            "THEN 'status_history' END) AS actual_end_source"
        ),
    ]


def working_days_sql(model: GoldModel, start: str, end: str) -> str:
    """Working days in `[start, end)`, exactly, from the configured weekday set.

    Whole weeks in closed form plus at most six days enumerated, rather than
    generating one array element per day: a status interval on a stalled issue can
    be two years long, and `sequence` over that is a thousand-element array per
    row for a number that is arithmetic.

    Exact rather than `days * 5/7`, because the two headline uses are cycle time
    and time-in-status, and an approximation there is a number somebody will
    reconcile against a calendar and find wrong.
    """
    days = [int(d) for d in (model.policy_value("working_days") or [1, 2, 3, 4, 5])]
    per_week = len(days)
    listed = ", ".join(str(d) for d in days)
    span = f"datediff(CAST({end} AS DATE), CAST({start} AS DATE))"
    # ISO weekday of `start`, then the weekday `i` days later.
    dow = f"extract(DAYOFWEEK_ISO FROM CAST({start} AS DATE))"
    remainder = (
        f"size(filter(sequence(0, pmod({span}, 7) - 1), "
        f"i -> pmod({dow} - 1 + i, 7) + 1 IN ({listed})))"
    )
    return f"CASE WHEN {span} IS NULL THEN NULL ELSE floor({span} / 7) * {per_week} + {remainder} END"


def completion_at_sql(model: GoldModel) -> str:
    """When an issue was completed, per `policy.completion_event`.

    `first_done` is the default and the only one of the three that is always
    populated and always means the same thing: issues get resolved and reopened,
    and the custom completion field is optional. The other two are coalesced
    behind whichever is chosen, so the column is never NULL for an issue that is
    demonstrably finished.
    """
    order = {
        "first_done": ("first_done_at", "resolved_at", "actual_completion_date"),
        "resolved_at": ("resolved_at", "first_done_at", "actual_completion_date"),
        "actual_completion": ("actual_completion_date", "first_done_at", "resolved_at"),
    }[str(model.policy_value("completion_event"))]
    return "coalesce(" + ", ".join(f"CAST({c} AS TIMESTAMP)" for c in order) + ")"


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------


def health_inputs(model: GoldModel) -> list[str]:
    """The measurements the verdict is computed from, as their own columns.

    Published rather than inlined into the `CASE`, because every one of them is a
    number somebody asks for directly - "how many days overdue", "how far has the
    plan moved" - and because a verdict whose inputs are invisible is a verdict
    nobody trusts.
    """
    stale = int(model.policy_value("stale_days"))
    return [
        "status_category_key = 'done' AS is_done",
        "funnel_stage = 'cancelled' AS is_cancelled",
        # Overdue is measured against the *current* plan; slip against the
        # commitment. A project can be neither overdue nor on plan, and the two
        # columns are what makes that visible.
        """CASE WHEN status_category_key <> 'done' AND plan_end_date < current_date()
                 THEN datediff(current_date(), plan_end_date) ELSE 0 END AS days_overdue""",
        "plan_end_date < current_date() AND status_category_key <> 'done' AS is_overdue",
        "datediff(plan_end_date, baseline_end_date) AS slip_days",
        """CASE WHEN status_category_key = 'done'
                 THEN datediff(CAST(actual_end_at AS DATE), baseline_end_date)
                 ELSE datediff(current_date(), baseline_end_date) END AS days_behind_commit""",
        "datediff(current_date(), CAST(updated_at AS DATE)) AS days_since_update",
        f"""(status_category_key <> 'done'
             AND datediff(current_date(), CAST(updated_at AS DATE)) > {stale})
            AS is_stale""",
        "datediff(CAST(actual_end_at AS DATE), CAST(actual_start_at AS DATE)) AS cycle_time_days",
        "datediff(CAST(actual_end_at AS DATE), CAST(created_at AS DATE)) AS lead_time_days",
        "datediff(current_date(), CAST(status_changed_at AS DATE)) AS days_in_current_status",
    ]


def health_status_sql(model: GoldModel) -> str:
    """One rule, in one place, ordered most-severe first.

    `late_start` sits *after* `at_risk` deliberately: an issue that both started
    late and is overdue should read as at risk, which is the more actionable of
    the two. It survives as its own verdict for the case that is only a late
    start, which is the early warning nothing else catches.
    """
    off = int(model.policy_value("off_track_slip_days"))
    at_risk = int(model.policy_value("at_risk_slip_days"))
    grace = int(model.policy_value("late_start_grace_days"))
    return f"""CASE
        WHEN is_cancelled                                     THEN 'cancelled'
        WHEN is_done                                          THEN 'delivered'
        WHEN plan_end_date IS NULL                            THEN 'unscheduled'
        WHEN days_overdue > {off} OR slip_days > {off}        THEN 'off_track'
        WHEN days_overdue > 0 OR slip_days > {at_risk}
          OR is_stale OR is_blocked
          OR coalesce(descendant_off_track_count, 0) > 0           THEN 'at_risk'
        WHEN actual_start_at IS NULL
          AND plan_start_date < date_sub(current_date(), {grace})
                                                              THEN 'late_start'
        ELSE 'on_track'
    END"""


def health_reason_sql(model: GoldModel) -> str:
    """The human sentence behind the verdict.

    The first question after any red tile is *why*, and a column answers it
    without a drill-through - which is also what makes the verdict arguable
    rather than oracular. Genie reads it straight back to whoever asked.
    """
    stale = int(model.policy_value("stale_days"))
    clauses = [
        "CASE WHEN days_overdue > 0 THEN concat('overdue ', days_overdue, 'd') END",
        "CASE WHEN slip_days > 0 THEN concat('plan ', slip_days, 'd past the commitment') END",
        "CASE WHEN rebaseline_count > 1 THEN concat('rebaselined ', rebaseline_count, ' times') END",
        f"CASE WHEN is_stale THEN concat('no update in ', days_since_update, 'd (limit {stale})') END",
        "CASE WHEN is_blocked THEN 'blocked by an open issue' END",
        """CASE WHEN coalesce(descendant_off_track_count, 0) > 0
                THEN concat(descendant_off_track_count, ' of ', descendant_count,
                            ' items below it off track') END""",
        "CASE WHEN plan_end_date IS NULL AND NOT is_done THEN 'no planned end date' END",
        """CASE WHEN actual_start_at IS NULL AND plan_start_date < current_date()
                THEN 'not started' END""",
    ]
    return (
        "concat_ws('; ', filter(array(\n            "
        + ",\n            ".join(clauses)
        + "\n        ), x -> x IS NOT NULL))"
    )


def risk_score_sql() -> str:
    """0-100, for `which project is most at risk right now`.

    Weighted so the two things that actually predict a missed date - being
    already overdue, and a plan that has moved away from its commitment - carry
    the most. Delivered and cancelled work scores zero rather than being
    excluded, so a single `ORDER BY` over the whole portfolio is correct.

    It is a ranking, not a probability. The inputs are all published beside it.
    """
    return """CASE WHEN is_done OR is_cancelled THEN 0 ELSE
        least(100,
              coalesce(days_overdue, 0) * 2
            + greatest(coalesce(slip_days, 0), 0)
            + CASE WHEN is_stale THEN 15 ELSE 0 END
            + CASE WHEN is_blocked THEN 20 ELSE 0 END
            + coalesce(descendant_off_track_count, 0) * 5
            + CASE WHEN plan_end_date IS NULL THEN 10 ELSE 0 END)
    END"""


def rag_disagreement_sql() -> str:
    """Where Jira's reported RAG and the derived verdict do not agree.

    A portfolio reporting green while the data says off-track is a governance
    finding in its own right, and here it is one boolean rather than a
    reconciliation exercise. Only compares where a RAG was actually reported.
    """
    return """CASE WHEN rag_status_name IS NULL THEN NULL
        ELSE lower(trim(rag_status_name)) IN ('green', 'g', 'on track')
             AND health_status IN ('off_track', 'at_risk')
    END"""


# ---------------------------------------------------------------------------
# Changes
# ---------------------------------------------------------------------------


#: `Jira field id -> the gold column it moves`, for the system fields. Silver's
#: changelog rows name custom fields through `canonical_name` and system fields
#: only by Jira's `field_id`, so without this a query for "changes to the due
#: date" has to know that Jira spells it `duedate`.
#:
#: One column per field id, even where silver publishes two (`status` feeds both
#: `status_id` and `status_name`): this is a label for a human and for Genie, and
#: the id half is already on the row as `from_value_id` / `to_value_id`.
SYSTEM_CHANGE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("duedate", "due_date"),
    ("status", "status_name"),
    ("resolution", "resolution_name"),
    ("assignee", "assignee_display_name"),
    ("reporter", "reporter_display_name"),
    ("priority", "priority_name"),
    ("parent", "parent_issue_key"),
    ("issuetype", "issue_type_name"),
    ("project", "project_key"),
    ("summary", "summary"),
    ("labels", "labels"),
    ("components", "component_names"),
    ("fixVersions", "fix_version_names"),
    ("timeoriginalestimate", "original_estimate_seconds"),
    ("timeestimate", "remaining_estimate_seconds"),
    ("timespent", "time_spent_seconds"),
    ("resolutiondate", "resolved_at"),
)


def changed_column_sql() -> str:
    """Which gold column a changelog row moved, in gold's own vocabulary.

    `canonical_name` where silver resolved one, falling back to the system-field
    map above. This is the column somebody filters on, so it has to be the name
    they see on `gold_issue` - not `duedate` on one table and `due_date` on the
    other.
    """
    branches = " ".join(
        f"WHEN {sql_literal(field_id)} THEN {sql_literal(column)}"
        for field_id, column in SYSTEM_CHANGE_COLUMNS
    )
    return f"coalesce(canonical_name, CASE field_id {branches} ELSE field_id END)"


def material_change_sql(model: GoldModel) -> str:
    """Which field changes the business actually tracks.

    Genie's default filter, and the difference between "the history of PPM-123"
    reading as a governance record and reading as an audit log of every
    description edit. Everything is still published - `is_material` is a flag,
    not a `WHERE` applied in the build.
    """
    tracked: set[str] = {model.story_point_column}
    for by_role in model.dates.values():
        for columns in by_role.values():
            tracked.update(columns)
    tracked.update(gate.column for gate in model.gates)
    canonical = in_list(tuple(sorted(c for c in tracked if c)), lower=False)
    return (
        "change_category IN ('status', 'schedule', 'estimate', 'scope', 'resolution')\n"
        f"        OR canonical_name {canonical}\n"
        "        OR field_id IN ('duedate', 'status', 'resolution', 'parent', 'issuetype')"
    )


def change_narrative_sql() -> str:
    """One readable sentence per change.

    This column is what turns "show me the full history of PPM-123" into a
    timeline a person can read from a question Genie can translate, instead of a
    six-column grid of `from_value` / `to_value` that has to be interpreted.
    """
    return """concat_ws(' ',
        coalesce(canonical_name, field_name, field_id),
        CASE WHEN from_value IS NULL AND to_value IS NOT NULL
                  THEN concat('set to ', to_value)
             WHEN to_value IS NULL AND from_value IS NOT NULL
                  THEN concat('cleared (was ', from_value, ')')
             WHEN from_value IS NULL AND to_value IS NULL
                  THEN 'changed'
             ELSE concat('moved from ', from_value, ' to ', to_value) END,
        CASE WHEN date_shift_days IS NOT NULL AND date_shift_days <> 0
             THEN concat('(', CASE WHEN date_shift_days > 0 THEN '+' ELSE '' END,
                         date_shift_days, 'd)') END,
        concat('by ', coalesce(author_display_name, 'an unknown user')))"""


# ---------------------------------------------------------------------------
# Progress
# ---------------------------------------------------------------------------


def pct_complete_sql(model: GoldModel) -> str:
    """Which of the two published measures `pct_complete` aliases.

    Both are always published. Points are the better measure where they are
    filled in; count is the one that never returns NULL, which is why it is the
    default. The site carries two point fields, so which one feeds the points
    basis is `policy.story_point_column` and is a question for whoever configured
    them.
    """
    if str(model.policy_value("progress_basis")) == "story_points":
        return "coalesce(pct_complete_by_points, pct_complete_by_count)"
    return "pct_complete_by_count"


def portfolio_role_filter(column: str = "issue_role") -> str:
    """What `gold_issue_daily` snapshots: the portfolio grain, not the estate.

    Thousands of issues rather than hundreds of thousands, so a daily grain is a
    few million rows a year. Story-level trend is answered from event grain -
    throughput from `gold_completion` by completion date, slippage from
    `gold_baseline` by the date the baseline moved - and snapshotting stories
    daily would multiply the layer's storage for questions already answered.
    """
    return f"{column} {in_list(PORTFOLIO_ROLES, lower=False)}"


__all__ = [
    "APPROVAL",
    "BASELINE",
    "BUILD_COLUMNS",
    "COMPLETION",
    "COVERAGE",
    "DIMENSIONS",
    "DIM_DATE",
    "DIM_DIVISION",
    "DIM_ISSUE_TYPE",
    "DIM_PERSON",
    "DIM_PROJECT",
    "DIM_SPRINT",
    "DIM_STATUS",
    "DIM_TEAM",
    "GOLD_DATASETS",
    "INITIATIVE",
    "ISSUE",
    "ISSUE_BASE",
    "ISSUE_DAILY",
    "ISSUE_DIVISION",
    "ISSUE_LINEAGE",
    "ISSUE_SPINE_COLUMNS",
    "MODEL_EXCEPTION",
    "PAPER",
    "PERMIT",
    "STATUS_INTERVAL",
    "SYSTEM_CHANGE_COLUMNS",
    "TRACEABILITY",
    "VALUE_CHANGE",
    "backstopped_actuals",
    "build_stamp",
    "change_narrative_sql",
    "changed_column_sql",
    "completion_at_sql",
    "date_columns",
    "health_inputs",
    "health_reason_sql",
    "health_status_sql",
    "id_sql",
    "material_change_sql",
    "pct_complete_sql",
    "portfolio_role_filter",
    "rag_disagreement_sql",
    "raw_date_columns",
    "risk_score_sql",
    "spine_columns",
    "story_points_sql",
    "working_days_sql",
]
