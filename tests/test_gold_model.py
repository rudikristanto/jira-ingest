"""Checks on the gold layer's semantic model, with no Spark and no Databricks.

`jira_lakehouse.gold.model` and `.schema` hold configuration parsing and SQL
strings, so they are an ordinary import. `.lineage` builds DataFrames and needs a
`pyspark.sql.functions`, which is stubbed - the SQL *strings* it generates are the
part worth pinning here, because the ancestor assignment is the one piece of logic
in the layer that is subtle rather than long.

What this deliberately does not check: whether the numbers are right. Only a query
against a real Jira extract can settle that. What it can settle is that the
shipped `conf/gold.yml` resolves cleanly against the shipped `conf/dev.yml`, that
every generated expression is syntactically well-formed, and that a mistake in the
model file produces the error row it claims to.
"""

import sys
import tempfile
import types
from pathlib import Path

sys.path.insert(0, "src")

# Enough of pyspark for `gold.lineage` to import. It never executes here.
_functions = types.ModuleType("pyspark.sql.functions")
for _name in ("col", "expr", "min", "count", "countDistinct", "max"):
    setattr(_functions, _name, lambda *a, **k: None)
_sql = types.ModuleType("pyspark.sql")
_sql.functions = _functions
_pyspark = types.ModuleType("pyspark")
_pyspark.sql = _sql
sys.modules.setdefault("pyspark", _pyspark)
sys.modules.setdefault("pyspark.sql", _sql)
sys.modules.setdefault("pyspark.sql.functions", _functions)

from jira_lakehouse.gold import lineage as L  # noqa: E402
from jira_lakehouse.gold import model as M  # noqa: E402
from jira_lakehouse.gold import schema as G  # noqa: E402
from jira_lakehouse.naming import LAYERS, assert_distinct, compose  # noqa: E402
from jira_lakehouse.silver.fieldmap import load_field_map  # noqa: E402
from jira_lakehouse.silver.schema import build_config  # noqa: E402

CONF = Path("conf")
GOLD_YML = CONF / "gold.yml"


def balanced(sql: str) -> bool:
    """Parens balanced outside of string literals - the same check silver uses."""
    depth, quote = 0, None
    for char in sql:
        if quote:
            if char == quote:
                quote = None
        elif char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                return False
    return depth == 0 and quote is None


# --- the shipped model resolves against the shipped field map --------------

COLUMNS = build_config(load_field_map(CONF / "dev.yml", "dev")).standard_columns
MODEL = M.load_gold_model(GOLD_YML, COLUMNS)

errors = [p for p in MODEL.problems if p.severity == M.SEVERITY_ERROR]
assert not errors, "conf/gold.yml has errors against conf/dev.yml: " + "; ".join(
    f"{p.check}: {p.message}" for p in errors
)
print("conf/gold.yml resolves against conf/dev.yml with no errors")

# Every role the layer knows about is mapped, or the marts that filter on it are
# permanently empty and nothing says why.
unmapped = [p.subject_role for p in MODEL.problems if p.check == "unmapped_role"]
assert not unmapped, f"roles with no issue type mapped: {unmapped}"

# The two fields that name a division must both be mappable, or the HR/finance
# seam has nothing to land on.
for column in ("tech_delivery_division_id", "tech_delivery_division_ids"):
    assert column in COLUMNS, f"{column} is not a silver column - dim_division is empty"
print("all", len(M.ROLES), "roles mapped |", len(MODEL.gates), "gates |",
      len(MODEL.funnel), "funnel stages")


# --- the compiled vocabulary says what the file says -----------------------

role_sql = MODEL.role_sql()
assert balanced(role_sql), role_sql
for name, role in (("project paper", "project_paper"), ("permit to build", "permit"),
                   ("engineering task", "task"), ("sub task", "subtask")):
    assert f"'{name}'" in role_sql and f"THEN '{role}'" in role_sql, (
        f"{name!r} does not resolve to {role}"
    )
# A searched CASE, not a simple one: each branch tests a list against one column,
# and `CASE col WHEN IN (...)` is not SQL.
assert role_sql.startswith("CASE WHEN lower(trim(issue_type_name)) IN ("), role_sql[:80]
assert "ELSE 'other'" in role_sql, (
    "an unmapped issue type must fall to `other` and stay published - the "
    "template-driven half of the estate has to survive the layer"
)

space_sql = MODEL.space_role_sql()
assert balanced(space_sql), space_sql
assert "'PPM'" in space_sql and "'planning'" in space_sql
assert "'ARB'" in space_sql and "'governance'" in space_sql
assert "ELSE 'delivery'" in space_sql, (
    "delivery claims `*`, so it must be the ELSE branch: a delivery space added "
    "tomorrow has to resolve without a config change"
)
assert MODEL.wildcard_space == "delivery"

funnel_sql = MODEL.funnel_stage_sql()
assert balanced(funnel_sql) and "ELSE 'other'" in funnel_sql
print("role / space / funnel SQL: balanced, and mapping what the file says")


# --- date precedence is per role, and the epic case is the reason ----------

plan_end = MODEL.date_sql("plan_end")
assert balanced(plan_end), plan_end
# On an epic the due date *is* the commitment and planned_end_date is often unset,
# so the epic branch must read due_date first. Getting this backwards is silent:
# every epic reads as unscheduled.
epic_branch = plan_end.split("WHEN issue_role IN ('epic'")[1].split("WHEN")[0]
assert epic_branch.index("due_date") < epic_branch.index("planned_end_date"), (
    "the epic branch of plan_end must prefer due_date over planned_end_date"
)
assert "coalesce(CAST(planned_end_date AS DATE), CAST(due_date AS DATE))" in plan_end, (
    "the default branch must be planned_end_date then due_date"
)

# Every candidate is cast to the slot's type. A slot mixing a DATE custom field
# with a TIMESTAMP one is an analysis error without this.
for slot, typ in M.DATE_SLOTS.items():
    sql = MODEL.date_sql(slot)
    assert balanced(sql), f"{slot}: {sql}"
    for column in MODEL.slot_columns(slot):
        assert f"CAST({column} AS {typ})" in sql, f"{slot} reads {column} without a cast"
    source = MODEL.date_source_sql(slot)
    assert balanced(source), f"{slot} source: {source}"

# The published column set: one value and one source per slot, and the two
# backstopped slots renamed so the backstop can publish the plain name.
published = [c.rpartition(" AS ")[2] for c in G.date_columns(MODEL)]
assert len(published) == len(set(published)) == 2 * len(M.DATE_SLOTS)
raw = [c.rpartition(" AS ")[2] for c in G.date_columns(MODEL, G.RAW_SUFFIX)]
assert set(G.raw_date_columns()) < set(raw), "raw_date_columns must name what it drops"
backstopped = [c.rpartition(" AS ")[2] for c in G.backstopped_actuals(MODEL)]
assert backstopped == ["actual_start_at", "actual_start_source",
                       "actual_end_at", "actual_end_source"]
assert not set(backstopped) & set(raw), (
    "the backstop must not alias to a column the raw projection already produced - "
    "two columns of one name in a SELECT is the bug this suffix exists to prevent"
)
print("date slots:", ", ".join(M.DATE_SLOTS), "| per-role precedence and casts OK")


# --- the health rule carries the configured thresholds --------------------

for builder in (G.health_status_sql(MODEL), G.health_reason_sql(MODEL), G.risk_score_sql(),
                G.rag_disagreement_sql(), G.change_narrative_sql(), G.changed_column_sql(),
                G.material_change_sql(MODEL), G.completion_at_sql(MODEL),
                G.working_days_sql(MODEL, "a", "b"), *G.health_inputs(MODEL)):
    assert balanced(builder), builder

health = G.health_status_sql(MODEL)
assert f"> {MODEL.policy_value('off_track_slip_days')}" in health
assert f"> {MODEL.policy_value('at_risk_slip_days')}" in health
for verdict in ("cancelled", "delivered", "unscheduled", "off_track", "at_risk",
                "late_start", "on_track"):
    assert f"'{verdict}'" in health, f"health_status cannot return {verdict}"
# Severity order: the more actionable verdict has to win, or an overdue project
# that also started late reads as a late start and nobody chases it.
assert health.index("'off_track'") < health.index("'at_risk'") < health.index("'late_start'")

# The baseline is built from changes to the plan_end columns, so those must be
# material or the change feed and the baseline table disagree.
material = G.material_change_sql(MODEL)
for column in MODEL.slot_columns("plan_end"):
    assert f"'{column}'" in material or column == "due_date", column
assert "'due_date'" in G.changed_column_sql(), (
    "the system due date must map to gold's column name, or a query for changes to "
    "due_date finds nothing and a query for `duedate` is needed instead"
)
print("health rule carries the configured thresholds; verdicts ordered most-severe first")


# --- the lineage assigns ancestors by role, never by distance -------------

epic_slot = L._slot_sql("key", ("epic",))
assert balanced(epic_slot), epic_slot
# Self first, so an epic is its own epic_key and a rollup grouped by epic_key
# includes it.
assert epic_slot.startswith("CASE WHEN issue_role IN ('epic') THEN issue_key")
# ...then every hop, so a story with no epic still finds the epic two levels up.
for hop in range(1, L.HOPS + 1):
    assert f"WHEN h{hop}_role IN ('epic') THEN h{hop}_key" in epic_slot, f"hop {hop} missing"
assert "h1_role IN ('story', 'task', 'bug')" in L._slot_sql("key", ("story", "task", "bug")), (
    "story, task and bug are siblings under an epic and share one work_item slot"
)

status = L._lineage_status_sql()
assert balanced(status), status
for verdict in ("cycle", "too_deep", "unmodelled", "ambiguous_paper", "ambiguous_permit",
                "no_paper", "orphan", "no_permit", "no_initiative", "complete"):
    assert f"'{verdict}'" in status, f"lineage_status cannot return {verdict}"
# Structural defects first: a cycle makes every other verdict meaningless.
assert status.index("'cycle'") < status.index("'unmodelled'") < status.index("'complete'")
assert L.SLOTS[-1][0] == "strategy", "the climb must fill strategy_key for papers"
print("lineage: ancestors assigned by role over", L.HOPS, "hops |",
      len(L.SLOTS), "slots |", "status ordered worst-first")


# --- an empty list compiles to something valid ---------------------------
# Reachable from a configuration mistake - a dates block whose every column was
# dropped - and `IN ()` is a syntax error that would fail the whole update.
assert M.in_list(()) == "IN (NULL)"
assert M.sql_literal("it's") == "'it\\'s'"


# --- dataset names are unique, and gold does not collide with silver ------

assert len(G.GOLD_DATASETS) == len(set(G.GOLD_DATASETS))

# The spine resolves whole against dev, and degrades by dropping - never by
# failing - against an environment whose field map is behind.
present, missing = G.spine_columns(COLUMNS)
assert not missing, f"dev.yml does not publish spine columns: {missing}"
assert present == G.ISSUE_SPINE_COLUMNS
thin, dropped = G.spine_columns(("issue_key", "created_at"))
assert thin == ("issue_id", "issue_key", "created_at") and "planned_end_date" in dropped, (
    "a spine column the environment lacks must be dropped and reported, not "
    "NULL-filled into a schema that looks complete"
)
assert "CAST(NULL AS BIGINT)" in G.story_points_sql(MODEL, ("issue_id",)), (
    "the point column is typed-NULL rather than dropped: every points measure sums it"
)
assert MODEL.story_point_column in G.story_points_sql(MODEL, COLUMNS)
assert "gold" in LAYERS, "the gold layer must be registered for the collision check"
assert_distinct({"bronze": ("bronze", ""), "silver": ("silver", ""), "gold": ("gold", "")})
try:
    assert_distinct({"silver": ("x", ""), "gold": ("x", "")})
except ValueError as exc:
    assert "gold" in str(exc) and "silver" in str(exc)
else:
    raise AssertionError("two layers resolving to one prefix must be refused")
assert compose("gold", G.ISSUE, "") == "gold_issue"
print(len(G.GOLD_DATASETS), "gold datasets, names unique and distinct from silver")


# --- a mistake in the model file produces the row it claims to ------------


def problems_for(body: str) -> dict[str, list[M.ModelProblem]]:
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "gold.yml"
        path.write_text(body, encoding="utf-8")
        model = M.load_gold_model(path, COLUMNS)
    found: dict[str, list[M.ModelProblem]] = {}
    for problem in model.problems:
        found.setdefault(problem.check, []).append(problem)
    return found


BASE = """
model_version: 1
spaces:
  planning: ["PPM"]
  delivery: ["*"]
roles:
  project_paper: ["Project Paper"]
dates:
  plan_end:
    default: [planned_end_date]
"""

cases = {
    "unknown_role": BASE + '\nroles:\n  not_a_role: ["X"]\n  project_paper: ["P"]\n',
    "duplicate_issue_type": BASE.replace(
        'project_paper: ["Project Paper"]',
        'project_paper: ["Project Paper"]\n  work_paper: ["project paper"]',
    ),
    "multiple_wildcard_spaces": BASE.replace(
        'planning: ["PPM"]', 'planning: ["*"]\n  governance: ["*"]'
    ),
    "unknown_date_column": BASE.replace("[planned_end_date]", "[no_such_column]"),
    "unknown_date_slot": BASE + "\n  plan_middle:\n    default: [due_date]\n",
    "invalid_policy_value": BASE + "\npolicy:\n  baseline_anchor: whenever\n",
    "unknown_policy_key": BASE + "\npolicy:\n  stale_weeks: 4\n",
    "unknown_gate_field": BASE + "\ngates:\n  x:\n    field: not_a_field\n",
    "missing_model_version": BASE.replace("model_version: 1", "environment: dev"),
    "unknown_setting": BASE.replace("model_version: 1", "model_version: 1\nspacez: {}"),
}
for check, body in cases.items():
    found = problems_for(body)
    assert check in found, f"{check} was not reported. Reported: {sorted(found)}"
print("all", len(cases), "configuration mistakes reported by name")

# Nothing raises. A gold layer that resolves nine roles of ten and says which one
# is broken is worth more than one that refuses to start.
broken = problems_for("model_version: 1\n")
assert "missing_roles" in broken, "a file with no roles must report, not raise"

# ...except a file with nothing readable in it, where there is no degraded mode.
for body, expected in (("[]\n", ValueError), (": :\n", ValueError)):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "gold.yml"
        path.write_text(body, encoding="utf-8")
        try:
            M.load_gold_model(path)
        except expected:
            pass
        else:
            raise AssertionError(f"{body!r} should raise {expected.__name__}")
print("unreadable or structurally empty files raise; every other mistake is a row")
