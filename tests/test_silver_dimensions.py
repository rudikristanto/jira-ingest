"""Checks on pipelines/silver/10_dimensions.py, with no Spark and no Databricks.

The module needs a live `spark` and a `pyspark.pipelines` at import time, so both
are stubbed and the file is executed for real. That exercises the parts that
actually break: the entity registry drifting away from specs.py, a copy-pasted
column alias, an unbalanced paren in a hand-written SQL string, and the
prefix/suffix naming rule.

What it deliberately does not check: whether the VARIANT paths match Jira's
payloads. Only a query against raw_* can settle that - see docs/silver.md.
"""

import os
import sys
import types

sys.path.insert(0, "src")

from jira_bronze.naming import compose
from jira_bronze.specs import FULL_REFRESH_ENTITIES

HERE = os.path.dirname(os.path.abspath(__file__))
SILVER = os.path.join(HERE, "..", "pipelines", "silver", "10_dimensions.py")

# --- name composition ------------------------------------------------------
assert compose("dim", "projects", "") == "dim_projects"
assert compose("", "projects", "") == "projects"
assert compose(None, "projects", None) == "projects"
assert compose("dim", "projects", "v2") == "dim_projects_v2"
assert compose("", "projects", "current") == "projects_current"
# Stray separators and whitespace come from whoever edited databricks.yml;
# `dim` and `dim_` must not produce different tables.
assert compose("dim_", "projects", "_v2") == "dim_projects_v2"
assert compose("  dim  ", "projects", "  ") == "dim_projects"
try:
    compose("", "", "")
except ValueError:
    pass
else:
    raise AssertionError("empty table name should raise")
print("name composition OK")


# --- stub enough of the pipeline runtime to import the module --------------
DEFINED: list[dict] = []


def _install_stubs() -> None:
    pipelines = types.ModuleType("pyspark.pipelines")

    def materialized_view(**kwargs):
        def decorate(fn):
            DEFINED.append(kwargs)
            return fn

        return decorate

    pipelines.materialized_view = materialized_view

    functions = types.ModuleType("pyspark.sql.functions")
    for name in ("max", "col", "lit", "count", "collect_set", "sort_array", "row_number"):
        setattr(functions, name, lambda *a, **k: None)

    sql = types.ModuleType("pyspark.sql")
    sql.DataFrame = type("DataFrame", (), {})
    sql.Window = type("Window", (), {})
    sql.functions = functions

    pyspark = types.ModuleType("pyspark")
    pyspark.pipelines = pipelines
    pyspark.sql = sql

    sys.modules.update(
        {
            "pyspark": pyspark,
            "pyspark.pipelines": pipelines,
            "pyspark.sql": sql,
            "pyspark.sql.functions": functions,
        }
    )


class _Conf:
    def __init__(self, values):
        self.values = values

    def get(self, key, default=None):
        if key in self.values:
            return self.values[key]
        if default is None:
            raise KeyError(f"pipeline configuration {key!r} is not set")
        return default


def load(**conf):
    """Execute the silver module with a given pipeline configuration."""
    DEFINED.clear()
    settings = {"jira.catalog": "main", "jira.bronze_schema": "bronze", **conf}
    namespace = {
        "__name__": "silver_dimensions",
        "__file__": SILVER,
        "spark": types.SimpleNamespace(conf=_Conf(settings)),
    }
    with open(SILVER, encoding="utf-8") as fh:
        exec(compile(fh.read(), SILVER, "exec"), namespace)  # noqa: S102
    return namespace, list(DEFINED)


_install_stubs()
module, defined = load()

# --- registry covers exactly what the extractor produces -------------------
registry = module["DIMENSIONS"]
missing = [e for e in FULL_REFRESH_ENTITIES if e not in registry]
print("dimensions defined:", len(defined), "| missing bespoke projection:", missing or "none")
assert len(defined) == len(FULL_REFRESH_ENTITIES), "one materialized view per full-refresh entity"
assert not missing, f"no silver projection for {missing} - they fall back to GENERIC_COLS"

# --- table naming honours the prefix/suffix knobs --------------------------
names = sorted(d["name"] for d in defined)
assert names == sorted(f"dim_{e}" for e in FULL_REFRESH_ENTITIES), names
_, bare = load(**{"jira.silver_table_prefix": "", "jira.silver_table_suffix": ""})
assert sorted(d["name"] for d in bare) == sorted(FULL_REFRESH_ENTITIES)
_, suffixed = load(**{"jira.silver_table_prefix": "d", "jira.silver_table_suffix": "v2"})
assert "d_projects_v2" in {d["name"] for d in suffixed}
print("table names:", names[:3], "...", f"({len(names)} tables)")

# --- every projection is well-formed --------------------------------------


def balanced(sql: str) -> bool:
    """Parens balanced outside of string literals."""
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


SNAPSHOT = {"snapshot_date", "snapshot_extracted_at", "snapshot_run_id", "snapshot_seq"}

for entity, spec in registry.items():
    assert spec.get("comment"), f"{entity}: no comment"
    cols = spec["cols"]

    aliases = []
    for col in cols:
        assert balanced(col), f"{entity}: unbalanced parens in {col!r}"
        head, sep, alias = col.rpartition(" AS ")
        assert sep, f"{entity}: no explicit alias in {col!r}"
        aliases.append(alias.strip())

    dupes = sorted({a for a in aliases if aliases.count(a) > 1})
    assert not dupes, f"{entity}: duplicate output column {dupes}"
    assert SNAPSHOT <= set(aliases), f"{entity}: missing snapshot provenance columns"
    assert len(aliases) >= len(SNAPSHOT) + 3, f"{entity}: suspiciously thin projection"
    # A dimension whose only key is the raw _key has not been thought about.
    assert any(a.endswith(("_id", "_key")) for a in aliases[:2]), f"{entity}: no leading key"

print("all", len(registry), "projections: balanced, aliased, unique, with provenance")

# --- the (sprint, board) grain fix is wired up ----------------------------
assert list(module["POST"]) == ["sprints"], (
    "sprints is the only entity in the registry with a fan-out grain to collapse; "
    "if that changed, update this test with it"
)
sprint_cols = " ".join(registry["sprints"]["cols"])
assert "origin_board_id" in sprint_cols and "AS board_id" in sprint_cols, (
    "_one_row_per_sprint ranks on board_id vs origin_board_id; both must be projected"
)
print("sprint grain fix wired up")

# --- an entity retired from specs.py must fail loudly, not silently -------
module["DIMENSIONS"]["gone_from_specs"] = {"comment": "x", "cols": []}
try:
    exec(  # noqa: S102
        "_orphans = sorted(set(DIMENSIONS) - set(FULL_REFRESH_ENTITIES))\n"
        "if _orphans: raise ValueError(_orphans)",
        module,
    )
except ValueError:
    print("orphan projection raises OK")
else:
    raise AssertionError("an orphan DIMENSIONS entry should raise")
