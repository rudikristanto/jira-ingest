"""Checks on 20_issue_children.py's projections, with no Spark.

The module needs a live `spark` and a `pyspark.pipelines` at import time, so both
are stubbed and the file is executed for real.

Whether a VARIANT path matches Jira's payload is not something this can settle -
only a query against `raw_*` can, see docs/local-dev.md. What it can settle is
that a timestamp column parses the *shape* its endpoint actually sends. That is
worth pinning because getting it wrong is invisible: a mis-parsed timestamp is
NULL, and a NULL date reads as "this never happened" rather than as an error.
`issue_changelog.changed_at` shipped that way - `/changelog/bulkfetch` dates a
history with epoch millis, JIRA_TS parses only ISO-8601, so every row was NULL
and every silver fact built on `changed_at` was empty with it.
"""

import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
PIPELINES = os.path.join(HERE, "..", "src", "jira_lakehouse", "pipelines")
MODULE = os.path.join(PIPELINES, "bronze", "20_issue_children.py")


def _install_stubs() -> None:
    """Enough of the pipeline runtime to execute the module top to bottom."""
    pipelines = types.ModuleType("pyspark.pipelines")
    pipelines.materialized_view = lambda **kwargs: (lambda fn: fn)
    pipelines.temporary_view = lambda **kwargs: (lambda fn: fn)
    pipelines.create_streaming_table = lambda **kwargs: None
    pipelines.create_auto_cdc_flow = lambda **kwargs: None

    functions = types.ModuleType("pyspark.sql.functions")
    for name in ("col", "expr", "struct", "max"):
        setattr(functions, name, lambda *a, **k: None)

    sql = types.ModuleType("pyspark.sql")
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
    def get(self, key, default=None):
        if default is None:
            raise KeyError(f"pipeline configuration {key!r} is not set")
        return default


sys.path.insert(0, "src")
_install_stubs()

namespace = {
    "__name__": "issue_children",
    "spark": types.SimpleNamespace(conf=_Conf()),
}
with open(MODULE, encoding="utf-8") as fh:
    exec(compile(fh.read(), MODULE, "exec"), namespace)  # noqa: S102

CHILDREN = namespace["CHILDREN"]
TAIL = namespace["COMMON_TAIL"]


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


for entity, spec in CHILDREN.items():
    cols = spec["cols"]
    assert cols[-len(TAIL):] == TAIL, f"{entity}: projection must end with COMMON_TAIL"
    aliases = []
    for col in cols[: -len(TAIL)]:
        assert balanced(col), f"{entity}: unbalanced parens in {col!r}"
        _, sep, alias = col.rpartition(" AS ")
        assert sep, f"{entity}: no explicit alias in {col!r}"
        aliases.append(alias.strip())
    dupes = sorted({a for a in aliases if aliases.count(a) > 1})
    assert not dupes, f"{entity}: duplicate output column {dupes}"
    for by in spec["cluster_by"]:
        assert by in aliases, f"{entity}: clusters by {by}, which it does not select"

print("all", len(CHILDREN), "child projections: balanced, aliased, unique, clusterable")


# --- timestamps parse the shape their endpoint actually sends -------------


def projection(entity: str, alias: str) -> str:
    for col in CHILDREN[entity]["cols"]:
        if col.rpartition(" AS ")[2].strip() == alias:
            return col
    raise AssertionError(f"{entity} has no column {alias}")


changed_at = projection("issue_changelog", "changed_at")
# `/changelog/bulkfetch` returns `"created": 1785828935909`, a number. Parsing it
# as ISO-8601 is not a near miss - it is NULL on every row in the table.
assert "'bigint'" in changed_at and "timestamp_millis" in changed_at, (
    "issue_changelog.changed_at must read `created` as epoch millis: the bulkfetch "
    "endpoint sends a number, and an ISO-8601 parse of it is NULL for every row"
)
# ...and still accept ISO, so the per-issue changelog endpoint stays a drop-in.
assert namespace["JIRA_TS"] in changed_at, "changed_at dropped its ISO-8601 fallback"

# The rest come off the search response, which is consistently ISO-8601 with a
# `+0800`-style offset. This is here so a blanket "make everything epoch-aware"
# edit has to be deliberate.
for entity, alias in [
    ("issue_comments", "created_at"),
    ("issue_comments", "updated_at"),
]:
    col = projection(entity, alias)
    assert namespace["JIRA_TS"] in col, f"{entity}.{alias} no longer parses Jira's ISO format"
    assert "timestamp_millis" not in col, f"{entity}.{alias} is not an epoch field"

for col in namespace["WORKLOG_COLS"]:
    # Aliased columns only: the audit tail (`_extracted_at`) is passed through.
    head, sep, alias = col.rpartition(" AS ")
    if sep and alias.strip().endswith("_at"):
        assert namespace["JIRA_TS"] in col, f"worklog {col!r} no longer parses Jira's ISO format"

print("timestamps: changelog reads epoch millis, everything else reads ISO-8601")
