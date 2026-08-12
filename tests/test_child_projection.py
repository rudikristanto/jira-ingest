"""Checks on the per-issue projections, with no Spark.

The issue family's columns are split across two silver modules - the three plain
child collections in `25_issue_children.py`, the changelog and the worklogs in
`20_issue_facts.py` - and both need a live `spark` and a `pyspark.pipelines` at
import time, so both are stubbed and the files are executed for real.

Whether a VARIANT path matches Jira's payload is not something this can settle -
only a query against `bronze_*` can, see docs/local-dev.md. What it can settle is
that a timestamp column parses the *shape* its endpoint actually sends. That is
worth pinning because getting it wrong is invisible: a mis-parsed timestamp is
NULL, and a NULL date reads as "this never happened" rather than as an error.
`changed_at` shipped that way once - `/changelog/bulkfetch` dates a history with
epoch millis, JIRA_TS parses only ISO-8601, so every row was NULL and every silver
fact built on `changed_at` was empty with it.
"""

import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
SILVER = os.path.join(HERE, "..", "src", "jira_lakehouse", "pipelines", "silver")
CHILDREN_MODULE = os.path.join(SILVER, "25_issue_children.py")
FACTS_MODULE = os.path.join(SILVER, "20_issue_facts.py")


def _install_stubs() -> None:
    """Enough of the pipeline runtime to execute the modules top to bottom."""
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


def load(path):
    namespace = {
        "__name__": os.path.basename(path)[:-3],
        "spark": types.SimpleNamespace(conf=_Conf()),
    }
    with open(path, encoding="utf-8") as fh:
        exec(compile(fh.read(), path, "exec"), namespace)  # noqa: S102
    return namespace


children = load(CHILDREN_MODULE)
facts = load(FACTS_MODULE)

CHILDREN = children["CHILDREN"]
TAIL = children["COMMON_TAIL"]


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


def aliases_of(cols, tail):
    out = []
    for col in cols[: len(cols) - len(tail)]:
        assert balanced(col), f"unbalanced parens in {col!r}"
        _, sep, alias = col.rpartition(" AS ")
        assert sep, f"no explicit alias in {col!r}"
        out.append(alias.strip())
    return out


for entity, spec in CHILDREN.items():
    cols = spec["cols"]
    assert cols[-len(TAIL):] == TAIL, f"{entity}: projection must end with COMMON_TAIL"
    aliases = aliases_of(cols, TAIL)
    dupes = sorted({a for a in aliases if aliases.count(a) > 1})
    assert not dupes, f"{entity}: duplicate output column {dupes}"
    for by in spec["cluster_by"]:
        assert by in aliases, f"{entity}: clusters by {by}, which it does not select"
    # The snapshot rule keys on `_parent_key`, so a child that does not carry the
    # issue it belongs to cannot be joined back to anything.
    assert "issue_id" in aliases, f"{entity}: does not publish issue_id"

print("all", len(CHILDREN), "child projections: balanced, aliased, unique, clusterable")

# Every child reads a bronze entity the extractor actually produces, and the two
# names differ on purpose - `issue_comment` over `issue_comments` - which is
# exactly the kind of pair that rots silently.
sys.path.insert(0, os.path.join(HERE, "..", "src"))
from jira_lakehouse.specs import INCREMENTAL_ENTITIES  # noqa: E402

for entity, spec in CHILDREN.items():
    assert spec["source"] in INCREMENTAL_ENTITIES, (
        f"{entity} reads {spec['source']!r}, which the extractor does not land"
    )
print("every child reads a landed entity:",
      ", ".join(f"{s['source']} -> {e}" for e, s in CHILDREN.items()))


# --- timestamps parse the shape their endpoint actually sends -------------


def projection(cols, alias: str) -> str:
    for col in cols:
        if col.rpartition(" AS ")[2].strip() == alias:
            return col
    raise AssertionError(f"no column {alias}")


changed_at = projection(facts["CHANGELOG_COLS"], "changed_at")
# `/changelog/bulkfetch` returns `"created": 1785828935909`, a number. Parsing it
# as ISO-8601 is not a near miss - it is NULL on every row in the table.
assert "'bigint'" in changed_at and "timestamp_millis" in changed_at, (
    "the changelog's changed_at must read `created` as epoch millis: the bulkfetch "
    "endpoint sends a number, and an ISO-8601 parse of it is NULL for every row"
)
# ...and still accept ISO, so the per-issue changelog endpoint stays a drop-in.
assert children["JIRA_TS"] in changed_at, "changed_at dropped its ISO-8601 fallback"

# The rest come off the search response, which is consistently ISO-8601 with a
# `+0800`-style offset. This is here so a blanket "make everything epoch-aware"
# edit has to be deliberate.
import jira_lakehouse.silver.schema as S  # noqa: E402

for alias in ("created_at", "updated_at"):
    col = projection(CHILDREN[S.ISSUE_COMMENT]["cols"], alias)
    assert children["JIRA_TS"] in col, f"comment {alias} no longer parses Jira's ISO format"
    assert "timestamp_millis" not in col, f"comment {alias} is not an epoch field"

for col in facts["WORKLOG_COLS"]:
    # Aliased columns only: the audit tail (`_extracted_at`) is passed through.
    head, sep, alias = col.rpartition(" AS ")
    if sep and alias.strip().endswith("_at"):
        assert children["JIRA_TS"] in col, f"worklog {col!r} no longer parses Jira's ISO format"

print("timestamps: changelog reads epoch millis, everything else reads ISO-8601")


# --- the worklog CDC source carries what the flow needs -------------------
# `_op` decides a delete and `(_seq, _row_seq)` sequences the merge. Any of the
# three missing from the view is not an error - it is a flow that silently stops
# applying deletes, or applies them in the wrong order.
worklog_aliases = {c.rpartition(" AS ")[2].strip() for c in facts["WORKLOG_COLS"]}
assert {"_op", "_seq", "_row_seq", "worklog_id"} <= worklog_aliases, (
    "the worklog CDC source must carry the key, the operation and both sequence "
    f"columns; it has {sorted(worklog_aliases)}"
)
print("worklog CDC source carries key, operation and sequence")


# --- nothing published at child grain drops the escape hatch --------------
# `payload` and the extraction stamps are on every silver dataset by policy:
# `payload` is what you read when a column is NULL and you need to know whether
# Jira sent anything at all, and the stamps are what trace a row back to the run
# that produced it. They are easy to lose in a reshape - a projection is written
# for the columns somebody wanted and the tail is forgotten - and nothing about
# the result looks wrong until you need them. Silver is the only layer that
# publishes these entities now, so a drop here is not recoverable elsewhere.
TRACEABLE = {"payload", "_seq", "_extracted_at", "_run_id"}

for label, cols in [
    ("issue_comment/watcher/field_value", None),
    ("silver_issue_change", facts["CHANGELOG_COLS"]),
    ("silver_issue_link", facts["LINK_COLS"]),
    ("silver_issue_worklog", facts["WORKLOG_COLS"]),
]:
    if cols is None:
        for entity, spec in CHILDREN.items():
            got = {c.rpartition(" AS ")[2].strip() for c in spec["cols"]}
            assert TRACEABLE <= got, f"{entity} drops {sorted(TRACEABLE - got)}"
        continue
    got = {c.rpartition(" AS ")[2].strip() for c in cols}
    assert TRACEABLE <= got, f"{label} drops {sorted(TRACEABLE - got)}"

print("every per-issue dataset carries `payload` and the extraction stamps")


# --- a second pass may only select what the first one produced ------------
# `silver_issue_change` projects twice: once to classify and type, once to add
# the deltas that read those new columns. A bare name in the second pass that the
# first did not emit is an AnalysisException on deploy and nothing before it. It
# has happened once already, reaching for the four-column `S.AUDIT_COLUMNS` (which
# carries `_row_seq`, for the AUTO CDC entities) where the child tail is three.
source_aliases = {c.rpartition(" AS ")[2].strip() for c in facts["CHANGELOG_COLS"]}
joined_on = {"issue_key", "project_id", "project_key", "issue_type_name", "canonical_name"}
available = source_aliases | joined_on

for label, cols in [("CHANGE_COLS", facts["CHANGE_COLS"]), ("CHANGE_TAIL", facts["CHANGE_TAIL"])]:
    bare = [c for c in cols if " AS " not in c and "(" not in c]
    unknown = sorted(c for c in bare if c not in available)
    assert not unknown, (
        f"{label} selects {unknown}, which the projection feeding it does not "
        f"produce. Available: {sorted(available)}"
    )

final = (
    [c.rpartition(" AS ")[2].strip() for c in facts["CHANGE_COLS"]]
    + [c.rpartition(" AS ")[2].strip() for c in facts["CHANGE_DELTAS"]]
    + list(facts["CHANGE_TAIL"])
)
dupes = sorted({c for c in final if final.count(c) > 1})
assert not dupes, f"silver_issue_change publishes {dupes} twice"
assert final[-len(TRACEABLE):] == ["payload", "_seq", "_extracted_at", "_run_id"], (
    f"silver_issue_change does not end with payload + the stamps: {final[-4:]}"
)
print(f"silver_issue_change: {len(final)} columns, every reference resolves, tail last")
