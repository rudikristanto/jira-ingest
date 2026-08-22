"""Checks on the per-issue projections, with no Spark.

`20_issue_children.py` needs a live `spark` and a `pyspark.pipelines` at import
time, so both are stubbed and the file is executed for real.

Whether a VARIANT path matches Jira's payload is not something this can settle -
only a query against `bronze_*` can, see docs/local-dev.md. What it can settle is
that every projection is well-formed, that it reads a bronze entity the extractor
actually lands, and that nothing published at child grain has dropped its way back
to what Jira sent.
"""

import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
SILVER = os.path.join(HERE, "..", "src", "jira_lakehouse", "pipelines", "silver")
CHILDREN_MODULE = os.path.join(SILVER, "20_issue_children.py")


#: `dataset name -> the kwargs its decorator was given`. Filled in as the module
#: executes, so `cluster_by` can be checked against what the dataset publishes.
DECLARED: dict = {}


class _Frame:
    """A DataFrame that remembers the last projection asked of it.

    Enough to run a dataset body for real. Every operation that reshapes nothing
    - `where`, `join`, `drop` - returns the same frame; `selectExpr` returns a
    new one carrying the column list it was given. A body `return`s its final
    frame, so `.columns` on the result is the projection the table is published
    with, which is the thing worth checking and the thing a constant defined at
    module level cannot tell you.
    """

    def __init__(self, columns=None):
        self.columns = list(columns) if columns is not None else []

    def selectExpr(self, *columns):  # Spark's spelling, not this repo's
        return _Frame(columns)

    def where(self, *_a, **_k):
        return self

    def join(self, *_a, **_k):
        return self

    def drop(self, *_a, **_k):
        return self


def _install_stubs() -> None:
    """Enough of the pipeline runtime to execute the module top to bottom."""
    pipelines = types.ModuleType("pyspark.pipelines")

    def _record(**kwargs):
        DECLARED[kwargs.get("name")] = kwargs
        return lambda fn: fn

    pipelines.materialized_view = _record
    pipelines.temporary_view = _record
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
    reader = types.SimpleNamespace(table=lambda _name: _Frame())
    spark = types.SimpleNamespace(conf=_Conf(), read=reader, readStream=reader)
    namespace = {
        "__name__": os.path.basename(path)[:-3],
        "spark": spark,
    }
    with open(path, encoding="utf-8") as fh:
        exec(compile(fh.read(), path, "exec"), namespace)  # noqa: S102
    return namespace


children = load(CHILDREN_MODULE)

TAIL = children["CHILD_TAIL"]

#: `silver dataset -> (the bronze entity it reads, its projection)`. The two names
#: differ on purpose - `issue_link` over `issue_links` - because the bronze table
#: is named for the Jira entity the extractor pulls and the silver one for the row
#: it publishes, which is exactly the kind of pair that rots silently.
PROJECTIONS = {
    "issue_link": ("issue_links", children["LINK_COLS"]),
    "issue_watcher": ("issue_watchers", children["WATCHER_COLS"]),
}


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


for entity, (_source, cols) in PROJECTIONS.items():
    assert cols[-len(TAIL):] == TAIL, f"{entity}: projection must end with CHILD_TAIL"
    aliases = aliases_of(cols, TAIL)
    dupes = sorted({a for a in aliases if aliases.count(a) > 1})
    assert not dupes, f"{entity}: duplicate output column {dupes}"
    # The snapshot rule keys on `_parent_key`, so a child that does not carry the
    # issue it belongs to cannot be joined back to anything.
    assert "issue_id" in aliases, f"{entity}: does not publish issue_id"

print("all", len(PROJECTIONS), "child projections: balanced, aliased, unique")

# Every child reads a bronze entity the extractor actually produces.
sys.path.insert(0, os.path.join(HERE, "..", "src"))
from jira_lakehouse.specs import INCREMENTAL_ENTITIES  # noqa: E402

for entity, (source, _cols) in PROJECTIONS.items():
    assert source in INCREMENTAL_ENTITIES, (
        f"{entity} reads {source!r}, which the extractor does not land"
    )
print("every child reads a landed entity:",
      ", ".join(f"{s} -> {e}" for e, (s, _c) in PROJECTIONS.items()))


# --- the published dataset names are the ones silver declares -------------
# The module builds its table names from `schema`, so a constant renamed there
# and not here would go unnoticed until a query came back empty.
import jira_lakehouse.silver.schema as S  # noqa: E402

assert set(PROJECTIONS) == {S.ISSUE_LINK, S.ISSUE_WATCHER}, (
    f"the module publishes {sorted(PROJECTIONS)}, silver declares "
    f"{sorted({S.ISSUE_LINK, S.ISSUE_WATCHER})}"
)
print("published names match the silver schema constants")


# --- nothing published at child grain drops the escape hatch --------------
# `payload` and the extraction stamps are on every silver dataset by policy:
# `payload` is what you read when a column is NULL and you need to know whether
# Jira sent anything at all, and the stamps are what trace a row back to the run
# that produced it. They are easy to lose in a reshape - a projection is written
# for the columns somebody wanted and the tail is forgotten - and nothing about
# the result looks wrong until you need them. Silver is the only layer that
# publishes these entities now, so a drop here is not recoverable elsewhere.
TRACEABLE = {"payload", "_seq", "_extracted_at", "_run_id"}

assert set(TAIL) == TRACEABLE, f"CHILD_TAIL is no longer the traceability tail: {TAIL}"

# Checked against what each dataset *publishes*, not against the constants above.
# `issue_link` reshapes twice - LINK_COLS off bronze, then a second projection
# inside the body after the spine joins - and it is the second one the table gets.
# A check that stopped at LINK_COLS is satisfied by a tail the published table
# does not have, which is exactly the failure this file's header calls out: a
# reshape is where a tail gets forgotten.
PUBLISHED = {
    entity: children[entity]().columns for entity in PROJECTIONS
}

for entity, columns in PUBLISHED.items():
    assert columns, f"{entity}: the body published no projection at all"
    aliases = [c.rpartition(" AS ")[2].strip() or c.strip() for c in columns]
    missing = sorted(TRACEABLE - set(aliases))
    assert not missing, f"silver_{entity} publishes no {missing} - the tail was dropped"
    assert aliases[-len(TAIL):] == list(TAIL), (
        f"silver_{entity} does not end with CHILD_TAIL: {aliases[-len(TAIL):]}"
    )
    dupes = sorted({a for a in aliases if aliases.count(a) > 1})
    assert not dupes, f"silver_{entity}: publishes {dupes} twice"

print("every per-issue dataset publishes `payload` and the extraction stamps:",
      ", ".join(f"{e} ({len(c)} cols)" for e, c in PUBLISHED.items()))

# --- and clusters on columns it actually has ------------------------------
# `cluster_by` names published columns, and a rename that misses one surfaces as
# an AnalysisException on deploy rather than here. `issue_link` is the case worth
# having: it clusters on `project_key`, which arrives through the spine join and
# is in neither LINK_COLS nor bronze.
for entity, columns in PUBLISHED.items():
    aliases = {c.rpartition(" AS ")[2].strip() or c.strip() for c in columns}
    declared = DECLARED[f"silver_{entity}"]
    for column in declared.get("cluster_by") or []:
        assert column in aliases, (
            f"silver_{entity} clusters by {column!r}, which it does not publish. "
            f"It publishes {sorted(aliases)}."
        )
print("every cluster_by column is published by the dataset that clusters on it")

# `_row_seq` is the AUTO CDC tie-breaker and the snapshot children never project
# it, so reaching for the four-column `S.AUDIT_COLUMNS` here would be an
# `AnalysisException` on a column that was never selected. It has happened once.
assert "_row_seq" not in TAIL, "the child tail must not carry the AUTO CDC tie-breaker"
assert "_row_seq" in S.AUDIT_COLUMNS, "AUDIT_COLUMNS no longer carries _row_seq"
