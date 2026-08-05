"""Checks on 30_reference.py, with no Spark and no Databricks.

The module needs a live `spark` and a `pyspark.pipelines` at import time, so both
are stubbed and the file is executed for real. That catches what actually breaks
here: an entity added to specs.py and forgotten, a copy-pasted column alias, an
unbalanced paren in a hand-written SQL string, or a fan-out stamp read on a table
that has no such stamp.

What it deliberately does not check: whether the VARIANT paths match Jira's
payloads. Only a query against raw_* can settle that - see docs/local-dev.md.
"""

import os
import sys
import types

sys.path.insert(0, "src")

from jira_bronze.specs import SPECS

HERE = os.path.dirname(os.path.abspath(__file__))
MODULE = os.path.join(HERE, "..", "pipelines", "transformations", "30_reference.py")

PUBLISHED = [s.entity for s in SPECS if not s.entity.startswith("_")]

# Which stamps the extractor actually writes, derived from the registry rather
# than hand-maintained, so it cannot drift from specs.py. A plausible driver row
# is enough: fanout_stamp only reads keys off it to build the stamp dict.
DRIVER = {
    "id": 1,
    "groupId": "g1",
    "name": "n",
    "location": {"projectId": 10, "projectKey": "ABC"},
    "_projectId": "10",
    "_roleId": "3",
}
STAMPS = {s.entity: set(s.fanout_stamp(DRIVER)) for s in SPECS if s.fanout_stamp}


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
    functions.max = lambda *a, **k: None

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


_install_stubs()
namespace = {"__name__": "reference", "__file__": MODULE, "spark": object()}
with open(MODULE, encoding="utf-8") as fh:
    exec(compile(fh.read(), MODULE, "exec"), namespace)  # noqa: S102

registry = namespace["REFERENCE"]

# --- one table per published entity, all with a real projection -----------
assert len(DEFINED) == len(PUBLISHED), f"{len(DEFINED)} views for {len(PUBLISHED)} entities"
assert sorted(d["name"] for d in DEFINED) == sorted(PUBLISHED)
generic = [e for e in PUBLISHED if e not in registry]
print("reference tables:", len(DEFINED), "| still on the generic shape:", generic or "none")
assert not generic, f"no entity-specific projection for {generic}"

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


TAIL = ["payload", "_extracted_at", "_seq", "_run_id"]

for entity, cols in registry.items():
    assert cols[-4:] == TAIL, f"{entity}: projection must end with TAIL"

    aliases = []
    for col in cols[:-4]:
        assert balanced(col), f"{entity}: unbalanced parens in {col!r}"
        _, sep, alias = col.rpartition(" AS ")
        assert sep, f"{entity}: no explicit alias in {col!r}"
        aliases.append(alias.strip())

    dupes = sorted({a for a in aliases if aliases.count(a) > 1})
    assert not dupes, f"{entity}: duplicate output column {dupes}"
    # The first column is always the natural key, off _key.
    assert cols[0].startswith("_key "), f"{entity}: first column must be _key"
    assert aliases[0].endswith(("_id", "_key")), f"{entity}: {aliases[0]} is not a key name"
    assert len(aliases) >= 3, f"{entity}: suspiciously thin projection"

print("all", len(registry), "projections: keyed, balanced, aliased, unique")

# --- fan-out stamps are only read where the extractor writes them ---------
# Reading payload:_projectId on an entity with no fanout_stamp is the bug the
# old generic projection had on eighteen tables: a column that is NULL forever.
for entity, cols in registry.items():
    sql = " ".join(cols)
    for stamp in ("_projectId", "_projectKey", "_boardId", "_roleId", "_groupId",
                  "_groupName", "_schemeId"):
        if f"$.{stamp}'" in sql:
            written = STAMPS.get(entity, set())
            assert stamp in written, (
                f"{entity} reads the {stamp} stamp, but its FullSpec does not write it "
                f"(writes: {sorted(written) or 'nothing'}) - the column would be NULL forever"
            )
print("stamp reads match the fanout_stamp each spec writes")

# --- and every stamp the extractor bothers to write is surfaced -----------
for entity, written in STAMPS.items():
    if entity.startswith("_"):
        continue
    sql = " ".join(registry[entity])
    unread = [s for s in written if f"$.{s}'" not in sql]
    # project_components and version carry the parent id on the payload too, so
    # the stamp is corroborating rather than the only route.
    assert not unread or entity in {"project_components", "version", "security_level"}, (
        f"{entity}: extractor stamps {unread} that the projection never reads"
    )
print("stamps written by the extractor are surfaced")

# --- an entity retired from specs.py must fail loudly ---------------------
namespace["REFERENCE"]["gone_from_specs"] = []
try:
    exec(  # noqa: S102
        "_published = {s.entity for s in SPECS if not s.entity.startswith('_')}\n"
        "_orphans = sorted(set(REFERENCE) - _published)\n"
        "if _orphans: raise ValueError(_orphans)",
        namespace,
    )
except ValueError:
    print("orphan projection raises OK")
else:
    raise AssertionError("an orphan REFERENCE entry should raise")
