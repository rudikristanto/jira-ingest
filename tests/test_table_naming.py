"""Table naming across the whole pipeline, with no Spark.

Every transformation module - bronze and silver - is executed against a stubbed
`spark` and `pyspark.pipelines`, and every dataset name and cross-table read is
recorded. That is the only way to catch the failure this feature can actually
cause: a rename that lands on the table definitions but not on the *reads*
between them, so `25_issue_children` semi-joins a table that no longer exists
under that name and every child table silently comes back empty.

Silver makes that check matter more, not less. It is where every dataset anybody
queries now lives, it reads bronze in a dozen places and it reads *itself* in a
dozen more - every fact joins `silver_issue_current` for its spine,
`silver_issue_change` reads `silver_field_mapping`, and the changelog replay joins
two dimension views - so a rename that misses one read produces a table full of
NULLs rather than an error.
"""

import os
import sys
import types

sys.path.insert(0, "src")

from jira_lakehouse.naming import (
    BRONZE_PREFIX_DEFAULT,
    BRONZE_PREFIX_KEY,
    BRONZE_SUFFIX_KEY,
    SILVER_PREFIX_DEFAULT,
    SILVER_PREFIX_KEY,
    SILVER_SUFFIX_KEY,
    compose,
)
from jira_lakehouse.silver.schema import SILVER_FACTS, dimension_entities
from jira_lakehouse.specs import ALL_ENTITIES

HERE = os.path.dirname(os.path.abspath(__file__))
PIPELINES = os.path.join(HERE, "..", "src", "jira_lakehouse", "pipelines")
LAYER_DIRS = ("bronze", "silver")

# Bronze is exactly the landing tables now - one per entity the extractor pulls,
# and nothing else. Silver is everything else: the facts, the children, the audit
# log, and one dimension view per reference entity.
SILVER = [*SILVER_FACTS, *dimension_entities()]

# Views, not tables in the schema, so they must never be renamed. One per AUTO
# CDC flow: `issue_changes` and `issue_states` are two streams over the same
# bronze table, feeding the SCD1 and SCD2 issue tables respectively.
TEMP_VIEWS = ["issue_changes", "issue_states", "worklog_changes"]


class _Any:
    """Stands in for a DataFrame or Column: every call and attribute is itself."""

    def __call__(self, *args, **kwargs):
        return self

    def __getattr__(self, name):
        return self


class _Recorder:
    def __init__(self):
        self.tables = []  # names published into the schema
        self.views = []  # temporary views
        self.reads = []  # spark.read/readStream .table() targets
        self.flows = []  # (target, source) of each AUTO CDC flow
        self.expectations = {}  # dataset -> the expect_all dict it was given
        self.bodies = []  # the decorated functions, called once loading is done


def _install_stubs(rec: _Recorder) -> None:
    pipelines = types.ModuleType("pyspark.pipelines")

    def _decorator(sink, **kwargs):
        sink.append(kwargs.get("name"))

        def decorate(fn):
            rec.bodies.append(fn)
            return fn

        return decorate

    def _streaming_table(**kwargs):
        rec.tables.append(kwargs["name"])

    def _expect(name, condition):
        rec.expectations[name] = condition
        return lambda fn: fn

    pipelines.table = lambda **kw: _decorator(rec.tables, **kw)
    pipelines.materialized_view = lambda **kw: _decorator(rec.tables, **kw)
    pipelines.temporary_view = lambda **kw: _decorator(rec.views, **kw)
    pipelines.expect = _expect
    pipelines.expect_or_drop = lambda *a, **k: (lambda fn: fn)
    pipelines.expect_or_fail = lambda *a, **k: (lambda fn: fn)
    pipelines.create_streaming_table = _streaming_table
    pipelines.create_auto_cdc_flow = lambda **kw: rec.flows.append((kw["target"], kw["source"]))

    # The silver modules reach for a good deal more of the functions namespace
    # than bronze does, and the point of this stub is the *names* rather than the
    # semantics, so anything at all resolves to the do-nothing sentinel.
    functions = types.ModuleType("pyspark.sql.functions")
    functions.__getattr__ = lambda name: _Any()

    sql = types.ModuleType("pyspark.sql")
    sql.functions = functions
    sql.Window = _Any()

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


def _reader(rec: _Recorder):
    """Stub for spark.read / spark.readStream: records .table() targets."""

    def table(name):
        rec.reads.append(name)
        return _Any()

    reader = _Any()
    reader.table = table
    return reader


def _modules():
    """Every transformation module, layer by layer, in file order."""
    for layer in LAYER_DIRS:
        directory = os.path.join(PIPELINES, layer)
        for name in sorted(os.listdir(directory)):
            if name.endswith(".py"):
                yield os.path.abspath(os.path.join(directory, name))


def load(notebook=False, **conf):
    """Execute every transformation module, then run every flow body.

    The reads that matter - the cascade-delete semi-join, the worklog lookup,
    every silver join - are inside the decorated functions, so module-level
    execution alone never reaches them. Calling the bodies is the whole point of
    this stub.

    No `jira.field_map_path` is set, which is deliberate: the silver modules then
    fall back to resolving `conf/<env>.yml` relative to their own file, and this
    run exercises that fallback against the real mapping in the repository.

    `notebook=True` executes the modules the way the pipeline does - as notebooks,
    with no `__file__` in the namespace - so a module that reaches for `__file__`
    at import time fails here rather than on a deploy.
    """
    rec = _Recorder()
    _install_stubs(rec)
    settings = {"jira.landing_root": "/Volumes/main/bronze/jira_raw", **conf}
    spark = types.SimpleNamespace(conf=_Conf(settings))
    spark.read = _reader(rec)
    spark.readStream = _reader(rec)
    spark.createDataFrame = lambda *a, **k: _Any()

    for path in _modules():
        namespace = {
            "__name__": os.path.basename(path)[:-3],
            "spark": spark,
        }
        if not notebook:
            namespace["__file__"] = path
        with open(path, encoding="utf-8") as fh:
            exec(compile(fh.read(), path, "exec"), namespace)  # noqa: S102

    for body in rec.bodies:
        body()  # every one binds its entity as a default argument
    return rec


def expected(bronze, silver):
    """Every dataset the two layers publish, under one configuration."""
    return sorted(
        [compose(bronze[0], entity, bronze[1]) for entity in ALL_ENTITIES]
        + [compose(silver[0], entity, silver[1]) for entity in SILVER]
    )


# --- the composition rule itself ------------------------------------------
assert compose("", "issues", "") == "issues"
assert compose(None, "issues", None) == "issues"
assert compose("bronze", "issues", "") == "bronze_issues"
assert compose("", "issues", "v2") == "issues_v2"
assert compose("bronze", "issues", "v2") == "bronze_issues_v2"
# Stray separators and whitespace come from whoever edited databricks.yml;
# `bronze` and `bronze_` must not produce different tables.
assert compose("bronze_", "issues", "_v2") == "bronze_issues_v2"
assert compose("  bronze  ", "issues", "  ") == "bronze_issues"
# `bronze_issues` and `silver_issue_current` are just default prefixes applied by
# the same rule as everything else - there is no special-cased infix.
assert compose(BRONZE_PREFIX_DEFAULT, "issues", "") == "bronze_issues"
assert compose(SILVER_PREFIX_DEFAULT, "issue_current", "") == "silver_issue_current"
assert compose("landing", "issues", "") == "landing_issues"
try:
    compose("", "", "")
except ValueError:
    pass
else:
    raise AssertionError("empty table name should raise")
print("compose OK")

# --- the defaults must reproduce the published names ----------------------
# Bronze prefix `bronze`, silver prefix `silver`. Anything else here is a silent
# rename on somebody's next deploy.
rec = load()
assert sorted(rec.tables) == expected((BRONZE_PREFIX_DEFAULT, ""), (SILVER_PREFIX_DEFAULT, "")), (
    "the default names moved"
)
assert sorted(rec.views) == sorted(TEMP_VIEWS)
print(
    "default naming:",
    len(ALL_ENTITIES), "bronze +", len(SILVER), "silver, unchanged",
)

# There is no third namespace left. Nothing may be published under a bare entity
# name, which is what the curated layer used to do and what a module that forgot
# its namer would do now.
bare = sorted(set(rec.tables) & set(ALL_ENTITIES))
assert not bare, f"published without a prefix, so nothing owns these names: {bare}"

# Silver publishes all three issue flavours, the children, the audit log and
# every dimension, under the prefix.
for name in ("silver_issue_current", "silver_issue_scd2", "silver_issue_scd2_changelog",
             "silver_issue_change", "silver_issue_link", "silver_issue_worklog",
             "silver_issue_comment", "silver_issue_watcher", "silver_issue_field_value",
             "silver_audit_records", "silver_field_mapping", "silver_field_mapping_error",
             "silver_projects", "silver_sprints"):
    assert name in rec.tables, f"{name} is not published"

# And bronze publishes the landing tables and nothing else.
assert sorted(rec.tables).count("bronze_issues") == 1
for name in ("bronze_issues", "bronze_issue_changelog", "bronze_audit_records",
             "bronze_projects"):
    assert name in rec.tables, f"{name} is not landed"
assert "bronze_issue_current" not in rec.tables, "a silver dataset was named into bronze"

# --- the expectations on the AUTO CDC source must exempt tombstones -------
# `issue_changes` streams tombstones as well as payloads, and a tombstone has no
# payload and therefore no issue_key by construction. An unguarded check there
# logs a data-quality violation for every correctly applied delete, which is the
# kind of noise that gets an expectation deleted rather than fixed.
for name in ("issue_key_resolves", "project_key_resolves"):
    condition = rec.expectations.get(name)
    assert condition, f"{name} is no longer declared"
    assert "_op = 'D' OR" in condition, (
        f"{name} does not exempt tombstones ({condition!r}) - it would fire on "
        "every delete"
    )

# --- the two knobs move their own layer, and only their own ---------------
# This is the property the separate pairs exist for: namespacing what people
# query must not drag the streaming layer - and its Auto Loader checkpoints -
# along with it.
CONFIGS = [
    # (config, bronze prefix/suffix, silver prefix/suffix)
    ({BRONZE_PREFIX_KEY: "landing"}, ("landing", ""), (SILVER_PREFIX_DEFAULT, "")),
    ({BRONZE_SUFFIX_KEY: "hist"}, (BRONZE_PREFIX_DEFAULT, "hist"), (SILVER_PREFIX_DEFAULT, "")),
    ({SILVER_PREFIX_KEY: "slv"}, (BRONZE_PREFIX_DEFAULT, ""), ("slv", "")),
    ({SILVER_SUFFIX_KEY: "v2"}, (BRONZE_PREFIX_DEFAULT, ""), (SILVER_PREFIX_DEFAULT, "v2")),
    # Clearing *one* prefix is allowed: the other layer is still carrying one, so
    # the 23 shared entity names still resolve to two distinct tables. Both
    # directions, because both are things somebody might reasonably want.
    ({BRONZE_PREFIX_KEY: ""}, ("", ""), (SILVER_PREFIX_DEFAULT, "")),
    ({SILVER_PREFIX_KEY: ""}, (BRONZE_PREFIX_DEFAULT, ""), ("", "")),
    # Both at once, with different values: the case that catches a module
    # reaching for the wrong namer.
    (
        {
            BRONZE_PREFIX_KEY: "landing",
            BRONZE_SUFFIX_KEY: "hist",
            SILVER_PREFIX_KEY: "slv",
            SILVER_SUFFIX_KEY: "v3",
        },
        ("landing", "hist"), ("slv", "v3"),
    ),
    # Stray separators come from whoever edited databricks.yml.
    (
        {BRONZE_PREFIX_KEY: "landing_", BRONZE_SUFFIX_KEY: "_hist", SILVER_PREFIX_KEY: "_slv_"},
        ("landing", "hist"), ("slv", ""),
    ),
]

for conf, bronze_pair, silver_pair in CONFIGS:
    rec = load(**conf)
    assert sorted(rec.tables) == expected(bronze_pair, silver_pair), (
        f"{conf}: published names are wrong"
    )

    # Temporary views are not tables in the schema.
    assert sorted(rec.views) == sorted(TEMP_VIEWS), f"{conf}: a temp view was renamed"

    # And every read resolves to something this pipeline defines. This is the
    # check that matters: a rename applied to the definitions but not to the
    # reads builds perfectly cleanly and returns empty tables.
    published = set(rec.tables)
    dangling = sorted({r for r in rec.reads if r not in published})
    assert not dangling, f"{conf}: reads a table nobody defines: {dangling}"

    # AUTO CDC: the target follows the rename, the source is a view and must not.
    for target, source in rec.flows:
        assert target in published, f"{conf}: AUTO CDC target {target} is undefined"
        assert source in TEMP_VIEWS, f"{conf}: AUTO CDC source {source} was renamed"

print("both knobs move their own layer only, across", len(CONFIGS), "configurations")

# --- independence, stated directly ----------------------------------------
bronze_only = load(**{BRONZE_PREFIX_KEY: "landing"})
assert "landing_issues" in bronze_only.tables, "the bronze prefix is not just a prefix"
assert "landing_issues" in bronze_only.reads, "silver did not follow the bronze rename"
assert "silver_issue_current" in bronze_only.tables, "a bronze rename moved silver"

silver_only = load(**{SILVER_PREFIX_KEY: "slv"})
assert "bronze_issues" in silver_only.tables, "a silver rename moved the landing layer"
assert "slv_issue_current" in silver_only.tables
assert "slv_issue_current" in silver_only.reads, "a silver fact did not follow the rename"
print("bronze and silver knobs are independent")

# --- both at once: every read lands in the right namespace ----------------
rec = load(
    **{
        BRONZE_PREFIX_KEY: "landing",
        BRONZE_SUFFIX_KEY: "hist",
        SILVER_PREFIX_KEY: "slv",
        SILVER_SUFFIX_KEY: "v3",
    }
)
# Silver reads bronze for the payloads...
assert "landing_issues_hist" in rec.reads, "the issue stream did not follow"
assert "landing_issue_changelog_hist" in rec.reads, "the changelog reads did not follow"
assert "landing_projects_hist" in rec.reads, "a dimension read did not follow"
assert "landing_audit_records_hist" in rec.reads, "the audit read did not follow"
# ...and itself for the spine, the mapping and the changelog's dimension joins.
assert "slv_issue_current_v3" in rec.reads, "a silver fact did not follow the silver rename"
assert "slv_field_mapping_v3" in rec.reads, "issue_change did not read the silver mapping"
assert "slv_status_v3" in rec.reads, "the changelog replay's dimension join did not follow"
assert "slv_issue_worklog_scd_v3" in rec.reads, "the worklog read did not follow"
print("reads under both renames:", len(set(rec.reads)), "distinct tables, none dangling")

# --- the cascade reads the spine, in every child dataset ------------------
# The semi-join that gives cascade deletes is invisible in the published schema,
# so this is the only place it is checked. `silver_issue_current` must be read by
# the children and by every fact that carries an issue spine.
current = compose(SILVER_PREFIX_DEFAULT, "issue_current", "")
assert load().reads.count(current) >= 6, (
    "the issue spine is read fewer times than there are datasets that need it - "
    "a child projection or a fact has lost its cascade"
)
print("every child dataset reads the issue spine")

# --- the collisions the shared schema makes possible ----------------------
# Both layers live in one schema and share 23 entity names: silver's dimension
# views reuse all 22 reference names, and both layers carry an `audit_records`.
# That overlap is real rather than assumed, so check it here - if it ever emptied
# out, every case below would stop testing anything and still pass.
SHARED = sorted(set(ALL_ENTITIES) & set(SILVER))
assert "audit_records" in SHARED and len(SHARED) == 23, (
    f"the two layers share {len(SHARED)} entity names, not 23: {SHARED}"
)

# Equal pairs mean duplicate datasets, and the pipeline must refuse that rather
# than fail later on a name nobody chose.
for conf in [
    {BRONZE_PREFIX_KEY: "", SILVER_PREFIX_KEY: ""},  # the accident: clear both
    {SILVER_PREFIX_KEY: BRONZE_PREFIX_DEFAULT},  # silver on top of the landing layer
    {BRONZE_PREFIX_KEY: "x", SILVER_PREFIX_KEY: "x"},
    {BRONZE_PREFIX_KEY: "x_", SILVER_PREFIX_KEY: "x"},  # after trimming
    {
        BRONZE_PREFIX_KEY: "x",
        BRONZE_SUFFIX_KEY: "y",
        SILVER_PREFIX_KEY: "x",
        SILVER_SUFFIX_KEY: "y",
    },
]:
    try:
        load(**conf)
    except ValueError as exc:
        assert "same names" in str(exc), f"{conf}: unhelpful message {exc}"
    else:
        raise AssertionError(f"{conf}: colliding namespaces should raise")
print("colliding namespaces are refused, with the setting named")

# --- the way the pipeline actually loads these modules --------------------
# A declarative pipeline runs its source files as notebooks, and a notebook has
# no `__file__`. Every module must import cleanly without one, resolving the
# mapping through `jira.field_map_path` - which is what the bundle sets.
CONF_DIR = os.path.join(HERE, "..", "conf")
as_notebooks = load(notebook=True, **{"jira.field_map_path": CONF_DIR})
assert sorted(as_notebooks.tables) == expected(
    (BRONZE_PREFIX_DEFAULT, ""), (SILVER_PREFIX_DEFAULT, "")
), "notebook-loaded modules publish different names"
print("every module imports with no `__file__`, as the pipeline loads them")
