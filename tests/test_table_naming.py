"""Table naming across the whole pipeline, with no Spark.

Every transformation module - bronze and silver - is executed against a stubbed
`spark` and `pyspark.pipelines`, and every dataset name and cross-table read is
recorded. That is the only way to catch the failure this feature can actually
cause: a rename that lands on the table definitions but not on the *reads*
between them, so `20_issue_children` semi-joins a table that no longer exists
under that name and every child table silently comes back empty.

Silver makes that check matter more, not less. It reads bronze in a dozen places
and reads *itself* as well - every fact joins `silver_issue_current` for its
spine, and `silver_issue_change` reads `silver_field_mapping` - so a rename that
misses one read produces a table full of NULLs rather than an error.
"""

import os
import sys
import types

sys.path.insert(0, "src")

from jira_lakehouse.naming import (
    CURATED_PREFIX_KEY,
    CURATED_SUFFIX_KEY,
    RAW_PREFIX_DEFAULT,
    RAW_PREFIX_KEY,
    RAW_SUFFIX_KEY,
    SILVER_PREFIX_DEFAULT,
    SILVER_PREFIX_KEY,
    SILVER_SUFFIX_KEY,
    compose,
)
from jira_lakehouse.silver.schema import SILVER_FACTS, dimension_entities
from jira_lakehouse.specs import ALL_ENTITIES, FULL_REFRESH_ENTITIES

HERE = os.path.dirname(os.path.abspath(__file__))
PIPELINES = os.path.join(HERE, "..", "src", "jira_lakehouse", "pipelines")
LAYER_DIRS = ("bronze", "silver")

CHILDREN = [
    "issue_field_values",
    "issue_comments",
    "issue_links",
    "issue_watchers",
    "issue_changelog",
]
# Everything the curated layer publishes, before any prefix or suffix.
CURATED = [
    "issues",
    "issue_worklogs_scd",
    "issue_worklogs",
    # The audit log: a curated table with no FullSpec behind it, because it is
    # watermarked rather than re-read in full. It is also the only curated table
    # the *extractor* depends on the name of, through the audit sweep's key
    # lookup - see Settings.issues_table.
    "audit_records",
    *CHILDREN,
    *FULL_REFRESH_ENTITIES,
]
# And the silver layer: the facts, plus one dimension view per reference entity.
SILVER = [*SILVER_FACTS, *dimension_entities()]

# Views, not tables in the schema, so they must never be renamed.
TEMP_VIEWS = ["issue_changes", "worklog_changes"]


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
        self.bodies = []  # the decorated functions, called once loading is done


def _install_stubs(rec: _Recorder) -> None:
    pipelines = types.ModuleType("pyspark.pipelines")

    def _decorator(sink, **kwargs):
        sink.append(kwargs.get("name"))

        def decorate(fn):
            rec.bodies.append(fn)
            return fn

        return decorate

    pipelines.table = lambda **kw: _decorator(rec.tables, **kw)
    pipelines.materialized_view = lambda **kw: _decorator(rec.tables, **kw)
    pipelines.temporary_view = lambda **kw: _decorator(rec.views, **kw)
    pipelines.expect = lambda *a, **k: (lambda fn: fn)
    pipelines.expect_or_drop = lambda *a, **k: (lambda fn: fn)
    pipelines.expect_or_fail = lambda *a, **k: (lambda fn: fn)
    pipelines.create_streaming_table = lambda **kw: rec.tables.append(kw["name"])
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


def expected(raw, curated, silver):
    """Every dataset the three layers publish, under one configuration."""
    return sorted(
        [compose(raw[0], entity, raw[1]) for entity in ALL_ENTITIES]
        + [compose(curated[0], entity, curated[1]) for entity in CURATED]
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
# `raw_issues` and `silver_issue_current` are just default prefixes applied by
# the same rule as everything else - there is no special-cased infix.
assert compose(RAW_PREFIX_DEFAULT, "issues", "") == "raw_issues"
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
# Curated empty, raw prefix `raw`, silver prefix `silver`. Anything else here is
# a silent rename on somebody's next deploy.
rec = load()
assert sorted(rec.tables) == expected(
    (RAW_PREFIX_DEFAULT, ""), ("", ""), (SILVER_PREFIX_DEFAULT, "")
), "the default names moved"
assert sorted(rec.views) == sorted(TEMP_VIEWS)
print(
    "default naming:",
    len(ALL_ENTITIES), "raw +", len(CURATED), "curated +", len(SILVER), "silver,",
    "unchanged",
)

# Silver publishes all three issue flavours and every dimension, under the prefix.
for name in ("silver_issue_current", "silver_issue_scd2", "silver_issue_scd2_changelog",
             "silver_issue_change", "silver_field_mapping", "silver_field_mapping_error",
             "silver_projects", "silver_sprints"):
    assert name in rec.tables, f"{name} is not published"

# The changelog-derived table spans all three namespaces, which is unusual enough
# to state: the landing tables for the payloads and the changelog - bronze has
# cascaded deleted issues out of its copy - and bronze's reference projections for
# the status category and the issue-type attributes.
for name in ("raw_issues", "raw_issue_changelog", "status", "issue_types"):
    assert name in rec.reads, f"the changelog reconstruction does not read {name}"

# --- the three knobs move their own layer, and only their own -------------
# This is the property the separate pairs exist for: namespacing what people
# query must not drag the streaming layer - and its Auto Loader checkpoints -
# along with it, and a silver rename must not touch bronze at all.
CONFIGS = [
    # (config, curated prefix/suffix, raw prefix/suffix, silver prefix/suffix)
    (
        {CURATED_PREFIX_KEY: "bronze"},
        ("bronze", ""), (RAW_PREFIX_DEFAULT, ""), (SILVER_PREFIX_DEFAULT, ""),
    ),
    (
        {CURATED_SUFFIX_KEY: "v2"},
        ("", "v2"), (RAW_PREFIX_DEFAULT, ""), (SILVER_PREFIX_DEFAULT, ""),
    ),
    (
        {RAW_PREFIX_KEY: "landing"},
        ("", ""), ("landing", ""), (SILVER_PREFIX_DEFAULT, ""),
    ),
    (
        {RAW_SUFFIX_KEY: "hist"},
        ("", ""), (RAW_PREFIX_DEFAULT, "hist"), (SILVER_PREFIX_DEFAULT, ""),
    ),
    (
        {SILVER_PREFIX_KEY: "slv"},
        ("", ""), (RAW_PREFIX_DEFAULT, ""), ("slv", ""),
    ),
    (
        {SILVER_SUFFIX_KEY: "v2"},
        ("", ""), (RAW_PREFIX_DEFAULT, ""), (SILVER_PREFIX_DEFAULT, "v2"),
    ),
    # Clearing the raw prefix is allowed as long as the other pairs differ -
    # here the landing tables become bare `issues` and the curated ones move.
    (
        {RAW_PREFIX_KEY: "", CURATED_PREFIX_KEY: "bronze"},
        ("bronze", ""), ("", ""), (SILVER_PREFIX_DEFAULT, ""),
    ),
    # All three at once, with different values: the case that catches a module
    # reaching for the wrong namer.
    (
        {
            CURATED_PREFIX_KEY: "bronze",
            CURATED_SUFFIX_KEY: "v2",
            RAW_PREFIX_KEY: "landing",
            RAW_SUFFIX_KEY: "hist",
            SILVER_PREFIX_KEY: "slv",
            SILVER_SUFFIX_KEY: "v3",
        },
        ("bronze", "v2"), ("landing", "hist"), ("slv", "v3"),
    ),
    # Stray separators come from whoever edited databricks.yml.
    (
        {
            CURATED_PREFIX_KEY: "bronze_",
            CURATED_SUFFIX_KEY: "_v2",
            RAW_PREFIX_KEY: "landing_",
            SILVER_PREFIX_KEY: "_slv_",
        },
        ("bronze", "v2"), ("landing", ""), ("slv", ""),
    ),
]

for conf, curated_pair, raw_pair, silver_pair in CONFIGS:
    rec = load(**conf)
    assert sorted(rec.tables) == expected(raw_pair, curated_pair, silver_pair), (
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

print("all three knobs move their own layer only, across", len(CONFIGS), "configurations")

# --- independence, stated directly ----------------------------------------
curated_only = load(**{CURATED_PREFIX_KEY: "bronze"})
assert "raw_issues" in curated_only.tables, "a curated rename moved the landing layer"
assert "bronze_issues" in curated_only.tables
assert "silver_issue_current" in curated_only.tables, "a curated rename moved silver"
assert "bronze_issues" in curated_only.reads, "silver did not follow the curated rename"

raw_only = load(**{RAW_PREFIX_KEY: "landing"})
assert "issues" in raw_only.tables, "a landing rename moved the curated layer"
assert "landing_issues" in raw_only.tables, "the raw prefix is not just a prefix"
assert "landing_issues" in raw_only.reads, "10_issues did not follow the raw rename"
assert "silver_issue_current" in raw_only.tables, "a landing rename moved silver"

silver_only = load(**{SILVER_PREFIX_KEY: "slv"})
assert "raw_issues" in silver_only.tables, "a silver rename moved the landing layer"
assert "issues" in silver_only.tables, "a silver rename moved the curated layer"
assert "slv_issue_current" in silver_only.tables
assert "slv_issue_current" in silver_only.reads, "a silver fact did not follow the rename"
print("curated, raw and silver knobs are independent")

# --- all three at once: every read lands in the right namespace -----------
rec = load(
    **{
        CURATED_PREFIX_KEY: "bronze",
        CURATED_SUFFIX_KEY: "v2",
        RAW_PREFIX_KEY: "landing",
        RAW_SUFFIX_KEY: "hist",
        SILVER_PREFIX_KEY: "slv",
        SILVER_SUFFIX_KEY: "v3",
    }
)
assert "bronze_issues_v2" in rec.reads, "the cascade-delete semi-join did not follow"
assert "bronze_issue_worklogs_scd_v2" in rec.reads, "the worklog read did not follow"
assert "landing_issues_hist" in rec.reads, "the issues stream did not follow"
assert "landing_projects_hist" in rec.reads, "a reference read did not follow"
# Silver reads all three namespaces: bronze curated for the spine and the
# dimensions, the landing table for SCD2 history, and itself for the facts.
assert "landing_issues_hist" in rec.reads, "silver SCD2 did not follow the raw rename"
assert "landing_issue_changelog_hist" in rec.reads, (
    "the changelog reconstruction did not follow the raw rename"
)
assert "bronze_status_v2" in rec.reads, (
    "the changelog reconstruction's reference join did not follow the curated rename"
)
assert "bronze_issue_changelog_v2" in rec.reads, "silver did not follow the curated rename"
assert "slv_issue_current_v3" in rec.reads, "a silver fact did not follow the silver rename"
assert "slv_field_mapping_v3" in rec.reads, "issue_change did not read the silver mapping"
print("reads under all three renames:", len(set(rec.reads)), "distinct tables, none dangling")

# --- the collisions the shared schema makes possible ----------------------
# All three layers live in one schema and share entity names: raw and curated
# share `issues` and the children, curated and silver share all 22 reference
# names. Equal pairs mean duplicate datasets, and the pipeline must refuse that
# rather than fail later on a name nobody chose.
for conf in [
    {RAW_PREFIX_KEY: ""},  # the accident: clear raw, leave curated empty
    {SILVER_PREFIX_KEY: ""},  # the same accident on the other side
    {RAW_PREFIX_KEY: "bronze", CURATED_PREFIX_KEY: "bronze"},
    {RAW_PREFIX_KEY: "bronze_", CURATED_PREFIX_KEY: "bronze"},  # after trimming
    {SILVER_PREFIX_KEY: RAW_PREFIX_DEFAULT},  # silver on top of the landing layer
    {SILVER_PREFIX_KEY: "x", CURATED_PREFIX_KEY: "x"},
    {
        RAW_PREFIX_KEY: "x",
        RAW_SUFFIX_KEY: "y",
        CURATED_PREFIX_KEY: "x",
        CURATED_SUFFIX_KEY: "y",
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
    (RAW_PREFIX_DEFAULT, ""), ("", ""), (SILVER_PREFIX_DEFAULT, "")
), "notebook-loaded modules publish different names"
print("every module imports with no `__file__`, as the pipeline loads them")
