"""Curated table naming across the whole pipeline, with no Spark.

All four transformation modules are executed against a stubbed `spark` and
`pyspark.pipelines`, and every dataset name and cross-table read is recorded.
That is the only way to catch the failure this feature can actually cause: a
rename that lands on the table definitions but not on the *reads* between them,
so `20_issue_children` semi-joins a table that no longer exists under that name
and every child table silently comes back empty.
"""

import os
import sys
import types

sys.path.insert(0, "src")

from jira_bronze.naming import (
    CURATED_PREFIX_KEY,
    CURATED_SUFFIX_KEY,
    RAW_PREFIX_KEY,
    RAW_SUFFIX_KEY,
    compose,
)
from jira_bronze.specs import ALL_ENTITIES, FULL_REFRESH_ENTITIES

HERE = os.path.dirname(os.path.abspath(__file__))
TRANSFORMATIONS = os.path.join(HERE, "..", "pipelines", "transformations")

CHILDREN = [
    "issue_field_values",
    "issue_comments",
    "issue_links",
    "issue_watchers",
    "issue_changelog",
]
# Everything the curated layer publishes, before any prefix or suffix.
CURATED = ["issues", "issue_worklogs_scd", "issue_worklogs", *CHILDREN, *FULL_REFRESH_ENTITIES]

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
    pipelines.expect_or_drop = lambda *a, **k: (lambda fn: fn)
    pipelines.create_streaming_table = lambda **kw: rec.tables.append(kw["name"])
    pipelines.create_auto_cdc_flow = lambda **kw: rec.flows.append((kw["target"], kw["source"]))

    functions = types.ModuleType("pyspark.sql.functions")
    for name in ("max", "col", "expr", "struct"):
        setattr(functions, name, _Any())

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


def load(**conf):
    """Execute all four transformation modules, then run every flow body.

    The reads that matter - the cascade-delete semi-join, the worklog lookup -
    are inside the decorated functions, so module-level execution alone never
    reaches them. Calling the bodies is the whole point of this stub.
    """
    rec = _Recorder()
    _install_stubs(rec)
    settings = {"jira.landing_root": "/Volumes/main/bronze/jira_raw", **conf}
    spark = types.SimpleNamespace(conf=_Conf(settings))
    spark.read = _reader(rec)
    spark.readStream = _reader(rec)

    for name in sorted(os.listdir(TRANSFORMATIONS)):
        if not name.endswith(".py"):
            continue
        path = os.path.join(TRANSFORMATIONS, name)
        namespace = {"__name__": name[:-3], "__file__": path, "spark": spark}
        with open(path, encoding="utf-8") as fh:
            exec(compile(fh.read(), path, "exec"), namespace)  # noqa: S102

    for body in rec.bodies:
        body()  # every one binds its entity as a default argument
    return rec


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
# The raw prefix goes outside the `raw_` infix, not inside it.
assert compose("lake", "raw_issues", "hist") == "lake_raw_issues_hist"
try:
    compose("", "", "")
except ValueError:
    pass
else:
    raise AssertionError("empty table name should raise")
print("compose OK")

# --- the default must be a no-op ------------------------------------------
rec = load()
raw_tables = [t for t in rec.tables if t.startswith("raw_")]
curated = sorted(t for t in rec.tables if not t.startswith("raw_"))

assert sorted(raw_tables) == sorted(f"raw_{e}" for e in ALL_ENTITIES)
assert curated == sorted(CURATED), f"unexpected curated set: {curated}"
assert sorted(rec.views) == sorted(TEMP_VIEWS)
print("default naming: ", len(raw_tables), "raw +", len(curated), "curated, unchanged")

# --- the two knobs move their own layer, and only their own ---------------
# This is the property the separate pairs exist for: namespacing what people
# query must not drag the streaming layer - and its Auto Loader checkpoints -
# along with it.
CONFIGS = [
    # (config, curated prefix/suffix, raw prefix/suffix)
    ({CURATED_PREFIX_KEY: "bronze"}, ("bronze", ""), ("", "")),
    ({CURATED_SUFFIX_KEY: "v2"}, ("", "v2"), ("", "")),
    ({RAW_PREFIX_KEY: "lake"}, ("", ""), ("lake", "")),
    ({RAW_SUFFIX_KEY: "hist"}, ("", ""), ("", "hist")),
    # Both layers at once, with different values, is the case that catches a
    # module reaching for the wrong namer.
    (
        {
            CURATED_PREFIX_KEY: "bronze",
            CURATED_SUFFIX_KEY: "v2",
            RAW_PREFIX_KEY: "lake",
            RAW_SUFFIX_KEY: "hist",
        },
        ("bronze", "v2"),
        ("lake", "hist"),
    ),
    # Stray separators come from whoever edited databricks.yml.
    (
        {CURATED_PREFIX_KEY: "bronze_", CURATED_SUFFIX_KEY: "_v2", RAW_PREFIX_KEY: "lake_"},
        ("bronze", "v2"),
        ("lake", ""),
    ),
]

for conf, (cp, cs), (rp, rs) in CONFIGS:
    rec = load(**conf)
    expected_raw = sorted(compose(rp, f"raw_{e}", rs) for e in ALL_ENTITIES)
    expected_curated = sorted(compose(cp, e, cs) for e in CURATED)

    got_raw = sorted(t for t in rec.tables if t in set(expected_raw))
    got_curated = sorted(t for t in rec.tables if t in set(expected_curated))
    assert got_raw == expected_raw, f"{conf}: raw names wrong, e.g. {got_raw[:2]}"
    assert got_curated == expected_curated, f"{conf}: curated names wrong"
    assert len(rec.tables) == len(expected_raw) + len(expected_curated), (
        f"{conf}: {len(rec.tables)} tables, expected "
        f"{len(expected_raw)} raw + {len(expected_curated)} curated - a name "
        "landed in neither namespace"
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
curated_only = load(**{CURATED_PREFIX_KEY: "bronze"})
assert "raw_issues" in curated_only.tables, "a curated rename moved the raw layer"
assert "bronze_issues" in curated_only.tables

raw_only = load(**{RAW_PREFIX_KEY: "lake"})
assert "issues" in raw_only.tables, "a raw rename moved the curated layer"
assert "lake_raw_issues" in raw_only.tables
assert "lake_raw_issues" in raw_only.reads, "10_issues did not follow the raw rename"
print("curated and raw knobs are independent")

# --- both at once: every read lands in the right namespace ----------------
rec = load(
    **{
        CURATED_PREFIX_KEY: "bronze",
        CURATED_SUFFIX_KEY: "v2",
        RAW_PREFIX_KEY: "lake",
        RAW_SUFFIX_KEY: "hist",
    }
)
assert "bronze_issues_v2" in rec.reads, "the cascade-delete semi-join did not follow"
assert "bronze_issue_worklogs_scd_v2" in rec.reads, "the worklog read did not follow"
assert "lake_raw_issues_hist" in rec.reads, "the issues stream did not follow"
assert "lake_raw_issue_worklogs_hist" in rec.reads, "the worklog stream did not follow"
assert "lake_raw_projects_hist" in rec.reads, "a reference read did not follow"
print("reads under both renames:", len(set(rec.reads)), "distinct tables, none dangling")
