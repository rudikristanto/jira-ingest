"""Table naming across the whole pipeline, with no Spark.

Every transformation module - bronze and silver - is executed against a stubbed
`spark` and `pyspark.pipelines`, and every dataset name and cross-table read is
recorded. That is the only way to catch the failure this feature can actually
cause: a rename that lands on the table definitions but not on the *reads*
between them, so `20_issue_children` joins a table that no longer exists
under that name and every child table silently comes back empty.

Silver makes that check matter more, not less. It is where every dataset anybody
queries now lives, it reads bronze in several places and it reads *itself* in
several more - the children join `silver_issue_current` for their spine and
`silver_field_mapping` is built from two dimension views - so a rename that
misses one read produces a table full of NULLs rather than an error.
"""

import os
import sys
import types

import yaml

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
from jira_lakehouse.silver.schema import (
    ISSUE_CURRENT,
    ISSUE_LINK,
    ISSUE_WATCHER,
    SILVER_FACTS,
    dimension_entities,
)
from jira_lakehouse.specs import ALL_ENTITIES

HERE = os.path.dirname(os.path.abspath(__file__))
PIPELINES = os.path.join(HERE, "..", "src", "jira_lakehouse", "pipelines")


def _layer_dirs():
    """Every directory of pipeline sources, read off disk.

    Read rather than listed, because the check at the bottom of this file is
    that the two pipeline globs cover exactly these - and a literal here would
    compare the globs against a constant that moves only when somebody
    remembers to move it. Adding `pipelines/gold/` with a module in it and no
    pipeline claiming it is the failure that check exists for, and with a
    literal it passes.
    """
    found = []
    for name in sorted(os.listdir(PIPELINES)):
        directory = os.path.join(PIPELINES, name)
        if not os.path.isdir(directory) or name.startswith((".", "_")):
            continue
        if any(entry.endswith(".py") for entry in os.listdir(directory)):
            found.append(name)
    return tuple(found)


LAYER_DIRS = _layer_dirs()
assert LAYER_DIRS, f"no pipeline source directories under {PIPELINES}"

# Bronze is exactly the landing tables now - one per entity the extractor pulls,
# and nothing else. Silver is everything else: the facts, the children, the audit
# log, and one dimension view per reference entity.
SILVER = [*SILVER_FACTS, *dimension_entities()]

# Views, not tables in the schema, so they must never be renamed. One per AUTO
# CDC flow: `issue_changes` and `issue_states` are two streams over the same
# bronze table, feeding the SCD1 and SCD2 issue tables respectively.
TEMP_VIEWS = ["issue_changes", "issue_states"]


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
        self.bodies = []  # (dataset name, function), called once loading is done
        self.reads_by = {}  # dataset -> the tables its own body read
        self.active = None  # the dataset whose body is running, if any


def _install_stubs(rec: _Recorder) -> None:
    pipelines = types.ModuleType("pyspark.pipelines")

    def _decorator(sink, **kwargs):
        name = kwargs.get("name")
        sink.append(name)

        def decorate(fn):
            rec.bodies.append((name, fn))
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
        #: every key the modules asked for, whether or not it was set. This is
        #: what the per-pipeline configuration check below is built on.
        self.requested = set()

    def get(self, key, default=None):
        self.requested.add(key)
        if key in self.values:
            return self.values[key]
        if default is None:
            raise KeyError(f"pipeline configuration {key!r} is not set")
        return default


def _reader(rec: _Recorder):
    """Stub for spark.read / spark.readStream: records .table() targets.

    Recorded twice: flat, for the dangling-read check, which does not care who
    read what; and per dataset, for the cascade check, which cares about nothing
    else. A read made at module level - outside any body - has no owner and only
    lands in the flat list.
    """

    def table(name):
        rec.reads.append(name)
        if rec.active is not None:
            rec.reads_by.setdefault(rec.active, []).append(name)
        return _Any()

    reader = _Any()
    reader.table = table
    return reader


def _modules(layers=LAYER_DIRS):
    """Every transformation module, layer by layer, in file order."""
    for layer in layers:
        directory = os.path.join(PIPELINES, layer)
        for name in sorted(os.listdir(directory)):
            if name.endswith(".py"):
                yield os.path.abspath(os.path.join(directory, name))


def load(notebook=False, layers=LAYER_DIRS, **conf):
    """Execute every transformation module, then run every flow body.

    The reads that matter - the cascade-delete join, the spine joins, every
    silver join - are inside the decorated functions, so module-level execution
    alone never reaches them. Calling the bodies is the whole point of this stub.

    No `jira.field_map_path` is set, which is deliberate: the silver modules then
    fall back to resolving `conf/<env>.yml` relative to their own file, and this
    run exercises that fallback against the real mapping in the repository.

    `notebook=True` executes the modules the way the pipeline does - as notebooks,
    with no `__file__` in the namespace - so a module that reaches for `__file__`
    at import time fails here rather than on a deploy.

    `layers` narrows the run to one layer, which is what the per-pipeline checks
    at the bottom need: the two layers are two pipelines now, so "which settings
    does this pipeline have to carry" is a question about one of them at a time.
    The default runs both together, which is the only way to check the reads
    *between* them.
    """
    rec = _Recorder()
    _install_stubs(rec)
    settings = {"jira.landing_root": "/Volumes/main/bronze/jira_raw", **conf}
    spark = types.SimpleNamespace(conf=_Conf(settings))
    spark.read = _reader(rec)
    spark.readStream = _reader(rec)
    spark.createDataFrame = lambda *a, **k: _Any()

    for path in _modules(layers):
        namespace = {
            "__name__": os.path.basename(path)[:-3],
            "spark": spark,
        }
        if not notebook:
            namespace["__file__"] = path
        with open(path, encoding="utf-8") as fh:
            exec(compile(fh.read(), path, "exec"), namespace)  # noqa: S102

    for name, body in rec.bodies:
        rec.active = name
        body()  # every one binds its entity as a default argument
    rec.active = None
    rec.conf_keys = spark.conf.requested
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

# --- and the bundle ships those defaults, not something else --------------
# `naming.py`'s defaults only apply when the pipeline configuration leaves the
# setting unset, and it never is: both pipeline files wire it to a bundle
# variable, so the variable's `default:` is what a deploy actually publishes
# under. Nothing else compares the two, and the two disagreeing is not a build
# error - it is a silent rename of every table in the layer on the next deploy,
# which for bronze means dropping 26 streaming tables and re-reading the whole
# Volume from fresh Auto Loader checkpoints.
with open(os.path.join(HERE, "..", "databricks.yml"), encoding="utf-8") as fh:
    BUNDLE = yaml.safe_load(fh) or {}
BUNDLE_VARIABLES = BUNDLE.get("variables") or {}

for variable, default in (
    ("bronze_table_prefix", BRONZE_PREFIX_DEFAULT),
    ("silver_table_prefix", SILVER_PREFIX_DEFAULT),
):
    declared = (BUNDLE_VARIABLES.get(variable) or {}).get("default")
    assert declared == default, (
        f"databricks.yml sets variables.{variable}.default to {declared!r}, but "
        f"naming.py composes with {default!r} and databricks.yml's own description "
        f"of the variable says so. No target overrides it, so {declared!r} is what "
        "every deploy publishes under."
    )
    overriding = sorted(
        name
        for name, target in (BUNDLE.get("targets") or {}).items()
        if variable in ((target or {}).get("variables") or {})
    )
    assert not overriding, (
        f"{overriding} override {variable}, so the default above is no longer the "
        "whole story - check what those targets publish under before trusting it."
    )
print("bundle defaults match the composition defaults")

# There is no third namespace left. Nothing may be published under a bare entity
# name, which is what the curated layer used to do and what a module that forgot
# its namer would do now.
bare = sorted(set(rec.tables) & set(ALL_ENTITIES))
assert not bare, f"published without a prefix, so nothing owns these names: {bare}"

# Silver publishes both issue flavours, the children, the audit log and every
# dimension, under the prefix.
for name in ("silver_issue_current", "silver_issue_scd2", "silver_issue_scd2_states",
             "silver_issue_link", "silver_issue_watcher",
             "silver_audit_records", "silver_field_mapping", "silver_field_mapping_error",
             "silver_projects", "silver_sprints"):
    assert name in rec.tables, f"{name} is not published"

# And bronze publishes the landing tables and nothing else.
assert sorted(rec.tables).count("bronze_issues") == 1
for name in ("bronze_issues", "bronze_issue_links", "bronze_issue_watchers",
             "bronze_audit_records", "bronze_projects"):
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
assert "landing_issue_links_hist" in rec.reads, "the link reads did not follow"
assert "landing_projects_hist" in rec.reads, "a dimension read did not follow"
assert "landing_audit_records_hist" in rec.reads, "the audit read did not follow"
# ...and itself for the spine, the SCD2 states and the mapping's dimension joins.
assert "slv_issue_current_v3" in rec.reads, "a silver child did not follow the silver rename"
assert "slv_issue_scd2_states_v3" in rec.reads, "the SCD2 view did not follow"
assert "slv_field_mapping_v3" in rec.reads, "the error table did not read the mapping"
assert "slv_projects_v3" in rec.reads, "the mapping's dimension join did not follow"
print("reads under both renames:", len(set(rec.reads)), "distinct tables, none dangling")

# --- the cascade reads the spine, in every child dataset ------------------
# The join that gives cascade deletes is invisible in the published schema, so
# this is the only place it is checked - and it has to be checked *per dataset*.
# A total count says nothing: `issue_link` reads the spine three times on its own
# (the snapshot anchor, its own spine join and the self-join for the linked
# issue), so any threshold low enough to be honest about two datasets is one
# `issue_link` alone can satisfy while `issue_watcher` quietly drops its only
# cascade and republishes the watchers of deleted issues.
current = compose(SILVER_PREFIX_DEFAULT, ISSUE_CURRENT, "")
rec = load()
for entity in (ISSUE_LINK, ISSUE_WATCHER):
    dataset = compose(SILVER_PREFIX_DEFAULT, entity, "")
    assert current in rec.reads_by.get(dataset, []), (
        f"{dataset} does not read {current}: it is published at child grain, so "
        "that read is both what anchors its snapshot to the issue's newest payload "
        "and what cascades an issue delete into it. Without it the dataset keeps "
        "publishing children of issues that no longer exist."
    )
print("every child dataset reads the issue spine:",
      ", ".join(compose(SILVER_PREFIX_DEFAULT, e, "") for e in (ISSUE_LINK, ISSUE_WATCHER)))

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


# --- the layers are two pipelines, and each must be self-sufficient -------
# Splitting bronze and silver bought a full refresh of one layer that cannot
# touch the other, at the price of two configuration blocks that can drift.
# Both failures are silent: a glob that matches no module publishes nothing, and
# a pipeline missing `jira.bronze_table_prefix` composes the *default* name and
# reads a table nobody wrote - which builds cleanly and returns empty.

RESOURCES = os.path.abspath(os.path.join(HERE, "..", "resources"))

pipelines = {}
for name in sorted(os.listdir(RESOURCES)):
    if not name.endswith(".yml"):
        continue
    with open(os.path.join(RESOURCES, name), encoding="utf-8") as fh:
        doc = yaml.safe_load(fh) or {}
    pipelines.update((doc.get("resources") or {}).get("pipelines") or {})

assert len(pipelines) == 2, f"expected one pipeline per layer, found {sorted(pipelines)}"

# Each glob resolves to exactly one layer directory, and the two between them
# cover every source exactly once. A module in neither is never executed by any
# pipeline; a module in both is defined twice in one schema.
claimed = {}
for key, pipeline in sorted(pipelines.items()):
    includes = [
        lib["glob"]["include"] for lib in pipeline.get("libraries", []) if "glob" in lib
    ]
    assert len(includes) == 1, f"{key}: expected one glob, got {includes}"
    include = includes[0]
    # A bare trailing `**` is the only pattern the pipelines API accepts.
    assert include.endswith("/**"), f"{key}: glob must end in a bare /** - {include}"
    layer = include[: -len("/**")].rsplit("/", 1)[-1]
    assert layer in LAYER_DIRS, f"{key}: glob points at {layer!r}, not a layer directory"
    assert layer not in claimed, f"{layer} is claimed by two pipelines"
    claimed[layer] = key

assert set(claimed) == set(LAYER_DIRS), (
    f"the globs cover {sorted(claimed)}, the source tree has {sorted(LAYER_DIRS)}"
)
print("pipeline globs partition the layers:",
      ", ".join(f"{layer} -> {key}" for layer, key in sorted(claimed.items())))

# And each pipeline supplies every `jira.*` setting its own modules read. Silver
# needs bronze's prefix pair as well as its own - it reads the landing tables by
# name - and bronze needs silver's, because `assert_distinct` compares the two.
for layer, key in sorted(claimed.items()):
    supplied = set(pipelines[key].get("configuration") or {})
    asked = {k for k in load(layers=(layer,)).conf_keys if k.startswith("jira.")}
    missing = sorted(asked - supplied)
    assert not missing, (
        f"pipeline {key} runs the {layer} modules, which read {missing}, but its "
        f"`configuration:` block does not set them. It would fall back to the "
        f"default and read or write the wrong table names. Supplied: {sorted(supplied)}"
    )
    print(f"  {key}: {len(asked)} jira.* settings read, all supplied")
