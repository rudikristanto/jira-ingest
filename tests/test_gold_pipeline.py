"""Executes all six gold pipeline modules top to bottom, with no Spark.

The dataset *bodies* need a real engine and are not called here. What this
settles is everything that happens at module scope, which is where the layer
actually breaks when somebody edits it: the namers resolve, `conf/gold.yml` and
`conf/<env>.yml` both load and agree, every `@materialized_view` name composes,
and the set of datasets the pipeline defines is exactly the set
`jira_lakehouse.gold.schema` declares.

That last check is the one worth having. A dataset renamed in `schema.py` and not
in the module that publishes it, or the reverse, produces a table the marts read
and nothing writes - and the pipeline reports that as a missing dataset at
runtime, on a deploy, rather than here.
"""

import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
GOLD = os.path.join(HERE, "..", "src", "jira_lakehouse", "pipelines", "gold")
MODULES = (
    "10_dimensions.py",
    "20_lineage.py",
    "30_events.py",
    "40_issue.py",
    "50_marts.py",
    "60_conformance.py",
)

#: Every `@dp.materialized_view(name=...)` the modules register, in order.
REGISTERED: list[str] = []


def _install_stubs() -> None:
    """Enough of the pipeline runtime to execute the modules at import scope."""

    def materialized_view(**kwargs):
        REGISTERED.append(kwargs["name"])
        assert kwargs.get("comment"), f"{kwargs['name']} has no comment"
        return lambda fn: fn

    pipelines = types.ModuleType("pyspark.pipelines")
    pipelines.materialized_view = materialized_view
    pipelines.temporary_view = lambda **kwargs: (lambda fn: fn)
    pipelines.create_streaming_table = lambda **kwargs: None
    pipelines.create_auto_cdc_flow = lambda **kwargs: None

    functions = types.ModuleType("pyspark.sql.functions")
    for name in ("col", "expr", "struct", "min", "max", "count", "countDistinct", "sum"):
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
    """The pipeline configuration, with only the defaults the modules ask for.

    Raising on a `get` with no default is deliberate: a module reaching for a
    setting the bundle does not provide should fail here rather than resolve to
    `None` and produce a table called `None_issue`.
    """

    def get(self, key, default=None):
        if default is None:
            raise KeyError(f"pipeline configuration {key!r} is not set")
        return default


sys.path.insert(0, "src")
_install_stubs()


def load(name: str) -> dict:
    path = os.path.join(GOLD, name)
    namespace = {
        # `__file__` matters: the model and field-map loaders walk up from the
        # calling module to find `conf/` when no path is configured, which is the
        # only route available off-platform.
        "__file__": os.path.abspath(path),
        "__name__": name[:-3],
        "spark": types.SimpleNamespace(conf=_Conf()),
    }
    with open(path, encoding="utf-8") as fh:
        exec(compile(fh.read(), path, "exec"), namespace)  # noqa: S102
    return namespace


loaded = {name: load(name) for name in MODULES}
print("executed", len(loaded), "gold modules:", ", ".join(MODULES))

from jira_lakehouse.gold import schema as G  # noqa: E402

# --- the published set is exactly what schema.py declares -----------------

published = sorted(REGISTERED)
duplicates = sorted({n for n in published if published.count(n) > 1})
assert not duplicates, f"two datasets registered under one name: {duplicates}"

expected = sorted(f"gold_{entity}" for entity in G.GOLD_DATASETS)
missing = sorted(set(expected) - set(published))
extra = sorted(set(published) - set(expected))
assert not missing, f"declared in schema.py but nothing publishes it: {missing}"
assert not extra, f"published but not declared in schema.py: {extra}"
print("all", len(published), "datasets published, and declared:", ", ".join(published))

# --- the marts read the spine, not silver --------------------------------
# The whole reason `gold_issue` is wide is that the marts are filters over it. A
# mart that went back to silver would be a second definition of health nobody
# agreed to, and this is the cheapest place to notice.
marts = loaded["50_marts.py"]
assert marts["ISSUE"] == "gold_issue"
for mart in ("PAPER", "INITIATIVE", "PERMIT", "TRACEABILITY"):
    assert getattr(G, mart) in "".join(published), mart

# --- the naming knobs actually apply ------------------------------------


class _PrefixedConf(_Conf):
    def get(self, key, default=None):
        if key == "jira.gold_table_prefix":
            return "mart"
        if key == "jira.gold_schema":
            return "gold"
        if key == "jira.gold_catalog":
            return "main"
        return super().get(key, default)


REGISTERED.clear()
namespace = {
    "__file__": os.path.abspath(os.path.join(GOLD, "10_dimensions.py")),
    "__name__": "renamed_probe",
    "spark": types.SimpleNamespace(conf=_PrefixedConf()),
}
with open(os.path.join(GOLD, "10_dimensions.py"), encoding="utf-8") as fh:
    exec(compile(fh.read(), "10_dimensions.py", "exec"), namespace)  # noqa: S102

assert all(n.startswith("main.gold.mart_") for n in REGISTERED), REGISTERED[:3]
print("prefix and schema knobs apply:", REGISTERED[0])
