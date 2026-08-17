"""Table-name composition: `{prefix}_<entity>_{suffix}`.

An importable module rather than a helper beside the pipeline sources, so it can
be unit-tested: those sources need a live `spark` at import time, this does not.
The extractor reads the bronze pair too - the audit sweep has to find the issues
table the pipeline lands - so this is shared ground either way.

Two independent namespaces
--------------------------
Each layer gets its **own** prefix/suffix pair, and that separation is the point
rather than an accident of implementation. The two layers are renamed for very
different reasons and at very different cost:

* **Bronze** (`jira.bronze_table_prefix` / `_suffix`, defaulting to `bronze` and
  empty) covers the 29 landing tables - every payload the extractor ever wrote,
  kept whole in a VARIANT column. Renaming these is the expensive one. A rename
  drops the old streaming table and creates a new one with a fresh Auto Loader
  checkpoint, so it re-reads every file in the Volume - and the AUTO CDC flows
  that consume the bronze issues and worklog tables by stream reset with it. It
  is correct, and it assumes the Volume is still the full archive rather than
  something that has been pruned.
* **Silver** (`jira.silver_table_prefix` / `_suffix`, defaulting to `silver` and
  empty) covers everything people query: the standardised issue tables, the
  per-issue facts and children, the audit log and the 22 dimension views.
  Cheaper: apart from the two AUTO CDC targets, every silver dataset is a
  materialized view over bronze, with no Jira calls to repeat.

Keeping them separate means you can namespace the tables people query without
touching the replay buffer underneath, which is the common case. One shared knob
would have made the cheap rename drag the expensive one along with it.

Both layers share one schema and 23 of their entity names, which is what makes
the collision check below load-bearing rather than theoretical: silver's
dimension views reuse all 22 reference names verbatim - `silver_projects` over
`bronze_projects` - and both layers carry an `audit_records`.

`bronze` and `silver` are *defaults*, not rules
-----------------------------------------------
Nothing here hardcodes a `bronze_` or `silver_` infix. Both layers are named by
exactly the same `compose`; the only difference is the prefix each one falls back
to. Set `bronze_table_prefix` to `landing` and the tables are `landing_issues`.
Clear either one on its own and the tables lose their prefix - `projects` next to
`bronze_projects`, or `silver_projects` next to `projects` - which is legal,
because the *other* layer is still carrying a prefix that tells them apart.

Clear **both**, or set them to the same value, and all 23 shared names resolve
twice. `assert_distinct` refuses that up front rather than letting the pipeline
fail later on a duplicate dataset it can only describe by name.

Not covered, both deliberately:

* **Temporary views** (`issue_changes`, `worklog_changes`) are not tables in the
  schema, so there is nothing to rename - and they stay the `source` of their
  AUTO CDC flows while the `target` follows.
* **`jira_sync_state`** belongs to the extractor, not the pipeline. It holds
  operational state rather than Jira data, a pipeline full refresh must not touch
  it, and renaming it would orphan every watermark.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

BRONZE_PREFIX_KEY = "jira.bronze_table_prefix"
BRONZE_SUFFIX_KEY = "jira.bronze_table_suffix"
SILVER_PREFIX_KEY = "jira.silver_table_prefix"
SILVER_SUFFIX_KEY = "jira.silver_table_suffix"
GOLD_PREFIX_KEY = "jira.gold_table_prefix"
GOLD_SUFFIX_KEY = "jira.gold_table_suffix"

#: Where gold publishes. Empty - the default - means the pipeline's own schema,
#: alongside bronze and silver, told apart by the `gold` prefix. That is the
#: configuration that is guaranteed to work.
#:
#: Set it, and gold's datasets are named `<catalog>.<schema>.gold_*` and land in
#: a schema of their own. Worth doing, because the reason to separate gold has
#: nothing to do with naming: analysts and executives get `SELECT` on gold and
#: nothing else, and a Genie space is scoped to a schema - pointing one at the
#: bronze schema would put 29 landing tables of raw VARIANT in front of it and
#: make every answer worse. It needs the workspace to support publishing to more
#: than one schema from one pipeline, which is why it is opt-in rather than the
#: default.
GOLD_SCHEMA_KEY = "jira.gold_schema"
GOLD_CATALOG_KEY = "jira.gold_catalog"

#: Applied when the pipeline configuration does not set a bronze prefix. The only
#: reason the landing tables are called `bronze_issues` rather than `issues`.
BRONZE_PREFIX_DEFAULT = "bronze"

#: Silver shares the schema with bronze and 23 of its entity names, so the two
#: prefixes are what tell `silver_projects` from `bronze_projects`. Only one of
#: them strictly has to be set; both are, because a schema where every table says
#: which layer it belongs to is worth more than the four characters.
SILVER_PREFIX_DEFAULT = "silver"


def _clean(part: str | None) -> str:
    """Normalise one configured part. `bronze`, `bronze_` and ` bronze ` agree."""
    return (part or "").strip().strip("_")


def compose(prefix: str | None, entity: str, suffix: str | None) -> str:
    """Build `{prefix}_<entity>_{suffix}`.

    Empty parts drop out *with their separator*, which is the whole point - the
    prefix and suffix are deployment knobs, and a site that wants neither should
    get `projects`, not `_projects_`. Stray underscores in the configured values
    are trimmed for the same reason: `bronze_` and `bronze` mean the same thing
    to whoever typed them into `databricks.yml`.
    """
    kept = [part for part in (_clean(prefix), entity, _clean(suffix)) if part]
    if not kept:
        raise ValueError("table name is empty - the entity name is required")
    return "_".join(kept)


def _pair(spark: Any, prefix_key: str, suffix_key: str, prefix_default: str = "") -> tuple[str, str]:
    """Read one prefix/suffix pair out of the pipeline configuration.

    Read once at import rather than per call: the values cannot change during an
    update, and every transformation module needs the same pairs, so binding them
    here keeps the config keys spelled out in exactly one place.
    """
    return spark.conf.get(prefix_key, prefix_default), spark.conf.get(suffix_key, "")


#: Gold shares the schema with the other two by default, and its `model_exception`
#: is a third table nobody would want to see collide with something. Same reason
#: as silver's: a schema where every table says which layer it belongs to is worth
#: more than the four characters.
GOLD_PREFIX_DEFAULT = "gold"

#: `(setting for the prefix, setting for the suffix, prefix default)`, per layer.
LAYERS: dict[str, tuple[str, str, str]] = {
    "bronze": (BRONZE_PREFIX_KEY, BRONZE_SUFFIX_KEY, BRONZE_PREFIX_DEFAULT),
    "silver": (SILVER_PREFIX_KEY, SILVER_SUFFIX_KEY, SILVER_PREFIX_DEFAULT),
    "gold": (GOLD_PREFIX_KEY, GOLD_SUFFIX_KEY, GOLD_PREFIX_DEFAULT),
}


def assert_distinct(pairs: dict[str, tuple[str, str]]) -> None:
    """Refuse a configuration where two namespaces would produce one name.

    `compose` puts the entity in the middle, so two pairs collide for every
    entity exactly when they are equal after normalisation - and the entity sets
    overlap heavily. Silver's dimension views reuse the 22 bronze reference
    entity names verbatim, and both layers carry an `audit_records`. Clearing
    both prefixes, or setting them to the same value, are the two ways to reach
    this by accident.

    The pipeline would catch it too, as a duplicate-dataset graph error, but the
    message would name a table rather than the setting that caused it.
    """
    normalised = {name: tuple(_clean(p) for p in pair) for name, pair in pairs.items()}
    names = sorted(normalised)
    for index, first in enumerate(names):
        for second in names[index + 1 :]:
            if normalised[first] != normalised[second]:
                continue
            prefix, suffix = normalised[first]
            raise ValueError(
                f"{first} and {second} tables would share the same names: both layers "
                f"resolve to prefix={prefix!r} suffix={suffix!r}. Set "
                f"{LAYERS[first][0]} (or {LAYERS[second][0]}) so the two differ."
            )


def gold_qualifier(spark: Any) -> str:
    """`catalog.schema.` for gold, or empty when it shares the pipeline's schema.

    Empty is the default and needs nothing from the workspace. A configured
    `jira.gold_schema` makes every gold dataset a fully-qualified name, which is
    how one pipeline publishes into two schemas - and what lets the tables
    executives query be granted separately from the landing layer.

    The catalog falls back to the pipeline's own, because a gold schema in a
    *different* catalog is a deployment nobody here has asked for, and guessing
    at one would be worse than requiring it to be spelled out.
    """
    schema = _clean(spark.conf.get(GOLD_SCHEMA_KEY, ""))
    if not schema:
        return ""
    catalog = _clean(spark.conf.get(GOLD_CATALOG_KEY, "")) or _clean(
        spark.conf.get("spark.databricks.pipelines.catalog", "")
    )
    return f"{catalog}.{schema}." if catalog else f"{schema}."


def _namer(spark: Any, layer: str) -> Callable[[str], str]:
    """Resolve one layer's pair, after checking it against every other layer.

    The check runs from whichever namer is reached first rather than from one
    designated place, because the modules do not all use every layer - and a
    collision that only surfaced when somebody imported the right module would be
    a worse bug than the one this prevents.

    Gold is left out of the check when it has a schema of its own: two layers can
    only collide inside one schema, and a gold layer publishing to
    `main.gold.issue` cannot collide with `main.bronze.issue` however the
    prefixes are set. Including it there would refuse a configuration that
    works.
    """
    qualifier = gold_qualifier(spark)
    pairs = {
        name: _pair(spark, prefix_key, suffix_key, default)
        for name, (prefix_key, suffix_key, default) in LAYERS.items()
        if not (name == "gold" and qualifier)
    }
    assert_distinct(pairs)
    prefix, suffix = _pair(spark, *LAYERS[layer])
    lead = qualifier if layer == "gold" else ""
    return lambda entity: lead + compose(prefix, entity, suffix)


def bronze_namer(spark: Any) -> Callable[[str], str]:
    """`bronze_name(entity)` for the landing layer.

    Takes the bare entity - `bronze_name("issues")` - and applies only the
    configured prefix and suffix. With the defaults that is `bronze_issues`, but
    the `bronze` comes from `BRONZE_PREFIX_DEFAULT`, not from anything hardcoded
    here.
    """
    return _namer(spark, "bronze")


def silver_namer(spark: Any) -> Callable[[str], str]:
    """`silver_name(entity)` for the silver layer.

    `silver_name("issue_current")` -> `silver_issue_current` with the defaults.
    The dimension views take the bronze entity name unchanged, so
    `silver_name("projects")` -> `silver_projects` sits next to `bronze_projects`.
    """
    return _namer(spark, "silver")


def gold_namer(spark: Any) -> Callable[[str], str]:
    """`gold_name(entity)` for the layer people build dashboards on.

    `gold_name("issue")` -> `gold_issue` with the defaults, or
    `main.gold.gold_issue` when `jira.gold_schema` is set. The prefix survives
    the schema move on purpose: a table whose name says which layer it is stays
    unambiguous in a query that joins across two of them, and `gold.issue` next
    to `bronze.issues` is one keystroke from a very confusing mistake.
    """
    return _namer(spark, "gold")
