"""Table-name composition: `{prefix}_<entity>_{suffix}`.

An importable module rather than a helper beside the pipeline sources, so it can
be unit-tested: those sources need a live `spark` at import time, this does not.
The extractor reads the curated pair too - `reconcile` has to find the issues
table the pipeline publishes - so this is shared ground either way.

Three independent namespaces
----------------------------
Each layer gets its **own** prefix/suffix pair, and that separation is the point
rather than an accident of implementation. The layers are renamed for different
reasons and at very different cost:

* **Curated** (`jira.bronze_table_prefix` / `_suffix`, both empty by default)
  covers `issues`, the per-issue children, `issue_worklogs` and the 22 reference
  tables. Renaming them is cheap: they are materialized views and streaming
  targets that rebuild from the raw layer with no Jira calls.
* **Raw** (`jira.raw_table_prefix` / `_suffix`, defaulting to `raw` and empty)
  covers the 29 landing tables. Renaming these is not cheap. A rename drops the
  old streaming table and creates a new one with a fresh Auto Loader checkpoint,
  so it re-reads every file in the Volume - and the AUTO CDC flows that consume
  the raw issues and worklog tables by stream reset with it. It is correct, and
  it assumes the Volume is still the full archive rather than something that has
  been pruned.
* **Silver** (`jira.silver_table_prefix` / `_suffix`, defaulting to `silver` and
  empty) covers the standardised issue tables, the per-issue facts and the
  dimension views. Cheapest of the three: every silver dataset is a materialized
  view over bronze, with no checkpoint to reset and no Jira calls to repeat.

Keeping them separate means you can namespace the tables people query without
touching the replay buffer underneath, which is the common case. One shared knob
would have made the cheap rename drag the expensive one along with it.

Silver shares the schema with bronze rather than taking one of its own, because
the layers are distinguished by name here - `silver_projects` next to `projects`.
That is what makes the three-way collision check below load-bearing rather than
theoretical: the silver dimension views reuse the bronze reference entity names
exactly, so clearing the silver prefix collides with all 22 of them.

`raw` and `silver` are *defaults*, not rules
--------------------------------------------
Nothing here hardcodes a `raw_` or `silver_` infix. All three layers are named by
exactly the same `compose`; the only difference is the prefix each one falls back
to, which reproduces the names people already use. Set `raw_table_prefix` to
`landing` and the tables are `landing_issues`. Set it to empty and they are
`issues` - which collides with the curated table of the same name, so
`assert_distinct` refuses that combination up front rather than letting the
pipeline fail on a duplicate dataset. Same for `silver_table_prefix`, whose
dimension views take the bronze reference entity names verbatim.

Not covered, both deliberately:

* **Temporary views** (`issue_changes`, `worklog_changes`) are not tables in the
  schema, so there is nothing to rename - and they stay the `source` of their
  AUTO CDC flows while the `target` follows.
* **`jira_sync_state` and `jira_delete_quarantine`** belong to the extractor, not
  the pipeline. They hold operational state rather than Jira data, a pipeline
  full refresh must not touch them, and renaming them would orphan a watermark.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

CURATED_PREFIX_KEY = "jira.bronze_table_prefix"
CURATED_SUFFIX_KEY = "jira.bronze_table_suffix"
RAW_PREFIX_KEY = "jira.raw_table_prefix"
RAW_SUFFIX_KEY = "jira.raw_table_suffix"
SILVER_PREFIX_KEY = "jira.silver_table_prefix"
SILVER_SUFFIX_KEY = "jira.silver_table_suffix"

#: Applied when the pipeline configuration does not set a raw prefix. Reproduces
#: the historical `raw_<entity>` names; the curated pair defaults to empty.
RAW_PREFIX_DEFAULT = "raw"

#: Silver shares the schema with bronze, so it needs a prefix by default or its
#: dimension views would collide with the bronze reference tables they read.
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


#: `(setting for the prefix, setting for the suffix, prefix default)`, per layer.
LAYERS: dict[str, tuple[str, str, str]] = {
    "raw": (RAW_PREFIX_KEY, RAW_SUFFIX_KEY, RAW_PREFIX_DEFAULT),
    "curated": (CURATED_PREFIX_KEY, CURATED_SUFFIX_KEY, ""),
    "silver": (SILVER_PREFIX_KEY, SILVER_SUFFIX_KEY, SILVER_PREFIX_DEFAULT),
}


def assert_distinct(pairs: dict[str, tuple[str, str]]) -> None:
    """Refuse a configuration where two namespaces would produce one name.

    `compose` puts the entity in the middle, so two pairs collide for every
    entity exactly when they are equal after normalisation - and the entity sets
    overlap heavily. Raw and curated share almost everything (`issues`, the
    children, all 22 reference names); silver's dimension views reuse those same
    22 reference names. Clearing `raw_table_prefix` without setting a curated
    prefix, or clearing `silver_table_prefix`, are the two ways to reach this by
    accident.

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


def _namer(spark: Any, layer: str) -> Callable[[str], str]:
    """Resolve one layer's pair, after checking it against every other layer.

    The check runs from whichever namer is reached first rather than from one
    designated place, because the modules do not all use all three - and a
    collision that only surfaced when somebody imported the right module would
    be a worse bug than the one this prevents.
    """
    pairs = {
        name: _pair(spark, prefix_key, suffix_key, default)
        for name, (prefix_key, suffix_key, default) in LAYERS.items()
    }
    assert_distinct(pairs)
    prefix, suffix = pairs[layer]
    return lambda entity: compose(prefix, entity, suffix)


def curated_namer(spark: Any) -> Callable[[str], str]:
    """`table_name(entity)` for the curated layer - `issues`, `projects`, ..."""
    return _namer(spark, "curated")


def raw_namer(spark: Any) -> Callable[[str], str]:
    """`raw_name(entity)` for the landing layer.

    Takes the bare entity - `raw_name("issues")` - and applies only the
    configured prefix and suffix. With the defaults that is `raw_issues`, but the
    `raw` comes from `RAW_PREFIX_DEFAULT`, not from anything hardcoded here.
    """
    return _namer(spark, "raw")


def silver_namer(spark: Any) -> Callable[[str], str]:
    """`silver_name(entity)` for the silver layer.

    `silver_name("issue_current")` -> `silver_issue_current` with the defaults.
    The dimension views take the bronze entity name unchanged, so
    `silver_name("projects")` -> `silver_projects` sits next to `projects`.
    """
    return _namer(spark, "silver")
