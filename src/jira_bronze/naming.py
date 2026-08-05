"""Table-name composition: `{prefix}_<entity>_{suffix}`.

Lives in the wheel rather than in `pipelines/` so it can be unit-tested: the
pipeline modules need a live `spark` at import time, this does not.

Two independent namespaces
--------------------------
The raw layer and the curated layer get **separate** prefix/suffix pairs, and
that separation is the point rather than an accident of implementation. The two
layers are renamed for different reasons and at very different cost:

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

Keeping them separate means you can namespace the tables people query without
touching the replay buffer underneath, which is the common case. One shared knob
would have made the cheap rename drag the expensive one along with it.

`raw` is a *default*, not a rule
--------------------------------
Nothing here hardcodes a `raw_` infix. The raw tables are named by exactly the
same `compose` as everything else; the only difference is that their prefix
defaults to `raw` instead of empty, which reproduces the historical
`raw_<entity>` names. Set `raw_table_prefix` to `landing` and the tables are
`landing_issues`. Set it to empty and they are `issues` - which collides with the
curated table of the same name, so `assert_distinct` refuses that combination up
front rather than letting the pipeline fail on a duplicate dataset.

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

#: Applied when the pipeline configuration does not set a raw prefix. Reproduces
#: the historical `raw_<entity>` names; the curated pair defaults to empty.
RAW_PREFIX_DEFAULT = "raw"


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


def assert_distinct(raw: tuple[str, str], curated: tuple[str, str]) -> None:
    """Refuse a configuration where the two namespaces would produce one name.

    `compose` puts the entity in the middle, so two pairs collide for every
    entity exactly when they are equal after normalisation - and the entity sets
    overlap almost completely (`issues`, the children, all 22 reference names).
    Clearing `raw_table_prefix` without setting a curated prefix is the way to
    reach this by accident.

    The pipeline would catch it too, as a duplicate-dataset graph error, but the
    message would name a table rather than the setting that caused it.
    """
    if tuple(_clean(p) for p in raw) == tuple(_clean(p) for p in curated):
        raise ValueError(
            f"raw and curated tables would share the same names: both layers "
            f"resolve to prefix={_clean(raw[0])!r} suffix={_clean(raw[1])!r}. "
            f"Set {RAW_PREFIX_KEY} (or {CURATED_PREFIX_KEY}) so the two differ."
        )


def curated_namer(spark: Any) -> Callable[[str], str]:
    """`table_name(entity)` for the curated layer - `issues`, `projects`, ..."""
    prefix, suffix = _pair(spark, CURATED_PREFIX_KEY, CURATED_SUFFIX_KEY)
    return lambda entity: compose(prefix, entity, suffix)


def raw_namer(spark: Any) -> Callable[[str], str]:
    """`raw_name(entity)` for the landing layer.

    Takes the bare entity - `raw_name("issues")` - and applies only the
    configured prefix and suffix. With the defaults that is `raw_issues`, but the
    `raw` comes from `RAW_PREFIX_DEFAULT`, not from anything hardcoded here.
    """
    prefix, suffix = _pair(spark, RAW_PREFIX_KEY, RAW_SUFFIX_KEY, RAW_PREFIX_DEFAULT)
    assert_distinct((prefix, suffix), _pair(spark, CURATED_PREFIX_KEY, CURATED_SUFFIX_KEY))
    return lambda entity: compose(prefix, entity, suffix)
