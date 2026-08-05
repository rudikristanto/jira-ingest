"""Table-name composition: `{prefix}_<entity>_{suffix}`.

Lives in the wheel rather than in `pipelines/` so it can be unit-tested: the
pipeline modules need a live `spark` at import time, this does not.

Two independent namespaces
--------------------------
The raw layer and the curated layer get **separate** prefix/suffix pairs, and
that separation is the point rather than an accident of implementation. The two
layers are renamed for different reasons and at very different cost:

* **Curated** (`jira.bronze_table_prefix` / `_suffix`) covers `issues`, the
  per-issue children, `issue_worklogs` and the 22 reference tables. Renaming
  them is cheap: they are materialized views and streaming targets that rebuild
  from `raw_*` with no Jira calls.
* **Raw** (`jira.raw_table_prefix` / `_suffix`) covers the 29 `raw_*` streaming
  tables. Renaming these is not cheap. A rename drops the old streaming table and
  creates a new one with a fresh Auto Loader checkpoint, so it re-reads every
  file in the Volume - and the AUTO CDC flows that consume `raw_issues` and
  `raw_issue_worklogs` by stream reset with it. It is correct, and it assumes the
  Volume is still the full archive rather than something that has been pruned.

Keeping them separate means you can namespace the tables people query without
touching the replay buffer underneath, which is the common case. One shared knob
would have made the cheap rename drag the expensive one along with it.

Both pairs default to empty, so out of the box nothing is renamed.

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


def compose(prefix: str | None, entity: str, suffix: str | None) -> str:
    """Build `{prefix}_<entity>_{suffix}`.

    Empty parts drop out *with their separator*, which is the whole point - the
    prefix and suffix are deployment knobs, and a site that wants neither should
    get `projects`, not `_projects_`. Stray underscores in the configured values
    are trimmed for the same reason: `bronze_` and `bronze` mean the same thing
    to whoever typed them into `databricks.yml`.
    """
    parts = [(part or "").strip().strip("_") for part in (prefix, entity, suffix)]
    kept = [part for part in parts if part]
    if not kept:
        raise ValueError("table name is empty - the entity name is required")
    return "_".join(kept)


def _namer(spark: Any, prefix_key: str, suffix_key: str) -> tuple[str, str]:
    """Read one prefix/suffix pair out of the pipeline configuration.

    Read once at import rather than per call: the values cannot change during an
    update, and every transformation module needs the same pairs, so binding them
    here keeps the config keys spelled out in exactly one place.
    """
    return spark.conf.get(prefix_key, ""), spark.conf.get(suffix_key, "")


def curated_namer(spark: Any) -> Callable[[str], str]:
    """`table_name(entity)` for the curated layer - `issues`, `projects`, ..."""
    prefix, suffix = _namer(spark, CURATED_PREFIX_KEY, CURATED_SUFFIX_KEY)
    return lambda entity: compose(prefix, entity, suffix)


def raw_namer(spark: Any) -> Callable[[str], str]:
    """`raw_name(entity)` for the raw layer.

    Takes the bare entity - `raw_name("issues")` - and owns the `raw_` infix, so
    the convention lives here rather than in four call sites. The prefix goes
    *outside* it: `raw_name("issues")` with prefix `lake` is `lake_raw_issues`,
    not `raw_lake_issues`.
    """
    prefix, suffix = _namer(spark, RAW_PREFIX_KEY, RAW_SUFFIX_KEY)
    return lambda entity: compose(prefix, f"raw_{entity}", suffix)
