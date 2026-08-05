"""Table-name composition: `{prefix}_<entity>_{suffix}`.

Lives in the wheel rather than in `pipelines/` so it can be unit-tested: the
pipeline modules need a live `spark` at import time, this does not.

Applies to the **curated** tables only - `issues`, the per-issue children, the 22
reference tables. `raw_*` is deliberately left alone: it already carries a
namespace in its name, it is the replay buffer every runbook and pruning query
refers to by name, and nothing outside the pipeline should be reading it anyway.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

PREFIX_KEY = "jira.bronze_table_prefix"
SUFFIX_KEY = "jira.bronze_table_suffix"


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


def namer(spark: Any) -> Callable[[str], str]:
    """`table_name(entity)` bound to this pipeline's configuration.

    Read once at module import rather than per call: the values cannot change
    during an update, and every transformation module needs the same two, so
    binding them here keeps the config keys spelled out in exactly one place.
    """
    prefix = spark.conf.get(PREFIX_KEY, "")
    suffix = spark.conf.get(SUFFIX_KEY, "")
    return lambda entity: compose(prefix, entity, suffix)
