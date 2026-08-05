"""Table-name composition for the silver layer.

Lives in the wheel rather than in `pipelines/silver/` so it can be unit-tested:
the pipeline module needs a live `spark` at import time, this does not.
"""

from __future__ import annotations


def compose(prefix: str | None, entity: str, suffix: str | None) -> str:
    """Build `{prefix}_<entity>_{suffix}`.

    Empty parts drop out *with their separator*, which is the whole point - the
    prefix and suffix are deployment knobs, and a site that wants neither should
    get `projects`, not `_projects_`. Stray underscores in the configured values
    are trimmed for the same reason: `dim_` and `dim` mean the same thing to
    whoever typed them into `databricks.yml`.
    """
    parts = [(part or "").strip().strip("_") for part in (prefix, entity, suffix)]
    kept = [part for part in parts if part]
    if not kept:
        raise ValueError("silver table name is empty - entity name is required")
    return "_".join(kept)
