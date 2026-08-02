"""Full-refresh extraction of the reference entities.

Reference data is small (thousands of rows, not millions) and has no reliable
"updated since" filter, so we re-read it every run and let the pipeline replace
the target tables. That also means deletes in reference data are handled for
free: a component that no longer comes back simply is not in the new snapshot.
"""

from __future__ import annotations

import itertools
import logging
from typing import Any

from .client import JiraClient, JiraError
from .landing import LandingWriter
from .specs import SPECS, FullSpec

log = logging.getLogger(__name__)


def _fanout_items(spec: FullSpec, ctx: dict[str, list[dict[str, Any]]]) -> list[Any]:
    """Resolve the fan-out driver rows.

    `"projects"`            -> each collected project
    `"projects*project_roles"` -> cross product, exposed as
                                  {"projects": {...}, "project_roles": {...}}
    """
    if spec.fanout is None:
        return [None]
    if "*" in spec.fanout:
        names = spec.fanout.split("*")
        pools = [ctx.get(n, []) for n in names]
        return [dict(zip(names, combo, strict=True)) for combo in itertools.product(*pools)]
    return list(ctx.get(spec.fanout, []))


def _fetch_rows(
    client: JiraClient, spec: FullSpec, path: str, params: dict[str, Any]
) -> list[dict[str, Any]]:
    if spec.pagination == "none":
        status, body = client.request("GET", path, params=params, allow_status=spec.tolerate)
        if status >= 400:
            return []
        rows = list(spec.explode(body)) if spec.explode else ([body] if body else [])
        return [r for r in rows if isinstance(r, dict)]

    values_key = None if spec.pagination == "offset_list" else spec.values_key
    return list(
        client.paginate_offset(
            path,
            params=params,
            page_size=spec.page_size,
            values_key=values_key,
            allow_status=spec.tolerate,
        )
    )


def extract_full(client: JiraClient, writer: LandingWriter) -> dict[str, int]:
    """Run every FullSpec in order. Returns rows landed per entity."""
    ctx: dict[str, list[dict[str, Any]]] = {}
    landed: dict[str, int] = {}

    for spec in SPECS:
        rows_for_spec: list[dict[str, Any]] = []
        drivers = _fanout_items(spec, ctx)
        if spec.fanout and not drivers:
            log.warning("no driver rows for %s (fanout=%s) - skipped", spec.entity, spec.fanout)

        for driver in drivers:
            path = spec.path
            params = dict(spec.params)
            if driver is not None:
                if spec.fanout_path_args:
                    path = path.format(**spec.fanout_path_args(driver))
                if spec.fanout_params:
                    params.update(spec.fanout_params(driver))

            try:
                rows = _fetch_rows(client, spec, path, params)
            except JiraError as exc:
                if exc.status in spec.tolerate:
                    continue
                log.error("failed %s at %s: %s", spec.entity, path, exc)
                raise

            if driver is not None and spec.fanout_stamp:
                stamp = spec.fanout_stamp(driver)
                rows = [{**r, **stamp} for r in rows]
            rows_for_spec.extend(rows)

        if spec.collect:
            ctx[spec.entity] = rows_for_spec

        if spec.entity.startswith("_"):
            log.info("collected %s internal rows for %s", len(rows_for_spec), spec.entity)
            continue

        for row in rows_for_spec:
            writer.write(spec.entity, spec.key(row), row)
        landed[spec.entity] = len(rows_for_spec)
        log.info("%s: %s rows", spec.entity, len(rows_for_spec))

    return landed
