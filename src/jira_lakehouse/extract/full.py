"""Full-refresh extraction of the reference entities.

Reference data is small (thousands of rows, not millions) and has no reliable
"updated since" filter, so we re-read it every run and let the pipeline replace
the target tables. That also means deletes in reference data are handled for
free: a component that no longer comes back simply is not in the new snapshot.
"""

from __future__ import annotations

import logging
from collections import Counter
from typing import Any

from ..specs import SPECS, FullSpec
from .client import JiraClient, JiraError
from .landing import LandingWriter

log = logging.getLogger(__name__)


def _fanout_items(spec: FullSpec, ctx: dict[str, list[dict[str, Any]]]) -> list[Any]:
    """Resolve the fan-out driver rows: one per collected row of `spec.fanout`."""
    if spec.fanout is None:
        return [None]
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


def _report_refusals(spec: FullSpec, rows: list[dict[str, Any]], refused: Counter[int]) -> None:
    """Surface tolerated errors, which are otherwise invisible.

    Landing zero rows because a site has no sprints and landing zero rows because
    the token was refused look identical downstream, and the reference views make
    the second one worse than it sounds: they take a whole-table max(_seq), so an
    entity that lands nothing keeps the previous run's snapshot rather than going
    empty. The table stays healthy-looking and quietly stops being updated.

    Partial refusals are only logged at INFO - most fan-out specs tolerate 400/404
    on every kanban board or team-managed project by design, and warning on those
    every run would train everyone to ignore the warning.
    """
    if not refused:
        return
    hint = ""
    if 403 in refused:
        hint = (
            ". 403 with an admin token means a permission regression, not an empty site"
        )
    total = sum(refused.values())
    if not rows:
        log.warning(
            "%s: landed 0 rows and %s request(s) were refused %s%s",
            spec.entity, total, dict(refused), hint,
        )
    else:
        log.info(
            "%s: %s request(s) refused %s - rows landed anyway, so this entity is "
            "partial%s",
            spec.entity, total, dict(refused), hint,
        )


def extract_full(client: JiraClient, writer: LandingWriter) -> dict[str, int]:
    """Run every FullSpec in order. Returns rows landed per entity."""
    ctx: dict[str, list[dict[str, Any]]] = {}
    landed: dict[str, int] = {}

    for spec in SPECS:
        rows_for_spec: list[dict[str, Any]] = []
        # `tolerate` makes the client swallow these silently, which is what we
        # want per request and not what we want per entity - a table that stops
        # being readable would otherwise just look like a table that is empty.
        refused_before = client.tolerated_statuses.copy()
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

        _report_refusals(spec, rows_for_spec, client.tolerated_statuses - refused_before)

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
