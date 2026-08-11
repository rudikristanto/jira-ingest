"""Entrypoint referenced by resources/*.job.yml as python_wheel_task.

Registered as `jira-extract` in pyproject.toml, both spellings, so
`python_wheel_task.entry_point` works whichever convention the job definition
reaches for.
"""

from __future__ import annotations

import logging
import sys

from .audit import extract_audit
from .client import JiraClient
from .full import extract_full
from .incremental import extract_incremental
from .landing import LandingWriter
from .settings import build_settings
from .state import SyncState

log = logging.getLogger(__name__)


def _setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
        stream=sys.stdout,
        force=True,
    )
    logging.getLogger("urllib3").setLevel(logging.WARNING)


def extract(argv: list[str] | None = None) -> None:
    """Hourly task: incremental issue family, audit log, reference data.

    The order of those three is load-bearing, and only in one place: **the audit
    sweep must run after the issue extraction**, never before.

    Everything the writer lands carries `_seq` (constant for the run) and
    `_row_seq` (incrementing), and `AUTO CDC` sequences on the pair. So whichever
    of the two touches an issue *last* in a run is the version that survives.
    Jira's search index is eventually consistent and every run re-reads a
    `lookback` overlap, so a run can still see an issue that was deleted minutes
    earlier - and if the tombstone were written first, that stale search hit would
    outrank it and resurrect the issue until some later run happened to notice.
    Landing deletes last makes that impossible.

    Reference data goes last of all because it is the part with nothing depending
    on it. The audit sweep is also the one call that needs `ADMINISTER` global
    permission, so it is the one most likely to fail on a permission change;
    running it after the issue family means such a failure costs the delete signal
    and an alert, not the run's issue data, which has already landed and
    check-pointed by then.
    """
    _setup_logging()

    cfg = build_settings(argv)
    client = JiraClient(
        cfg.site_url,
        cfg.email,
        cfg.api_token,
        requests_per_second=cfg.requests_per_second,
        max_retries=cfg.max_retries,
    )
    state = SyncState(cfg.state_table)
    try:
        with LandingWriter(cfg.landing_root, cfg.run_id) as writer:
            extract_incremental(client, writer, state, cfg)
            extract_audit(client, writer, state, cfg)
            if cfg.full_refresh_reference:
                extract_full(client, writer)
    finally:
        log.info("jira api requests this run: %s", client.request_count)
        client.close()


if __name__ == "__main__":
    extract()
