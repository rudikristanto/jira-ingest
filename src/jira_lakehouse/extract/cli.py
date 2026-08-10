"""Entrypoints referenced by resources/*.job.yml as python_wheel_task.

Registered as `jira-extract` and `jira-reconcile` in pyproject.toml, both
spellings each, so `python_wheel_task.entry_point` works whichever convention
the job definition reaches for.
"""

from __future__ import annotations

import logging
import sys

from .audit import extract_audit_log
from .client import JiraClient
from .full import extract_full
from .incremental import extract_incremental
from .landing import LandingWriter
from .reconcile import reconcile_deletes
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
    """Hourly task: audit log + incremental issue family + reference full refresh."""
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
            # First, for the same reason worklogs run before issues: it is cheap
            # and bounded, so putting it ahead of a potentially enormous issue
            # backfill guarantees it makes progress every run rather than
            # starving for days. It also cannot fail - see extract/audit.py - so
            # nothing after it is at risk.
            extract_audit_log(client, writer, state, cfg)
            extract_incremental(client, writer, state, cfg)
            if cfg.full_refresh_reference:
                extract_full(client, writer)
    finally:
        log.info("jira api requests this run: %s", client.request_count)
        client.close()


def reconcile(argv: list[str] | None = None) -> None:
    """Daily task: find and tombstone deleted issues."""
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
            reconcile_deletes(client, writer, state, cfg)
    finally:
        log.info("jira api requests this run: %s", client.request_count)
        client.close()


if __name__ == "__main__":
    extract()
