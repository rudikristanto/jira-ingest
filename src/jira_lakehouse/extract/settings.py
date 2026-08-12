"""Runtime configuration for the Jira -> bronze extractor.

Everything is passed in as job parameters (see resources/*.job.yml) so the same
wheel runs unchanged in dev and prod. Secrets are read from a Databricks secret
scope, never from parameters.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from ..naming import BRONZE_PREFIX_DEFAULT, compose


def _secret(scope: str, key: str) -> str:
    """Read a Databricks secret.

    Works on serverless job compute. `dbutils` is not a builtin in a wheel
    entrypoint, so we go through the SDK's runtime shim.
    """
    from databricks.sdk.runtime import dbutils  # noqa: PLC0415

    return dbutils.secrets.get(scope=scope, key=key)


@dataclass(frozen=True)
class Settings:
    # --- Jira ---
    site_url: str  # e.g. https://acme.atlassian.net  (NOT api.atlassian.com)
    email: str
    api_token: str = field(repr=False)

    # --- Unity Catalog ---
    catalog: str
    schema: str  # always "bronze"
    volume: str  # landing volume name

    # --- Behaviour ---
    run_id: str  # Databricks job run id, injected as --run-id={{job.run_id}}
    lookback_minutes: int = 90  # eventual-consistency safety overlap
    backfill_chunk_days: int = 30  # size of one checkpointed extraction window
    max_page_size: int = 100  # issues per /search/jql page
    changelog_batch: int = 500  # issue ids per /changelog/bulkfetch call
    worklog_batch: int = 1000  # worklog ids per /worklog/list call
    requests_per_second: float = 8.0  # client-side throttle (well under burst caps)
    max_retries: int = 6
    max_deletes_per_run: int = 5000  # safety cap on tombstones emitted per run
    audit_chunk_days: int = 1  # size of one check-pointed audit window
    audit_initial_days: int = 30  # how far back the audit sweep starts with no watermark
    #: Force the audit sweep to start this many days back, watermark or not. 0 =
    #: off, and off is the steady state. For re-reading a span on purpose - after
    #: a spell where deletes were deferred, or to reconcile the landed record
    #: count against the endpoint - without deleting the watermark to get it.
    audit_from_days: int = 0
    full_refresh_reference: bool = True
    initial_load_from: str | None = None  # ISO date, e.g. "2020-01-01"; None = all history

    # --- Bronze table naming ---
    # Must match the pipeline's jira.bronze_table_{prefix,suffix}. Only the audit
    # sweep reads a bronze table, but it reads it to decide what to *delete*, so
    # a mismatch here is not cosmetic. The bundle wires both from the same
    # `bronze_table_prefix` / `bronze_table_suffix` variables, so they cannot
    # drift on a bundle deploy - only a hand-rolled job definition can break it.
    bronze_table_prefix: str = BRONZE_PREFIX_DEFAULT
    bronze_table_suffix: str = ""

    @property
    def landing_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/{self.volume}"

    @property
    def state_table(self) -> str:
        # Extractor-owned, never renamed: a pipeline full refresh must not touch
        # it, and renaming it would orphan every watermark.
        return f"{self.catalog}.{self.schema}.jira_sync_state"

    @property
    def issues_table(self) -> str:
        """The bronze issues table, as the *pipeline* names it.

        Pipeline-owned, so it moves with the naming knobs. `audit.py` reads it to
        turn the issue *key* an `ISSUE_DELETE` record names into the numeric id
        everything is keyed on; pointed at a name that does not exist, every
        delete becomes unresolvable and detection quietly stops. That failure mode
        is why this is a parameter rather than a literal, and why the audit sweep
        never reports deletes it did not actually look up - it defers them and
        holds its watermark while the name is unpublished (the pipeline creates it,
        and runs after this task), and fails the run if the table is there and
        unreadable anyway.

        Bronze rather than silver on purpose. This is the layer the extractor
        itself feeds, so the lookup depends on nothing but the landing tables and
        the Volume - not on the custom-field mapping, and not on any silver
        dataset being healthy. `audit.py` applies the newest-payload-wins rule to
        it rather than assuming the rows are already current.
        """
        table = compose(self.bronze_table_prefix, "issues", self.bronze_table_suffix)
        return f"{self.catalog}.{self.schema}.{table}"

    @property
    def lookback(self) -> timedelta:
        return timedelta(minutes=self.lookback_minutes)

    def entity_dir(self, entity: str) -> str:
        return f"{self.landing_root}/{entity}"


def build_settings(argv: list[str] | None = None) -> Settings:
    p = argparse.ArgumentParser(prog="jira-bronze")
    p.add_argument("--site-url", required=True)
    p.add_argument("--secret-scope", required=True)
    p.add_argument("--secret-key-email", default="jira-email")
    p.add_argument("--secret-key-token", default="jira-api-token")
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", default="bronze")
    p.add_argument("--volume", default="jira_raw")
    p.add_argument(
        "--run-id",
        default=None,
        help="Pass --run-id={{job.run_id}} from the job definition. Databricks does "
        "not expose the run id as an environment variable, and dynamic value "
        "references are not interpolated in spark_env_vars either, so a task "
        "parameter is the only way a wheel entry point can learn it. Defaults to a "
        "local timestamp so runs stay distinguishable off-platform.",
    )
    p.add_argument("--lookback-minutes", type=int, default=90)
    p.add_argument("--backfill-chunk-days", type=int, default=30)
    p.add_argument("--requests-per-second", type=float, default=8.0)
    p.add_argument("--initial-load-from", default=None)
    p.add_argument("--full-refresh-reference", default="true")
    p.add_argument(
        "--bronze-table-prefix",
        default=BRONZE_PREFIX_DEFAULT,
        help="Must match the pipeline's jira.bronze_table_prefix. Only the audit "
        "sweep uses it, to find the bronze issues table. The bundle passes both "
        "from the same variable, so they cannot drift on a bundle deploy.",
    )
    p.add_argument("--bronze-table-suffix", default="")
    p.add_argument("--max-deletes-per-run", type=int, default=5000)
    p.add_argument(
        "--audit-chunk-days",
        type=int,
        default=1,
        help="Size of one check-pointed audit-log window. Granularity of resume, "
        "nothing more: the endpoint pages by offset, so a window costs one request "
        "per 1000 records in it plus one. Steady state is a single window.",
    )
    p.add_argument(
        "--audit-initial-days",
        type=int,
        default=30,
        help="How far back the audit sweep starts when it has no watermark. Only "
        "matters after the state table is cleared - on a genuine first run bronze "
        "holds nothing an audit record could delete. Anything older than the "
        "site's audit retention (1, 3 or 6 months) comes back empty regardless.",
    )
    p.add_argument(
        "--audit-from-days",
        type=int,
        default=0,
        help="Re-read the audit log from this many days back, ignoring the "
        "watermark. 0 (the default) uses the watermark normally. For reconciling "
        "the landed records against the endpoint, or re-reading a span whose "
        "deletes were deferred, without deleting the watermark to do it.",
    )
    args = p.parse_args(argv)

    scope = args.secret_scope
    return Settings(
        site_url=args.site_url.rstrip("/"),
        email=_secret(scope, args.secret_key_email),
        api_token=_secret(scope, args.secret_key_token),
        catalog=args.catalog,
        schema=args.schema,
        volume=args.volume,
        run_id=args.run_id or f"local-{datetime.now(UTC):%Y%m%dT%H%M%SZ}",
        lookback_minutes=args.lookback_minutes,
        backfill_chunk_days=args.backfill_chunk_days,
        requests_per_second=args.requests_per_second,
        initial_load_from=args.initial_load_from or None,
        full_refresh_reference=str(args.full_refresh_reference).lower() == "true",
        max_deletes_per_run=args.max_deletes_per_run,
        audit_chunk_days=args.audit_chunk_days,
        audit_initial_days=args.audit_initial_days,
        audit_from_days=args.audit_from_days,
        bronze_table_prefix=args.bronze_table_prefix,
        bronze_table_suffix=args.bronze_table_suffix,
    )
