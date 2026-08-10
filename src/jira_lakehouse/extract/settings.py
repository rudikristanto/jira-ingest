"""Runtime configuration for the Jira -> bronze extractor.

Everything is passed in as job parameters (see resources/*.job.yml) so the same
wheel runs unchanged in dev and prod. Secrets are read from a Databricks secret
scope, never from parameters.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from ..naming import compose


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
    delete_confirm_runs: int = 2  # consecutive missing runs before tombstoning
    full_refresh_reference: bool = True
    initial_load_from: str | None = None  # ISO date, e.g. "2020-01-01"; None = all history

    # --- Audit log ---
    # Best-effort side feed, landed to raw_audit_log and published no further; see
    # extract/audit.py. On by default because it costs one request per window and
    # degrades to a log line when the token is refused. Turn it off for a site
    # where the records are unwanted rather than unavailable - they carry author
    # identity and originating IP addresses, which is a privacy decision, not a
    # technical one.
    audit_log: bool = True
    # How far back the *first* audit-log run reaches. Not the start of history:
    # Jira Cloud retains audit records for a plan-dependent period measured in
    # months, so a longer reach only buys empty windows.
    audit_log_initial_days: int = 365

    # --- Curated table naming ---
    # Must match the pipeline's jira.bronze_table_{prefix,suffix}. Only reconcile
    # reads a curated table, but it reads it to decide what to *delete*, so a
    # mismatch here is not cosmetic. The bundle wires both from the same
    # `bronze_table_prefix` / `bronze_table_suffix` variables, so they cannot
    # drift on a bundle deploy - only a hand-rolled job definition can break it.
    bronze_table_prefix: str = ""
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
        """The curated issues table, as the *pipeline* publishes it.

        Pipeline-owned, so it moves with the naming knobs. `reconcile.py` reads
        it to work out which issues bronze believes exist; pointed at a name that
        does not exist, reconciliation finds nothing to compare against and
        quietly stops detecting deletes. That failure mode is why this is a
        parameter rather than a literal.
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
        "--audit-log",
        default="true",
        help="Land /rest/api/3/auditing/record into raw_audit_log. On by default: it "
        "costs one request per window and a token without the Administer Jira global "
        "permission is refused, logged and skipped rather than failing the run. Pass "
        "false for a site where the records are unwanted rather than unavailable - they "
        "carry author identity and originating IP addresses.",
    )
    p.add_argument(
        "--audit-log-initial-days",
        type=int,
        default=365,
        help="How far back the first audit-log run reaches. Jira Cloud retains audit "
        "records for a plan-dependent period measured in months, so a larger value only "
        "buys windows that come back empty.",
    )
    p.add_argument(
        "--bronze-table-prefix",
        default="",
        help="Must match the pipeline's jira.bronze_table_prefix. Only reconcile "
        "uses it, to find the curated issues table. The bundle passes both from "
        "the same variable, so they cannot drift on a bundle deploy.",
    )
    p.add_argument("--bronze-table-suffix", default="")
    p.add_argument("--max-deletes-per-run", type=int, default=5000)
    p.add_argument(
        "--delete-confirm-runs",
        type=int,
        default=2,
        help="How many consecutive reconcile runs an issue must be missing before "
        "it is tombstoned. Guards against index lag, in-flight moves and brief "
        "permission blips.",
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
        audit_log=str(args.audit_log).lower() == "true",
        audit_log_initial_days=args.audit_log_initial_days,
        max_deletes_per_run=args.max_deletes_per_run,
        delete_confirm_runs=args.delete_confirm_runs,
        bronze_table_prefix=args.bronze_table_prefix,
        bronze_table_suffix=args.bronze_table_suffix,
    )
