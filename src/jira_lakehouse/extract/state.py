"""Incremental watermarks, kept in a small Delta table in the bronze schema.

Why a Delta table and not a file in the Volume: it is transactional, it is
queryable when something looks wrong, and `MERGE` gives us idempotent updates
if a task is retried.

The table is *not* owned by the declarative pipeline - the extractor owns it.
A pipeline full-refresh therefore does not wipe the watermarks; to force a
backfill you clear this table explicitly (see the runbook in README.md).
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

log = logging.getLogger(__name__)

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  entity           STRING  NOT NULL COMMENT 'logical entity, e.g. issues',
  watermark_utc    TIMESTAMP        COMMENT 'high-water mark of source updated time, UTC',
  last_run_id      STRING           COMMENT 'Databricks job run id that last advanced it',
  last_success_at  TIMESTAMP        COMMENT 'when the extractor last completed for this entity',
  rows_landed      BIGINT           COMMENT 'records written on that run',
  notes            STRING
)
USING DELTA
COMMENT 'Extractor-owned incremental state for the Jira -> bronze pipeline'
"""


def get_spark():  # noqa: ANN201 - SparkSession type differs across runtimes
    """Return the ambient SparkSession (serverless job or local Databricks Connect)."""
    try:
        from databricks.sdk.runtime import spark  # noqa: PLC0415

        if spark is not None:
            return spark
    except Exception:  # noqa: BLE001 - not running on Databricks
        pass
    from pyspark.sql import SparkSession  # noqa: PLC0415

    return SparkSession.builder.getOrCreate()


class SyncState:
    def __init__(self, table: str) -> None:
        self.table = table
        self.spark = get_spark()
        self.spark.sql(DDL.format(table=table))

    def watermark(self, entity: str, default: datetime | None = None) -> datetime | None:
        rows = (
            self.spark.table(self.table)
            .where(f"entity = '{entity}'")
            .select("watermark_utc")
            .limit(1)
            .collect()
        )
        if not rows or rows[0][0] is None:
            return default
        value: datetime = rows[0][0]
        return value if value.tzinfo else value.replace(tzinfo=UTC)

    def advance(
        self,
        entity: str,
        watermark_utc: datetime,
        *,
        run_id: str,
        rows_landed: int = 0,
        notes: str = "",
    ) -> None:
        """Idempotent upsert. Never moves a watermark backwards."""
        df = self.spark.createDataFrame(
            [
                (
                    entity,
                    watermark_utc.astimezone(UTC).replace(tzinfo=None),
                    run_id,
                    datetime.now(UTC).replace(tzinfo=None),
                    int(rows_landed),
                    notes,
                )
            ],
            "entity string, watermark_utc timestamp, last_run_id string, "
            "last_success_at timestamp, rows_landed bigint, notes string",
        )
        df.createOrReplaceTempView("_jira_state_delta")
        self.spark.sql(f"""
            MERGE INTO {self.table} AS t
            USING _jira_state_delta AS s
              ON t.entity = s.entity
            WHEN MATCHED AND (t.watermark_utc IS NULL OR s.watermark_utc > t.watermark_utc)
              THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        log.info("watermark[%s] -> %s (%s rows)", entity, watermark_utc, rows_landed)


# --------------------------------------------------------------------- time


def parse_iso(value: Any) -> datetime | None:
    """Parse an ISO-8601 string into an aware UTC instant, or None.

    Used for both the values Jira sends (`created`, `updated`) and the ones
    operators type into a job parameter (`initial_load_from`), so it has to accept
    everything ISO-8601 allows: an offset, a `Z`, or a bare `2020-01-01` with no
    time at all. `fromisoformat` handles all three on 3.11+. A naive value is read
    as UTC rather than inheriting whatever timezone the container happens to have
    - a container's local zone is not a fact about the data.
    """
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(UTC)


def floor_to_minute(dt: datetime) -> datetime:
    return dt.replace(second=0, microsecond=0)


def jql_timestamp(dt_utc: datetime, tz_name: str) -> str:
    """Render a UTC instant as a JQL date literal in the token owner's timezone.

    Two traps handled here:

    1. JQL date literals are interpreted in the timezone of the user running the
       search - *not* UTC and not the site default. Passing UTC text while the
       token owner sits in UTC+8 silently shifts the window by 8 hours.
    2. JQL has minute resolution. We floor to the minute so the literal is never
       rounded *forward*, which would skip rows.
    """
    local = floor_to_minute(dt_utc.astimezone(ZoneInfo(tz_name)))
    return local.strftime("%Y-%m-%d %H:%M")


def window_start(watermark: datetime | None, lookback: timedelta, fallback: datetime) -> datetime:
    """Start of the extraction window, with the eventual-consistency overlap applied."""
    if watermark is None:
        return fallback
    return watermark - lookback
