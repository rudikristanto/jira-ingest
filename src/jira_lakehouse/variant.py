"""Reading Jira's VARIANT payloads in SQL, for the modules that share a reading.

Bronze keeps every Jira object whole in a `payload` VARIANT and projects columns
out of it, and most of those projections are one-liners each module is welcome to
spell for itself. Two are not, and they live here because a second copy of them
would drift:

* `v` / `vv` - the shorthand every projection is written in. Cheap to duplicate,
  but the two functions below are written in terms of them, so they come along.
* `ts_epoch_or_iso` - the changelog's timestamp, which is the one Jira endpoint
  that dates a record with epoch milliseconds. Both `bronze.issue_changelog` and
  the silver changelog reconstruction parse it, and a copy that fell out of step
  would not read as a parse failure: it would read as a changelog with no dates,
  which is exactly what the reconstruction is built on.

Importable without a `spark`, like `jira_lakehouse.naming` and for the same
reason - the pipeline sources need one at import time, this does not.
"""

from __future__ import annotations

#: Jira renders timestamps in the API user's timezone with a +HHMM offset, e.g.
#: 2026-07-30T09:15:22.123+0800. Parse the offset instead of dropping it, or
#: every timestamp is silently shifted by the token owner's UTC offset - and,
#: because it is *consistently* shifted, looks fine.
JIRA_TS = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"


def v(path: str, typ: str = "string") -> str:
    """VARIANT extraction. Shorthand equivalent: payload:fields.summary::string"""
    return f"try_variant_get(payload, '$.{path}', '{typ}')"


def vv(path: str) -> str:
    """Extract a sub-object and keep it as VARIANT (no lossy string cast)."""
    return f"try_variant_get(payload, '$.{path}')"


def ts_epoch_or_iso(path: str) -> str:
    """Parse a timestamp that arrives as a *number*, falling back to JIRA_TS.

    `/rest/api/3/changelog/bulkfetch` is the one endpoint we call that dates a
    record with epoch milliseconds - `"created": 1785828935909` - rather than the
    `2026-08-05T09:15:22.123+0800` string every other Jira endpoint returns. Sent
    through JIRA_TS that yields NULL on every row, and a NULL `changed_at` does
    not read as a parse failure: it reads as a transition with no date, which is
    also what the whole silver change history is built on.

    The per-issue `/issue/{id}/changelog` endpoint spells the same field as ISO,
    so both forms are handled and switching endpoints stays a non-event.
    """
    number = f"try_variant_get(payload, '$.{path}', 'bigint')"
    text = v(path)
    return (
        f"CASE WHEN {number} IS NULL "
        f"     THEN coalesce(try_to_timestamp({text}, \"{JIRA_TS}\"), try_to_timestamp({text})) "
        # Atlassian's own bulkfetch example shows a 10-digit `created`, i.e.
        # seconds. Real responses are milliseconds. Guessing wrong dates every
        # change to 1970, so decide on the magnitude rather than on the docs.
        f"     WHEN abs({number}) >= 100000000000 THEN timestamp_millis({number}) "
        f"     ELSE timestamp_seconds({number}) END"
    )


__all__ = ["JIRA_TS", "ts_epoch_or_iso", "v", "vv"]
