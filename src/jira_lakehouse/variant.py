"""Reading Jira's VARIANT payloads in SQL, for the modules that share a reading.

Bronze keeps every Jira object whole in a `payload` VARIANT and projects columns
out of it. Most of those projections are one-liners each module is welcome to
spell for itself; what lives here is the shorthand they are all written in, so a
second copy of it cannot drift:

* `v` / `vv` - extract a scalar, or extract a sub-object and keep it VARIANT.
* `JIRA_TS` - the format string every Jira timestamp is parsed with.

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


__all__ = ["JIRA_TS", "v", "vv"]
