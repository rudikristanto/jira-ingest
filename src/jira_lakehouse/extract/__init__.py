"""Jira Cloud -> landing Volume. The half of the system that talks to Jira.

===============  ==========================================================
`cli`            `jira-extract` / `jira-reconcile`, the wheel entry points
`settings`       job parameters and secret resolution -> `Settings`
`client`         HTTP: auth, client-side throttle, retry, both paginations
`landing`        the NDJSON envelope and staged writes into the Volume
`state`          the watermark table, and JQL timestamp rendering
`incremental`    issues, their children, the changelog and worklogs
`full`           the full-refresh reference entities, off `..specs`
`reconcile`      delete detection, which Jira gives us no feed for
===============  ==========================================================

Nothing here is re-exported. Import the module you mean - the entry points are
the public surface, and a job that reaches past them should say which piece it
is reaching for.
"""
