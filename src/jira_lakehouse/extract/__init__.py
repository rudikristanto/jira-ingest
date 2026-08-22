"""Jira Cloud -> landing Volume. The half of the system that talks to Jira.

===============  ==========================================================
`cli`            `jira-extract`, the wheel entry point
`settings`       job parameters and secret resolution -> `Settings`
`client`         HTTP: auth, client-side throttle, retry, both paginations
`landing`        the NDJSON envelope and staged writes into the Volume
`state`          the watermark table, and JQL timestamp rendering
`incremental`    the issue search, and the children that ride along with it
`full`           the full-refresh reference entities, off `..specs`
`audit`          the audit log, and the issue deletes read out of it
===============  ==========================================================

Nothing here is re-exported. Import the module you mean - the entry points are
the public surface, and a job that reaches past them should say which piece it
is reaching for.
"""
