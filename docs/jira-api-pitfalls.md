# Jira Cloud API pitfalls, and what this code does about them

Quick index — details below.

| # | Pitfall | Mitigation | Where |
|---|---|---|---|
| 1 | `/rest/api/3/search` removed (`410`) | use `/search/jql`, cursor pagination | `client.paginate_token` |
| 2 | `/search/jql` returns only `id` by default | explicit `fields: ["*all"]` | `extract/incremental.py` ISSUE_FIELDS |
| 3 | No `total`, cursor can loop | detect repeated / empty pages and stop | `client.paginate_token` |
| 4 | Per-second burst rate limits per endpoint | client-side token bucket + `Retry-After` | `client._TokenBucket`, `client.request` |
| 5 | Points-based hourly quota (apps only) | N/A for API tokens, but documented | below |
| 6 | Eventually consistent search index | closed window + 90 min re-read overlap | `extract/incremental.py` |
| 7 | JQL dates use the *token owner's* timezone | render watermarks in that zone | `state.jql_timestamp` |
| 8 | JQL has minute resolution | floor watermarks, never round up | `state.floor_to_minute` |
| 9 | Payload timestamps are offset-local | parse with `...SSSZ`, store instants | `variant.JIRA_TS` |
| 10 | Unstable pagination when sorting by `updated` | `ORDER BY created ASC` | `extract/incremental.py` |
| 11 | Issue keys change on move | key everything on numeric `id` | all tables |
| 12 | No delete feed for issues | read `ISSUE_DELETE` out of the audit log | `audit.py` |
| 13 | **404 means "deleted" OR "no permission"** | never ask; the audit log says which | `audit.py` |
| 23 | `/auditing/record` reports a site-wide `total`, and no cursor | page bounded windows until a page is empty | `audit._sweep` |
| 24 | Audit records expire (1, 3 or 6 months) | an outage past retention loses those deletes | README §7 |
| 25 | The audit log names the issue by *key* | resolve against `bronze_issues`, newest payload wins | `audit._issue_id` |
| 14 | Truncated child collections in search results | top up when `total` exceeds returned | `_emit_comments` |
| 15 | Custom field schema drift | VARIANT, no inference | `bronze/00_landing.py` |
| 16 | Token permissions define the dataset | dedicated service account, documented | README §3 |
| 17 | Endpoints unavailable on some sites/plans | per-spec tolerated status codes | `specs.FullSpec.tolerate` |
| 18 | Archived projects look like deletions | `status=live,archived` | `specs.SPECS` |
| 19 | ADF bodies are documents, not strings | keep as VARIANT | `silver/25_issue_children` |
| 20 | Concurrent runs corrupt watermarks | `max_concurrent_runs: 1` + `MERGE` | job YAML, `state.advance` |
| 21 | Worklog feeds hide the last minute of changes | covered by the lookback overlap | `_worklog_feed` |
| 22 | `/changelog/bulkfetch` dates history in epoch millis | parse the number, keep an ISO fallback | `variant.ts_epoch_or_iso` |

---

## 1–3. The search API migration

`GET/POST /rest/api/3/search` (and the `/2` and `/latest` twins) **has been
removed** and now returns `410 Gone`. The only issue search endpoint is
`/rest/api/3/search/jql`. Three behaviour changes trip people up:

- **`fields` is mandatory in practice.** The old endpoint defaulted to
  `*navigable`; the new one returns only `id` unless you ask. We pass `*all`
  because `issue_field_values` needs every system and custom field.
- **`startAt` and `total` are gone.** Pagination is a `nextPageToken` cursor. If
  you want a count, that is a separate call to `/search/approximate-count`.
- **The cursor can misbehave.** There are well-documented reports of sites
  returning a `nextPageToken` that never advances, producing an infinite loop.
  `paginate_token` remembers the tokens it has seen and stops on a repeat, and
  also stops if a page arrives empty but still carries a token.

The client raises a pointed error if it ever sees a `410`, so a copy-pasted old
endpoint fails loudly instead of silently returning nothing.

## 4–5. Rate limiting

Jira Cloud runs three independent limiters. Which ones apply to you depends on how
you authenticate, and this is easy to get wrong:

| Limiter | Scope | Applies to API tokens? |
|---|---|---|
| **Burst** (`jira-burst-based`) | per tenant, per endpoint, per second — token bucket, default ~100 rps for `GET`, lower for specific endpoints | **yes** |
| **Points quota** (`jira-quota-*-based`) | per app per hour, 65k points in the shared pool | no — this targets Forge / Connect / OAuth apps |
| **Per-issue write** (`jira-per-issue-on-write`) | writes to a single issue | no, we only read |

So for an unscoped API token the thing to respect is the **per-second burst
bucket**, and the guidance is to design for the *steady-state refill rate*, not
the burst buffer. The client therefore:

- throttles itself with a token bucket (`requests_per_second`, default **8**, far
  below the documented steady-state limits — deliberately conservative because
  the bucket is shared with every other integration on your tenant);
- retries `429` and `5xx` with exponential backoff **and jitter**, honouring
  `Retry-After` as a floor;
- reads `X-RateLimit-NearLimit` and pauses briefly when Jira signals that less
  than 20% of a budget remains;
- logs `RateLimit-Reason` so you can tell which limiter you hit.

The hourly job is scheduled at **:17**, not `:00`. Atlassian explicitly asks
integrations to spread load rather than all firing on the hour.

> Note: Atlassian has signalled that the points model will expand. `RateLimit-*`
> headers currently ship in both `Beta-` prefixed and unprefixed forms. The client
> reads the unprefixed ones and treats their absence as "no signal".

## 6. Eventual consistency

The JQL search index is updated asynchronously from the issue store. An issue
saved at 09:59:58 may not appear in a search executed at 10:00:00, and
`GET /issue/{id}` can return newer data than search does.

Consequences:

- **You cannot checkpoint on "the newest `updated` I saw"** — the newest rows may
  not have been visible yet.
- We check-point on the **window end** (`run_start`) and then re-read a
  `lookback_minutes` overlap (default 90) on the next run. Anything that was
  invisible at 10:00 is picked up at 11:00.
- Re-reading is safe because the whole downstream is keyed and idempotent, so the
  overlap costs API calls and nothing else.
- `/search/jql` has a `reconcileIssues` parameter that forces consistency for up
  to a handful of specific ids. It is useful for targeted lookups, not for a
  window scan, so we do not use it.

Pick `lookback_minutes` to comfortably exceed your worst observed index lag. 90
is generous; 30 is usually enough; going below 15 is asking for gaps.

## 7–9. The three timezone traps

These are separate problems that all look the same in a bug report ("my counts
are off by a few hours").

**a. JQL literals use the searching user's timezone.** `updated >= "2026-07-30 02:00"`
means 02:00 *in the timezone configured on the account whose token you are using*.
Not UTC. Not the site default. Move the service account to a different timezone
and your pipeline's window silently shifts. We call `/rest/api/3/myself` once per
run, read `timeZone`, and render every JQL literal in that zone
(`state.jql_timestamp`).

**b. JQL has minute resolution.** There are no seconds in a JQL datetime. Rounding
*up* would skip rows, so watermarks are always floored to the minute
(`state.floor_to_minute`). Combined with the overlap this only ever re-reads.

**c. Response timestamps carry an offset, not `Z`.** Jira returns
`2026-07-30T09:15:22.123+0800`. A naive `CAST(... AS TIMESTAMP)` may drop or
misparse `+0800`. We parse explicitly with `yyyy-MM-dd'T'HH:mm:ss.SSSZ`, which
turns it into a real instant, and the pipeline sets
`spark.sql.session.timeZone = UTC` so nobody has to wonder what a bronze
timestamp means. The original string is still in `payload` if you need it.

## 10. Pagination stability

Filtering on `updated` while also sorting on `updated` means the sort key is the
mutating column: a row you have already passed gets updated, jumps to the end, and
the cursor's notion of position is now wrong. `created` is immutable, so
`ORDER BY created ASC` cannot move underneath the cursor. Combined with the closed
upper bound this makes a window scan repeatable.

## 11. Issue keys are not stable

Moving an issue between projects changes its key (`ABC-12` → `XYZ-987`) and keeps
its numeric id. Anything keyed on the key will duplicate the issue on every move.
`silver_issue_current` is keyed on `issue_id`, every child joins on `issue_id`, and
`issue_key` is just an attribute that follows the move.

Deleting and recreating an issue produces a *new* id, so it correctly appears as a
delete plus an insert.

## 12–13. Deletes, and the 404 trap

There is no `issues deleted since X` endpoint. The trap in filling that gap
yourself is that `GET /rest/api/3/issue/{id}` returns **404 for a deleted issue
and for an issue you simply cannot see** — same status, same message
("Issue does not exist or you do not have permission to see it."). It is
deliberate: a 403 would confirm the issue exists. Issue security schemes, a lost
Browse Projects grant, a revoked token and missing JSM product access all produce
that same 404.

The consequence is worth stating plainly: **verifying a candidate with a per-issue
GET tells you nothing.** An implementation that probes each missing issue and
tombstones the 404s looks careful and is not — it will delete a whole project the
first time a permission scheme changes.

The way out is to stop inferring. `GET /rest/api/3/auditing/record` records an
`ISSUE_DELETE` entry when somebody deletes an issue, which is *positive evidence*
rather than an absence to be interpreted, and a permission change cannot forge
one. So we read deletes instead of deducing them, and none of the guards a
reconciler needs — per-project scoping, ratio floors, a quarantine — have anything
left to protect against. Full reasoning in
[README §7](../README.md#7-how-deletes-work).

What the audit log costs, and it is not nothing: **`ADMINISTER` global permission**
(§16), and everything §23–25 below describes.

## 14. Truncated child collections

A search response embeds only the first page of `comment` and `worklog` (typically
20) but reports `total`. Ignoring that silently drops comments on busy issues. We
compare `total` against what arrived and re-fetch
`/rest/api/3/issue/{id}/comment` only when they differ. Worklogs bypass this
entirely by using the dedicated delta endpoints.

`issuelinks` and `labels` are returned complete; `watches` gives only a count,
which is why watchers need their own request.

## 15. Custom field drift

A Jira instance typically carries 200–600 custom fields, and `customfield_10123`
can hold a string on one issue and an object on another. Schema inference on that
produces a wide, brittle table. `bronze_*` therefore stores the object as `VARIANT`,
and `issue_field_values` normalises it into one row per populated field, with the
value kept as `VARIANT` plus a `value_string` convenience column and a
`value_json` text rendering. Nulls are not materialized — an empty field on every
issue would otherwise dominate the table.

Use `silver_issue_fields` to map `customfield_*` ids to human names.

## 16. The token defines the dataset

An unscoped token inherits its creator's permissions exactly. That means:

- your ingestion scope is "whatever that user can browse" — which is what you
  asked for, and it is also why `bronze` can silently shrink if their access
  changes;
- issue-level security can hide individual issues inside otherwise visible
  projects. Nothing is deleted when that happens: the issues simply stop being
  returned, and only an `ISSUE_DELETE` audit record removes a row;
- some reference endpoints need `ADMINISTER GLOBAL` (see the managed connector's
  reference table). Without it those specs return `403` and are skipped rather
  than failing the run;
- **`/auditing/record` needs `ADMINISTER` too, and is not optional.** It is the
  delete feed, so a `403` there is a permission regression and not an empty
  result. It is deliberately excluded from the tolerated-status machinery above
  and fails the run instead. Running the sweep last means the issue family has
  already landed and check-pointed when that happens;
- **use a dedicated service account.** A personal token disappears when the person
  does, and their project access changes as they change teams.

## 17. Not every endpoint exists on every site

Kanban boards without a sprint feature return `400`/`404` from the sprint
endpoint. Sites without Jira Software have no `/rest/agile` at all. Sites on
certain plans reject `/issuesecurityschemes`. Every `FullSpec` declares which
status codes are expected and survivable (`tolerate`), so a partial permission set
degrades gracefully instead of failing the whole run.

## 18. Archived is not deleted

Archiving a project removes it from default `/project/search` results. Treated
naively, archiving one project looks like every project and issue in it was
deleted. We pass `status=live,archived` when listing projects, so an archived
project keeps its row and its issues.

A *deleted* project is the open edge. Its issues really are gone, but deleting a
project is one administrative action, and the audit log records it as such — there
is no reason to expect one `ISSUE_DELETE` record per issue in it. Nothing
tombstones those issues, so they stay in `silver_issue_current` until somebody
notices.
The record is in `silver_audit_records`; see the runbook entry in
[README §9](../README.md#9-runbook) for how to find it and what to do.

## 19. Rich text is a document

Descriptions and comment bodies come back as Atlassian Document Format — a nested
JSON tree, not a string. `::string` on it gives you JSON text, not prose. They are
kept as `VARIANT` (`body_adf`, `comment_adf`). Flatten to plain text in silver,
where you can pick a strategy, rather than guessing at bronze.

## 21. The worklog feeds have a built-in blind spot

`/worklog/updated` and `/worklog/deleted` explicitly **do not return anything
changed during the minute preceding the request**. Ask at 10:00:00 and a worklog
edited at 09:59:30 is simply not there — no error, no hint.

Checkpointing on "now" would therefore lose a worklog every single run. Because
the next run starts at `watermark - lookback_minutes`, the blind minute is always
re-read. This is the same failure mode as the search index lag (§6) arriving
through a different door, and the same overlap fixes both — which is a good reason
not to tune `lookback_minutes` down to something like 2.

Also note both feeds cap at 1000 rows per page and paginate by advancing `since`
to the page's `until`. Rows sharing that exact millisecond get re-read; that is
harmless, but the client stops if `until` ever fails to advance so a millisecond
containing more than 1000 worklogs cannot spin forever.

## 22. One endpoint dates records with a number

Every Jira timestamp discussed in §9 is an offset-local string. `POST
/rest/api/3/changelog/bulkfetch` - the endpoint `issue_changelog` is built from -
is the exception: a change history's `created` comes back as **epoch
milliseconds**, `1785828935909`, not `2026-08-05T09:15:22.123+0800`. The
per-issue `/issue/{id}/changelog` endpoint spells the same field as ISO-8601, so
the two disagree about their own field.

Parsed through `JIRA_TS` a number yields NULL, and this is the failure mode worth
internalising: a NULL timestamp is not read as a parse error, it is read as *the
event has no date*. `changed_at` was NULL on every row, and because `silver_issue_change` orders and
windows on `changed_at` - as does anything built on top of it - it was empty or
wrong without anything failing.

`ts_epoch_or_iso` decides on the value: a number is an epoch (milliseconds or,
per Atlassian's own example, seconds - told apart by magnitude, since guessing
wrong dates every change to 1970), anything else goes through the ISO parse.

## 23. Nothing the audit log says about paging is true

`GET /rest/api/3/auditing/record` takes `offset` and `limit` and returns a
`total`. Only the first two mean anything.

### `total` counts the whole site, whatever `from`/`to` say

The response's `total` is the obvious thing to decide on, and it is wrong: the
bounds filter the `records` correctly and are then **ignored by the count**, which
always reports the size of the site's entire audit log
([community report](https://community.atlassian.com/forums/Jira-questions/Filtering-the-Audit-Log-via-API/qaq-p/2359059)).
Verified here: a bounded query holding 5 records reported the same `total` as an
unbounded one holding 23,516.

So `total` is a constant, not a measurement. It is not a page count, not a
stopping condition, and not a signal that a window is too big. `_page` does not
return it at all.

### There is no 1000-record ceiling

This document used to claim the endpoint would not serve past offset 1000, and
`audit.py` bisected any window whose `total` exceeded it. Both halves were wrong,
and the combination was expensive: since `total` is never about the window,
*every* window bisected, all the way to a one-second floor — ~2¹⁷ leaves and a few
hundred thousand requests for a single day, with an alarming and untrue "records
are unreachable through this endpoint" logged at every leaf.

The premise was never true either. An unbounded offset walk against a live site
returned **23,516 distinct records** across 24 pages, no clamping, no repeats.
Nothing in Atlassian's Jira documentation states an offset cap; the widely-cited
"1000 record limitation" KB is
[Confluence's](https://support.atlassian.com/confluence/kb/how-to-fetch-audit-logs-via-rest-api-beyond-1000-record-limitation/),
a different product, and the
[Jira pagination thread](https://community.developer.atlassian.com/t/pagination-on-audit-record-rest-api-3-auditing-record/27241)
warns only that records *age out* under you (§24), not that offset stops serving.

A window is therefore just paged. No bisection, no ceiling, no minimum window.

### The one honest stopping condition is an empty page

Not `total`, which is a constant. Not a short page either: asking for
`limit=1000` does not oblige Jira to send 1000, and a server-side cap below the
limit is indistinguishable from the end of the window until you ask for the next
page and get nothing back. That costs one extra request per window and is the
only way to tell the two apart.

What *can* still go wrong is an offset that stops advancing — a clamp, or a page
served twice — which would either loop forever or report a fraction of a window as
all of it. `_sweep` holds the record ids it has seen in the window and raises
`AuditPagingStalled` on a page that adds none, the same shape as the
repeated-cursor guard in `client.paginate_token`. Detected on the ids, not assumed
from a number.

Windows still overlap at their seams (both bounds inclusive), so a record landing
exactly on one is written twice. That is the safe direction:
`silver_audit_records` keeps the newest row per record id. Tombstones are the one
thing de-duplicated inside the extractor, because a re-read delete would otherwise
be counted twice against `--max-deletes-per-run`.

## 24. Audit records expire

Site audit log retention is a setting, and its options are **1, 3 or 6 months**.
Older records are not archived somewhere slower — they are gone, and no query will
find them.

This is now the hard floor on delete detection. If ingestion stops for longer than
the retention period, the `ISSUE_DELETE` records covering that gap expire before
anything reads them, and those issues stay in `silver_issue_current` forever. There is no
sweep behind it any more to notice. Two consequences:

- treat a long ingestion outage as a data-correctness incident, not just a
  freshness one;
- if your site is on the 1-month setting, consider raising it. The pipeline reads
  a couple of days at a time, so retention is pure insurance.

`audit_initial_days` (default 30) bounds how far back a sweep with no watermark
reaches, which is what happens after `jira_sync_state` is cleared.

## 25. The audit log names issues by key, not id

`objectItem` on an `ISSUE_DELETE` record is `{"name": "UTS-3", "typeName":
"ISSUE_DELETE"}` — the issue **key**. Everything in this model is keyed on the
numeric **id** precisely because keys move (§11), so the two have to be joined up,
and the only place that mapping exists is the issue payloads in `bronze_issues`.

`AssociatedItemBean` does document an `id` field, and it is used when present, but
do not count on it: the observed shape for this event carries only the name.

Three things follow, and all of them are "do nothing", correctly:

- an issue **created and deleted between two runs** was never ingested, so the key
  resolves to nothing and there is no row to delete;
- an issue **moved and then deleted between two runs** is recorded under the key it
  had when it died, while bronze still holds the one it had before the move. It
  will not resolve, and it will not be deleted;
- a key that resolves to **two** ids — one issue left the project, a later one took
  the key it vacated — is refused rather than guessed at.

The first is benign. The second and third are counted in the run's stats and
logged; they are also the reason `objectItem.id` is preferred whenever Jira sends
it, since it sidesteps all three.

## 20. Concurrency

Two extractor runs overlapping would both read the same watermark and both
advance it, losing a window. The job sets `max_concurrent_runs: 1`, and
`state.advance` uses a `MERGE` that never moves a watermark backwards, so a task
retry is idempotent. The landing writer names files with the run id plus a random
suffix, so retries cannot collide on a filename either.
