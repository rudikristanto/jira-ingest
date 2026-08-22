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
| 14 | Custom field schema drift | VARIANT, no inference | `bronze/00_landing.py` |
| 15 | Token permissions define the dataset | dedicated service account, documented | README §3 |
| 16 | Endpoints unavailable on some sites/plans | per-spec tolerated status codes | `specs.FullSpec.tolerate` |
| 17 | Archived projects look like deletions | `status=live,archived` | `specs.SPECS` |
| 18 | ADF bodies are documents, not strings | keep as VARIANT | `silver_issue_current.payload` |
| 19 | Concurrent runs corrupt watermarks | `max_concurrent_runs: 1` + `MERGE` | job YAML, `state.advance` |
| 20 | `/auditing/record` caps at 1000 and has no cursor | bounded windows, bisected on overflow | `audit._sweep` |
| 21 | Audit records expire (1, 3 or 6 months) | an outage past retention loses those deletes | README §7 |
| 22 | The audit log names the issue by *key* | resolve against `bronze_issues`, newest payload wins | `audit._issue_id` |

---

## 1–3. The search API migration

`GET/POST /rest/api/3/search` (and the `/2` and `/latest` twins) **has been
removed** and now returns `410 Gone`. The only issue search endpoint is
`/rest/api/3/search/jql`. Three behaviour changes trip people up:

- **`fields` is mandatory in practice.** The old endpoint defaulted to
  `*navigable`; the new one returns only `id` unless you ask. We pass `*all`
  because the issue payload is the record of every system and custom field.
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
(§15), and everything §20–22 below describes.

## 14. Custom field drift

A Jira instance typically carries 200–600 custom fields, and `customfield_10123`
can hold a string on one issue and an object on another. Schema inference on that
produces a wide, brittle table. `bronze_*` therefore stores the whole issue object
as `VARIANT` and lets each silver column name the sub-path it reads, so a field
that changes shape costs one NULL column rather than a failed update.

`issuelinks` and `labels` come back complete in a `*all` search response, so the
child tables built from them are complete too; `watches` gives only a count, which
is why watchers need their own request.

Use `silver_issue_fields` to map `customfield_*` ids to human names.

## 15. The token defines the dataset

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

## 16. Not every endpoint exists on every site

Kanban boards without a sprint feature return `400`/`404` from the sprint
endpoint. Sites without Jira Software have no `/rest/agile` at all. Sites on
certain plans reject `/issuesecurityschemes`. Every `FullSpec` declares which
status codes are expected and survivable (`tolerate`), so a partial permission set
degrades gracefully instead of failing the whole run.

## 17. Archived is not deleted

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

## 18. Rich text is a document

Descriptions, environments and rich-text custom fields come back as Atlassian
Document Format — a nested JSON tree, not a string. `::string` on one gives you
JSON text, not prose. They stay `VARIANT` inside `payload`; flatten to plain text
in silver with `extract: "adf_text($)"`, where you can pick a strategy, rather
than guessing at bronze.

## 19. Concurrency

Two extractor runs overlapping would both read the same watermark and both
advance it, losing a window. The job sets `max_concurrent_runs: 1`, and
`state.advance` uses a `MERGE` that never moves a watermark backwards, so a task
retry is idempotent. The landing writer names files with the run id plus a random
suffix, so retries cannot collide on a filename either.

## 20. The audit log will not page past 1000 records

`GET /rest/api/3/auditing/record` takes `offset` and `limit` — and then refuses to
hand over more than **1000 records** for one query. There is no `nextPageToken` to
fall back on, so a window holding more than the ceiling has records in it that no
amount of paging will reach; you must ask a narrower question instead.

The only lever is the window. Every sweep is bounded by `from`/`to`, and a window
that comes back **filled to the ceiling** is bisected and re-read as two halves,
as many times as it takes. A window that comes back short was complete, and costs
nothing.

### `total` counts the whole site, whatever `from`/`to` say

The response carries a `total`, and it is the obvious thing to decide on. It is
also wrong: the bounds filter the `records` correctly and are then **ignored by
the count**, which always reports the size of the site's entire audit log
([community report](https://community.atlassian.com/forums/Jira-questions/Filtering-the-Audit-Log-via-API/qaq-p/2359059)).

On any site older than a few weeks that number sits permanently above 1000, so
`total > 1000` is not "this window is too big", it is a constant. A sweep that
splits on it splits *every* window, and keeps splitting, because halving a window
never moves a number that was never about the window — all the way down to the
`MIN_WINDOW` floor. One day at that floor is ~2¹⁷ leaves and a few hundred
thousand requests to collect a handful of records, with an alarming and untrue
"records are unreachable through this endpoint" logged at every leaf.

So the split decision reads **how many records were actually handed over**, which
is the only honest count available, and `_page` does not return `total` at all.

A quieter version of the same trap: asking for `limit=1000` does not oblige Jira
to send 1000. A page shorter than the limit is not the end of the window either,
so `_page_through` stops on an *empty* page — costing one extra request per
window, and immune to a server-side cap below what we asked for.

The bisection halves share their seam, and both bounds are inclusive, so a record
landing exactly on one is written twice; so is everything the ceiling page landed
before the window was found to be over the ceiling. That is the safe direction:
`silver_audit_records` keeps the newest row per record id. Tombstones are the one
thing de-duplicated in the extractor, because a re-read delete would otherwise be
counted twice against `--max-deletes-per-run`.

Sub-second bounds only mean anything if they are *sent*: `audit_timestamp` renders
real milliseconds, because zeroing them would render both halves of a sub-second
split as the same query and the recursion would keep splitting a request that had
stopped changing.

## 21. Audit records expire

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

## 22. The audit log names issues by key, not id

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

