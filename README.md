# Jira Cloud → Databricks bronze + silver (REST API)

Ingests Jira Cloud into a Unity Catalog `bronze` schema using the Jira REST API
directly, instead of the Lakeflow Connect managed Jira connector. Same table set
as [the managed connector's reference](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/jira-reference),
**plus `issue_changelog`**, which the managed connector does not give you — then a
silver layer on top that standardises the custom fields and reshapes the issue
family into plain, queryable columns.

| | |
|---|---|
| Platform | Databricks on AWS, Unity Catalog, serverless |
| Source | Jira Cloud, `https://<your-site>.atlassian.net` |
| Auth | Basic auth with an unscoped API token (`email:token`) |
| Transform | Lakeflow Declarative Pipelines, Python 3.12 |
| Deploy | Declarative Automation Bundle via the VS Code extension |
| Target | `<catalog>.bronze.*` — 30 raw + 30 curated + 33 `silver_*` |

---

## 1. Why the work is split the way it is

The single most important design decision: **HTTP extraction is a job task, the
transformation is a declarative pipeline.** They are not the same thing and
should not live in the same file.

A Lakeflow Declarative Pipeline is a *declarative graph*. The functions you
decorate are evaluated to build a plan, and the engine decides when and how often
to run them. That is exactly wrong for paginated HTTP with a stateful watermark:
you need "call this once, in order, and remember where you stopped", plus
independent retries and rate-limit backoff. Putting `requests` calls inside a
`@dp.table` function means side effects during graph planning, no control over
re-execution, and a full refresh that hammers Jira.

So: a serverless Python task talks to Jira and writes immutable files to a
Unity Catalog Volume. The pipeline then owns everything from the Volume onward,
where declarative really pays off — Auto Loader for exactly-once file intake,
`AUTO CDC` for upserts and deletes, automatic lineage, expectations, and
recompute-from-source whenever you change a projection.

Both tasks live in the **same Lakeflow job**, so operationally it is still one
pipeline you run and monitor. The transformation half is explained in full in
[docs/pipeline.md](docs/pipeline.md) — the three curated table patterns, refresh
semantics, and what is safe to prune.

```
                        ┌──────────────────────────────────────────┐
  Jira Cloud            │  Lakeflow job: jira-bronze-ingest        │
  <site>.atlassian.net  │  (serverless, hourly)                    │
        │               │                                          │
        │  REST         │   task 1: extract  (python_wheel_task)   │
        └──────────────►│      • /search/jql  (issues, closed win) │
                        │      • /changelog/bulkfetch              │
                        │      • /worklog/{updated,deleted,list}   │
                        │      • 22 reference endpoints            │
                        │      • /auditing/record  (best effort)   │
                        │            │                             │
                        │            ▼  gzipped NDJSON             │
                        │   /Volumes/<cat>/bronze/jira_raw/<entity>│
                        │            │                             │
                        │   task 2: publish  (pipeline_task)       │
                        └────────────┼─────────────────────────────┘
                                     ▼
                        ┌──────────────────────────────────────────┐
                        │  Lakeflow Declarative Pipeline           │
                        │                                          │
                        │  Auto Loader ─► bronze.raw_<entity>      │
                        │   (text + parse_json → VARIANT)          │
                        │        │                                 │
                        │        ├─ AUTO CDC SCD1 ─► bronze.issues │
                        │        ├─ latest-snapshot MVs ─► children│
                        │        └─ latest-run MVs ─► reference    │
                        │                  │                       │
                        │  conf/<env>.yml  ▼   the silver layer    │
                        │   custom field ─► silver_issue_current   │
                        │   mapping        silver_issue_scd2       │
                        │                  silver_issue_scd2_      │
                        │                            changelog     │
                        │                  + facts and dimensions  │
                        └──────────────────────────────────────────┘

  ┌──────────────────────────────────────────────────────────────┐
  │  Lakeflow job: jira-bronze-reconcile (serverless, daily)      │
  │  full id sweep → verify each suspect → write tombstones       │
  └──────────────────────────────────────────────────────────────┘
```

Silver lives in the **same pipeline**, second folder. It reads bronze tables, so
the reads create the dependency edges and the engine refreshes `issues` before
`silver_issue_current` before `silver_issue_change` — ordering for free, no
second job to keep in step. Full detail in [docs/silver.md](docs/silver.md).

### Why VARIANT everywhere

`raw_*` tables store the whole Jira object in a single `VARIANT` column, read as
text and parsed with `parse_json`. Jira instances have hundreds of custom fields
whose shapes change without warning; JSON schema inference would produce a
thousand-column table that breaks on the next `customfield_10123`. One fixed
schema, forever, and querying is still pleasant:

```sql
SELECT issue_key, payload:fields.customfield_10014::string AS epic_link
FROM   main.bronze.issues;
```

---

## 2. Repository layout

```
databricks.yml                       bundle root: variables, wheel artifact, targets
setup.sql                            one-time schema + volume + grants
pyproject.toml                       wheel definition, console scripts

conf/                                ← the per-environment custom field mapping
  dev.yml  uat.yml  prd.yml          canonical names → customfield_NNNNN, per project

resources/
  jira_lakehouse.job.yml             hourly ingest job + daily reconcile job
  jira_lakehouse.pipeline.yml        serverless declarative pipeline

src/jira_lakehouse/                  ← everything Python, one package
  naming.py                          {prefix}_<entity>_{suffix} table names
  specs.py                           declarative registry of the 22 reference tables

  extract/                           ← the wheel's job side: Jira → the Volume
    cli.py                           jira-extract / jira-reconcile entrypoints
    settings.py                      job params + secret resolution
    client.py                        HTTP: auth, throttle, retry, both paginations
    landing.py                       NDJSON envelope + staged writes to the Volume
    state.py                         watermark table, JQL timestamp rendering
    incremental.py                   issues, children, changelog, worklogs
    full.py                          walks the reference registry
    audit.py                         the audit log: best effort, raw table only
    reconcile.py                     delete detection

  silver/                            ← the silver vocabulary, importable, no spark
    fieldmap.py                      conf/<env>.yml: loading, precedence, SQL grammar
    schema.py                        the silver column set and the SCD2 change hash

  pipelines/bronze/                  ← the declarative pipeline, layer 1
    00_raw.py                        Auto Loader → raw_* streaming tables
    10_issues.py                     AUTO CDC SCD1 → bronze.issues
    20_issue_children.py             comments, links, watchers, field values,
                                     changelog, worklogs
    30_reference.py                  the 22 lookup tables

  pipelines/silver/                  ← the same pipeline, layer 2
    00_field_map.py                  resolved mapping + mapping-error tables
    10_issue_tables.py               issue_current (snapshot) + issue_scd2 (history)
    15_issue_scd2_changelog.py       the same history replayed from Jira's changelog
    20_issue_facts.py                changes, links, worklogs
    30_dimensions.py                 22 dimension views + a de-fanned sprint view

docs/
  pipeline.md                        how the declarative pipeline works, in depth
  silver.md                          the mapping file, the three issue tables, the facts
  jira-api-pitfalls.md               rate limits, consistency, timezones, gotchas
  queries.md                         how to query VARIANT + monitoring SQL
  local-dev.md                       edit loop, adding a table, before-PR checks
  scaling.md                         what to change as volume grows

tests/                               pure-Python, no Databricks or Jira needed
  test_client.py                     mock Jira: auth, 429 retry, 410, pagination
  test_registry_and_landing.py       reference coverage, timezones, envelope
  test_audit_log.py                  windows, offset paging, and a refused token
  test_reference_projection.py       reference projections, stamps, key types
  test_fieldmap.py                   mapping precedence, extract grammar, conf files
  test_table_naming.py               prefix/suffix across all eight pipeline modules
```

> **`pipelines/` is in the package but not in the wheel.** Those eight files are
> *executed* by the pipeline runtime as notebooks — `spark` is injected, there is
> no `__file__`, and the leading digits mean `import` could not reach them anyway.
> They live under `src/jira_lakehouse/` so all the Python is in one place, and
> `pyproject.toml` excludes them from the wheel so site-packages never holds a
> second, stale copy; `resources/jira_lakehouse.pipeline.yml` points the pipeline
> at the workspace files a deploy syncs. The wheel is installed into that same
> pipeline environment, which is how these files import `jira_lakehouse.naming`,
> `jira_lakehouse.specs` and `jira_lakehouse.silver.*` and keep the entity
> registry and the naming rules defined exactly once. Anything worth
> unit-testing therefore belongs in the wheel rather than here — which is the
> whole reason `naming.py`, `silver/fieldmap.py` and `silver/schema.py` exist as
> importable modules.
>
> **Nothing but pipeline sources goes in that directory.** The pipelines API only
> accepts a bare trailing `**` in a `libraries.glob` — a single asterisk anywhere
> in the path is rejected with `INVALID_PARAMETER_VALUE`, so the glob cannot be
> narrowed to `**/*.py` and every file under `pipelines/` is handed to the engine
> as a source. Documentation for it lives in
> [docs/local-dev.md](docs/local-dev.md).

> **Files renamed, resource identifiers not.** The paths above are all
> `jira_lakehouse` / `bronze`, but inside the YAML the bundle resource *keys* are
> still `jira_bronze_ingest`, `jira_bronze_reconcile` and `jira_bronze`, and the
> deployed names are still `jira-bronze-*`. That asymmetry is deliberate, not a
> half-finished rename. File names are local — `databricks.yml` includes
> `resources/*.yml` by glob, so moving a file changes nothing. A resource *key*
> is the deployed identity: change it and the next `bundle deploy` **destroys and
> recreates** that resource, which for the pipeline means losing its Auto Loader
> checkpoints and rebuilding every table. Rename those only as a deliberate
> migration.

---

## 3. One-time setup

**a. Jira API token.** In Jira, *Profile → Security → Create and manage API
tokens → Create API token*. Unscoped, so it inherits the creating user's
permissions — that user's project visibility *is* your ingestion scope. Use a
dedicated service account with Browse Projects on everything you want, not a
person's account. If the token owner leaves, the pipeline stops.

**b. Databricks secrets.**

```bash
databricks secrets create-scope jira
databricks secrets put-secret jira jira-email      --string-value "svc-jira@example.com"
databricks secrets put-secret jira jira-api-token  --string-value "ATATT3xFfGF0..."
```

**c. Schema and volume.** Run `setup.sql` in a SQL editor (edit the catalog and
principal names first).

**d. Local tooling.**

```bash
pip install build databricks-sdk
```

---

## 4. Deploy from VS Code

1. Install the **Databricks** extension, then *Databricks: Configure* and pick
   your workspace + auth profile.
2. Open this folder. The extension detects `databricks.yml` and shows the
   **Bundle Resource Explorer**.
3. Set your values in `databricks.yml` under `variables` — at minimum
   `jira_site_url`, `catalog`, `alert_email`.
4. Pick the target (`dev` by default) in the extension's status bar, then
   **Deploy Bundle**. Equivalent CLI:

   ```bash
   databricks bundle validate -t dev
   databricks bundle deploy   -t dev
   ```

5. In the Resource Explorer, run `jira_bronze_ingest`. Or:

   ```bash
   databricks bundle run jira_bronze_ingest -t dev
   ```

`dev` mode prefixes resource names with your username and force-pauses schedules,
so a dev deploy cannot collide with prod. Promote with `-t uat`, then `-t prod`.

Each target also picks the custom field mapping the silver layer standardises
with — `field_map_env` selects `conf/dev.yml`, `conf/uat.yml` or `conf/prd.yml`.
Deploying `prod` against a UAT site would standardise every canonical column
against the wrong field numbers, so the file declares its own environment and the
pipeline cross-checks it.

> The first run starts the backfill and may well not finish it. Work is chunked
> into check-pointed windows, so if the job's `timeout_seconds` cuts the run
> short, each subsequent scheduled run resumes where it left off. A few years of
> history typically converges overnight. See
> [§6](#6-how-incremental-works-and-how-backfill-works) and
> [docs/scaling.md](docs/scaling.md).

---

## 5. What lands in `bronze`

Three tiers, all in `bronze` as required, told apart by name.

**`raw_<entity>` (30 streaming tables)** — append-only, every payload ever
landed, `VARIANT` + envelope. This is your replay buffer and your audit trail.
Never truncate it casually: it is what lets you re-derive every curated table
without calling Jira again.

**Curated tables (29)** — the ones you query.

| Table | Model | Notes |
|---|---|---|
| `issues` | SCD1 via `AUTO CDC` | keyed on numeric issue **id** |
| `issue_changelog` | latest snapshot per issue | one row per changed field per transition — *extra vs. the managed connector* |
| `issue_comments` | latest snapshot per issue | body kept as ADF `VARIANT` |
| `issue_field_values` | latest snapshot per issue | one row per populated system/custom field |
| `issue_links` | latest snapshot per issue | |
| `issue_watchers` | latest snapshot per issue | only fetched when `watchCount > 0` |
| `issue_worklogs` | SCD1 + cascade | real deletes from `/worklog/deleted` |
| `projects`, `boards`, `sprints`, `project_board`, `project_components`, `version`, `project_categories`, `project_roles`, `project_role_actor`, `project_permissions`, `permission_schemes`, `security_schemes`, `security_level`, `issue_fields`, `issue_types`, `status`, `status_category`, `priority`, `resolutions`, `users`, `user_group`, `application_roles` | full refresh, latest run wins | 22 tables from the declarative registry in `specs.py`; each names the fields its own endpoint returns, and keeps `payload` for the rest |

**`silver_*` (30 tables)** — standardised and reshaped for querying. Custom field
numbers are resolved out of the way by `conf/<env>.yml`, so a query written
against UAT still works in production. Silver stops at "one row per thing that
happened": aggregation and the definitions it needs are gold's job.

| Table | Grain | |
|---|---|---|
| `silver_issue_current` | one row per issue | system fields + canonical custom fields + bronze's verbatim `payload` |
| `silver_issue_scd2` | one row per distinct tracked state we **observed** | which columns count as a change is configurable, `*` for all |
| `silver_issue_scd2_changelog` | one row per distinct tracked state Jira **recorded** | the same shape, replayed from the changelog, so changes between runs are versions too; fewer columns, because the changelog covers fewer |
| `silver_issue_change` | one changelog item | classified, with dates and numbers parsed — status transitions, sprint moves and scope changes all live here |
| `silver_issue_link` | one directed link | `relationship` reads as a sentence, with the issue as subject |
| `silver_issue_worklog` | one worklog entry | logged effort with the issue's dimensions on it |
| `silver_field_mapping`, `silver_field_mapping_error` | | what the mapping resolved to, and what is wrong with it |
| `silver_projects`, `silver_status`, … | | 22 dimension views over the reference tables |

Tables can be renamed — `{prefix}_<entity>_{suffix}` — via three independent pairs
in `databricks.yml`: `bronze_table_prefix`/`_suffix` for the curated tables
(empty by default), `raw_table_prefix`/`_suffix` for the landing tables
(`raw` by default, which is the only reason they are called `raw_issues` — set it
to `landing` and they are `landing_issues`), and `silver_table_prefix`/`_suffix`
(`silver` by default). The defaults reproduce exactly the names above. They are
three pairs and not one because the renames cost wildly different amounts:
renaming the landing tables resets the Auto Loader checkpoints and re-reads the
whole Volume, and you rarely want that just to namespace the tables people query.
Read [docs/pipeline.md §5.5](docs/pipeline.md) before changing any of them: the
pipeline drops tables it no longer defines, so a rename retires the old names
and their data.

One combination is refused up front. All three layers share a schema and overlap
on entity names — silver's dimension views reuse the 22 reference names verbatim —
so clearing `silver_table_prefix`, or `raw_table_prefix` without setting a curated
prefix, would publish two datasets under one name. The pipeline says so, naming
the setting.

**`raw_audit_log` — landing layer only.** One entity is deliberately published no
further: Jira's own audit log, `/rest/api/3/auditing/record`, landed incrementally
into `raw_audit_log` with no curated table and no silver view. Three reasons. It
needs the **Administer Jira** global permission, which nothing else here does, so
on a lot of sites it is legitimately empty — and a curated table nobody can fill
invites queries that silently return nothing. Nothing joins to it: audit records
are about configuration and people, not issues. And the questions people bring to
it are ad-hoc — "who changed this permission scheme, and when" — rather than a
projection worth freezing into columns. Query the payload, newest row per record:

```sql
SELECT payload:created::timestamp          AS created_at,
       payload:summary::string             AS summary,
       payload:authorAccountId::string     AS author_account_id,
       payload:objectItem.name::string     AS object_name,
       payload:changedValues               AS changed_values
FROM   (SELECT *, row_number() OVER (PARTITION BY _key ORDER BY _seq DESC) AS rn
        FROM   main.bronze.raw_audit_log)
WHERE  rn = 1
ORDER  BY created_at DESC;
```

A token without the permission is logged and skipped — the run carries on and
publishes issues as usual, and the table stays empty rather than the job failing.
See [§9](#9-runbook) for how to tell "empty" from "refused".

Plus `jira_sync_state` — the extractor's watermark table. Owned by the extractor,
not the pipeline, so a pipeline full refresh does not silently trigger a backfill.

SCD2 history on issues comes in two flavours, both driven by the same
configurable tracked-column set — see [docs/silver.md §4](docs/silver.md).
`silver_issue_scd2` is what we observed, at extraction granularity;
`silver_issue_scd2_changelog` replays Jira's own changelog into the same shape,
so a change that happened between two runs is a version there and is invisible on
the first. Bronze deliberately stays SCD1: one current row per issue is what every
child table semi-joins for cascade deletes, and what `reconcile.py` compares
against.

---

## 6. How incremental works — and how backfill works

Each run reads a **closed window**:

```
updated >= <last_watermark - lookback>  AND  updated <= <run_start, floored to the minute>
ORDER BY created ASC
```

Four decisions are packed into that, and each one is load-bearing:

- **Closed upper bound.** Without it, issues updated *while you are paging* keep
  entering the result set and cursor pagination skips rows. It also gives an
  unambiguous value to checkpoint — `run_start`, not "the largest `updated` I
  happened to see".
- **`ORDER BY created ASC`.** `created` is immutable. Sorting by `updated` means
  sorting by the column you are filtering on and mutating, so rows move
  underneath the cursor mid-scan.
- **The `lookback` overlap** (default 90 min) re-reads recent data every run.
  Jira's search index is eventually consistent, so an issue updated at 09:59 may
  not be searchable at 10:00. Re-reading is free because the pipeline is
  idempotent — `AUTO CDC` on the natural key.
- **Watermarks are stored in a Delta table**, not a file, so retries are
  idempotent (`MERGE`) and you can inspect the state when something looks off:

  ```sql
  SELECT * FROM main.bronze.jira_sync_state ORDER BY entity;
  ```

Worklogs are the exception: `/worklog/updated` and `/worklog/deleted` take an
epoch-millis `since`, so they get their own watermarks and their own real delete
feed. Both are check-pointed **per page**, and they run *before* issues so a huge
issue backfill cannot starve them.

The audit log uses the same closed windows and its own watermark, for a different
reason: that endpoint pages by `offset` and answers newest first, so an open-ended
read shifts every row down as records arrive. Its *first* run reaches back
`--audit-log-initial-days` (365) rather than to the beginning of history, because
Jira Cloud discards audit records after a plan-dependent retention period measured
in months and older windows can only come back empty. It also runs before issues,
and it cannot fail the run.

### Backfill

A from-the-beginning load is the same machinery, just more windows. The span is
split into `backfill_chunk_days` chunks and **the watermark advances after each
one**, so a run that gets killed — by `timeout_seconds`, a 5xx storm, anything —
keeps everything it finished. The next run resumes from there and the backfill
converges over several runs. Nothing stops the run on a clock: it works through
every window it planned, for as long as the job allows.

Landed rows are flushed to the Volume *before* each check-point, so the watermark
can never claim a window whose rows are still buffered in memory. Without that,
a hard kill would advance the watermark past issues that never landed.

This is load-bearing, not a nicety. Check-pointing once at the end of the run
would mean the job's own `timeout_seconds` kills a large backfill mid-scan, the
watermark never moves, and the next run starts from the beginning again. It would
never complete, and it would look like it was working.

With `initial_load_from` empty, the first run also asks Jira for its oldest issue
and anchors there rather than at the hard 1990 floor — the difference between
planning ~440 mostly-empty windows and ~38 real ones. In steady state the whole
span is a couple of hours, so it collapses to exactly one window and behaves like
a plain incremental sync.

Track it with `notes` in `jira_sync_state`, which carries `window=<from>..<to>
(7/37)`.

---

## 7. How deletes work

This is the hardest part of the system, so it gets its own section.

Jira Cloud has **no "issues deleted since X" endpoint**. Webhooks would solve it
but need a public HTTPS receiver, which we do not have. So deletes are found by
reconciliation — and reconciliation has one very sharp edge.

### Jira refuses to tell you *why* an issue is missing

`GET /rest/api/3/issue/{id}` returns **404 "Issue does not exist or you do not
have permission to see it."** for all of:

- the issue was deleted;
- the token lost Browse Projects on that project;
- an issue security scheme now excludes the token's account;
- the token was revoked or expired;
- it is a JSM issue and the account lost agent access.

The conflation is deliberate — a 403 would leak the fact that the issue exists.
**A per-issue probe therefore cannot distinguish deletion from permission loss.**
Any design that treats 404 as "deleted" will erase a project's history the first
time somebody edits a permission scheme, and will do it silently.

### So we decide at the project level, then wait

Permission changes happen at a granularity we *can* observe — a project, a role, a
security scheme. Four layers:

**1. Sweep per project.** `project = "ABC" ORDER BY created ASC` with
`fields: ["id"]`, 1000 ids per page. Bounded JQL (which enhanced search wants
anyway) and it tells us that project's live population.

**2. Guard per project, not globally.** If a project's live count drops below 80%
of what bronze holds, that is a permission or configuration change — skip it and
alert. A global check cannot catch this: losing one project out of ten is a 10%
drop, nowhere near any sane global threshold, and every issue in it would be
tombstoned.

**3. Skip what we cannot see.** A project absent from `/project/search` is either
deleted or hidden, and we cannot tell which, so we do nothing. Same for a sweep
that errors — "I could not look" is never read as "there is nothing there".

**4. Quarantine.** An issue must be missing on `delete_confirm_runs` (default 2)
*consecutive* runs before it is tombstoned. Index lag, an in-flight move and a
brief permission blip all resolve within a run; a real deletion does not. This is
what keeps the residual single-issue cases — an issue security level applied to
one ticket — from being destructive.

Before tombstoning we also check the **global** live set: an issue missing from
its recorded project has usually moved, not died, and we swept every project
anyway so the check is free.

### After that

**Tombstones** are ordinary landed records with `_op = "D"`, so `apply_as_deletes`
in `AUTO CDC` turns them into real row removals. Because the sequence is
extraction order, a false positive **self-heals**: the next incremental run
re-lands the issue with a higher sequence and it comes back.

**Cascade deletes** are declarative. Every child table `leftsemi`-joins
`bronze.issues`, so when an issue disappears its comments, links, watchers, field
values, changelog and worklogs go with it. No triggers, no cleanup job.

**Child deletes** (a comment removed while the issue lives) need no API support at
all. Every time we touch an issue we re-land its *entire* child collection stamped
with the run sequence, and the curated table is "the rows from the highest
sequence for that issue". A deleted comment is simply absent from the newest
snapshot.

**Issue moves** are handled by not handling them. A move changes the key but keeps
the numeric id, and every table is keyed on the id — so a move is just an update.

**Reference data deletes** are free: those entities are re-read in full every run,
and the curated view is "the newest run's rows".

**Worklogs** are the one child with a real delete feed (`/worklog/deleted`), so
they use it directly rather than inferring.

## 8. Jira API pitfalls

The full list, with what the code does about each, is in
**[docs/jira-api-pitfalls.md](docs/jira-api-pitfalls.md)**. The three that bite
hardest:

1. **`/rest/api/3/search` is gone** — it returns `410`. Only
   `/rest/api/3/search/jql` exists, it defaults to returning *only* `id` unless
   you pass `fields`, and there is no `total` any more, only `nextPageToken`.
2. **JQL date literals are evaluated in the token owner's timezone**, not UTC and
   not the site default. If your service account sits in `Asia/Singapore` and you
   pass a UTC watermark, every window is silently shifted eight hours. We read
   `/rest/api/3/myself` and render watermarks in that zone.
3. **Timestamps in payloads are offset-local**, e.g.
   `2026-07-30T09:15:22.123+0800`. Cast them with the offset
   (`yyyy-MM-dd'T'HH:mm:ss.SSSZ`) or every timestamp in bronze is wrong by the
   offset.

---

## 9. Runbook

**Force a full backfill of the issue family**

```sql
DELETE FROM main.bronze.jira_sync_state
WHERE entity IN ('issues','issue_worklogs','issue_worklogs_deleted');
```
Then run `jira_bronze_ingest`. It re-discovers the origin and works through the
windows over several runs. The raw tables keep the old records; `AUTO CDC` upserts
over them, so nothing is lost in the meantime.

**Backfill looks stuck**
Check that the watermark is actually moving:
```sql
SELECT watermark_utc, rows_landed, notes FROM main.bronze.jira_sync_state
WHERE entity = 'issues';
```
`notes` shows `(7/37)`. If the watermark advances every run, it is converging —
just slowly; raise `backfill_chunk_days`, or raise the job's `timeout_seconds` to
give each run more room. If it does *not* advance, the first window is too large
to finish before the job timeout kills the run: drop `backfill_chunk_days` to 7
or 1.

**Rebuild curated tables without touching Jira**
Full refresh the pipeline. Curated and silver tables rebuild from `raw_*`; a full
refresh of `raw_*` itself re-reads every file in the Volume. No pipeline action
ever calls Jira. Details and the pruning trap:
[docs/pipeline.md §7](docs/pipeline.md).

**A silver canonical column is NULL**

```sql
SELECT severity, check_name, canonical_name, project_key, field_id, message
FROM   main.bronze.silver_field_mapping_error WHERE severity = 'error';
```
Empty is the healthy state. `unknown_field_id` means the mapping names a field
this Jira site does not have — almost always an id carried over from another
environment when a conf file was copied. NULL in *one* project is usually rule 2
doing its job; `silver_field_mapping` says so, with `resolution = 'shadowed'` and
the name of the canonical field that claimed the id. Full triage in
[docs/silver.md §10](docs/silver.md).

**Adding a custom field to silver**
One entry in **all three** `conf/*.yml`, each with that environment's own field
id. Then `python tests/test_fieldmap.py`, deploy, and full-refresh the three issue
tables — they rebuild from bronze and the landing tables with no Jira calls. The names must match across the three files, and the test enforces
that: a canonical name in one and not another is a column that appears and
disappears with the deploy target.

**Reconcile skipped projects**
Expected and protective — check `notes` in `jira_sync_state` for
`issues_reconcile`, which carries the full stat block. `projects_skipped_ratio`
or `projects_skipped_invisible` above zero means the token's visibility changed.
Check, in order: is the token still valid; did the service account lose Browse
Projects; was an issue security scheme added; was a project archived (we pass
`status=live,archived`, so archiving alone is not the cause). Nothing was deleted
for those projects — fix the permission and the next run proceeds normally.

**Reconcile fails with "cannot read … this is not a first run"**
It is refusing to reconcile against a table it cannot see, rather than reporting
zero deletes it never looked for. Two causes. Either the pipeline has genuinely
never published `issues` — check the pipeline ran at all — or the extractor and
the pipeline disagree about the table's *name*, which happens when
`bronze_table_prefix` / `bronze_table_suffix` are set in the pipeline but the
reconcile task was not given the matching `--bronze-table-prefix` /
`--bronze-table-suffix`. A bundle deploy wires both from the same variables, so
this only bites hand-rolled job definitions. The error message quotes the name it
resolved; compare it with what is actually in the schema.

**`raw_audit_log` is empty**
Two different situations, and the run log tells them apart in one line. A
`WARNING` naming `401`/`403`/`404` means the token was **refused**: the endpoint
needs the *Administer Jira* global permission, which nothing else in the extractor
does, so grant it to the service account (or pass `--audit-log=false` in the job
task to stop asking). No warning and `audit log: 0 record(s)` means the site
genuinely logged nothing in the window. The watermark tells you the feed is alive
either way — a refusal never advances it:

```sql
SELECT watermark_utc, rows_landed, notes FROM main.bronze.jira_sync_state
WHERE entity = 'audit_log';
```

Nothing here can fail the job: audit records are a side feed, so a refusal, a 5xx
or anything unforeseen is logged and skipped while issue ingestion continues. That
is also why the table is not curated — see [§5](#5-what-lands-in-bronze). Records
older than your plan's audit retention were never available; raising
`--audit-log-initial-days` buys empty windows, not history.

**Something is stuck in the delete quarantine**
```sql
SELECT * FROM main.bronze.jira_delete_quarantine ORDER BY consecutive_misses DESC;
```
Rows here are missing from their project's sweep but not yet confirmed deleted.
A large, growing count with no tombstones usually means an issue security scheme
is hiding issues one at a time rather than at project level.

**Rate-limited (`429`) repeatedly**
Lower `requests_per_second` in `databricks.yml`. The client already obeys
`Retry-After` and backs off exponentially with jitter, so sustained 429s mean the
steady-state rate is too high, usually during a first backfill. See
[docs/scaling.md](docs/scaling.md).

**Extractor succeeded, pipeline shows no new rows**
Check the file landed: `LIST '/Volumes/<cat>/bronze/jira_raw/issues/'`. Files are
written to `_staging/` first and moved, and Auto Loader only matches
`*.jsonl.gz`, so a partially written file is never read.

**"How do I query this?" / "is it actually running?"**
See [docs/queries.md](docs/queries.md) — VARIANT access patterns, ADF text
extraction, a cycle-time query off `issue_changelog`, plus the freshness,
delete-audit and rate-limit checks worth bookmarking.

**Costs look high**
`issue_field_values` and `issue_changelog` are materialized views over full raw
history and can recompute rather than update incrementally. That is the main
lever — see [docs/scaling.md](docs/scaling.md).

---

## 10. Developing on it

[docs/local-dev.md](docs/local-dev.md) covers the edit loop. The one thing worth
knowing up front: the extractor runs on your laptop, the pipeline does not. Use
the pipeline's **Validate** button for graph errors, and iterate on VARIANT
projections in a SQL editor against `raw_issues` rather than through pipeline runs.

Adding a reference table is one line in `specs.py` — `00_raw.py`,
`30_reference.py` and silver's `30_dimensions.py` all iterate the registry. The
new table starts on a generic `id`/`name`/`description` projection; give it real
columns with a `REFERENCE` entry in `30_reference.py`.

The silver half is the exception to "pipeline code cannot run locally": the
mapping file, its precedence rules and the whole `extract` grammar are ordinary
Python in the wheel, so `python tests/test_fieldmap.py` exercises them in a
second without a workspace.

---

## 11. Known limitations

- **Attachments** are captured as metadata inside `issues.payload` only; binaries
  are not downloaded.
- **`issue_watchers` costs one request per watched issue.** There is no bulk
  watchers endpoint. If you do not need it, delete the entry from
  `CHILDREN` in `20_issue_children.py` and the `_emit_watchers` call.
- **`changelog/bulkfetch` returns full history** for each requested issue, not
  just recent entries. Cheap for normal issues, heavy for a five-year-old ticket
  with 800 transitions. We only request it for issues that changed, and dedupe on
  the composite key.
- **Comment `total`-based top-up** does one extra paginated call per issue with
  more comments than the search response returned (typically >20).
- **Sub-minute freshness is not achievable** — JQL has minute resolution and the
  search index is eventually consistent. Hourly is the honest target.
- **The audit log is only as complete as the token and the plan allow.** Without
  *Administer Jira* it is empty, and Jira Cloud discards audit records after a
  plan-dependent retention period, so it can never be a full history of the site.
  It also stops at `raw_audit_log` on purpose — no curated table, no silver view.
- **`silver_issue_scd2` is *observed* state history**, at extraction granularity.
  Two changes to a tracked column between hourly runs produce one version, not
  two. `silver_issue_scd2_changelog` is the same shape replayed from Jira's own
  changelog and does show both, at the cost of publishing only the columns Jira
  keeps history for — no `payload`, no comment/watch/vote counts, no rollups. Use
  `silver_issue_change` when the question is about the change rather than the
  state.
- **No gold layer yet.** Silver stops at "one row per thing that happened", which
  is the last point at which the facts are unambiguous. Cycle time, sprint
  commitment and epic rollups each need a definition somebody owns, so they go in
  gold; they are sketched in [docs/silver.md §10](docs/silver.md).
