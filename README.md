# Jira Cloud → Databricks bronze + silver (REST API)

Ingests Jira Cloud into a Unity Catalog `bronze` schema using the Jira REST API
directly, instead of the Lakeflow Connect managed Jira connector. It lands the
issue spine, its links and watchers, the 22 reference entities from
[the managed connector's reference](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/jira-reference),
and the Jira audit log — then a silver layer that standardises the custom fields
and reshapes the issue family into plain, queryable columns.

| | |
|---|---|
| Platform | Databricks on AWS, Unity Catalog, serverless |
| Source | Jira Cloud, `https://<your-site>.atlassian.net` |
| Auth | Basic auth with an unscoped API token (`email:token`) |
| Transform | Lakeflow Declarative Pipelines, Python 3.12 |
| Deploy | Declarative Automation Bundle via the VS Code extension |
| Target | `<catalog>.bronze.*` — 26 `bronze_*` + 30 `silver_*` |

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
[docs/pipeline.md](docs/pipeline.md) — the four table patterns, refresh
semantics, and what is safe to prune.

> **Deploying the SCD2 sequencing change?** Read
> [docs/scd2-sequencing.md](docs/scd2-sequencing.md) first. Both issue tables need
> a full refresh, a tombstone is now terminal, and one recovery path in §9 no
> longer works.

```
                        ┌──────────────────────────────────────────┐
  Jira Cloud            │  Lakeflow job: jira-lakehouse-ingest     │
  <site>.atlassian.net  │  (serverless, hourly)                    │
        │               │                                          │
        │  REST         │   task 1: extract  (python_wheel_task)   │
        └──────────────►│      • /search/jql  (issues, closed win) │
                        │      • /issue/{id}/watchers              │
                        │      • /auditing/record  (deletes, last) │
                        │      • 22 reference endpoints            │
                        │            │                             │
                        │            ▼  gzipped NDJSON             │
                        │   /Volumes/<cat>/bronze/jira_raw/<entity>│
                        │            │                             │
                        │   task 2: publish_bronze (pipeline_task) │
                        │   task 3: publish_silver (pipeline_task) │
                        └────────────┼─────────────────────────────┘
                                     ▼
                        ┌──────────────────────────────────────────┐
                        │  Lakeflow Declarative Pipeline           │
                        │                                          │
                        │  Auto Loader ─► bronze_<entity>          │
                        │   (text + parse_json → VARIANT)          │
                        │   append-only, every payload ever landed │
                        │        │                                 │
                        │  conf/<env>.yml  the silver layer        │
                        │   custom field   │                       │
                        │   mapping        ├─ AUTO CDC SCD1 ─►     │
                        │        │         │    silver_issue_      │
                        │        └────────►│      current (spine)  │
                        │                  ├─ latest snapshot ─►   │
                        │                  │    link + watcher     │
                        │                  ├─ latest run ─►        │
                        │                  │    22 dimensions      │
                        │                  ├─ newest per id ─►     │
                        │                  │    silver_audit_      │
                        │                  │      records          │
                        │                  └─ AUTO CDC SCD2 ─►     │
                        │                       silver_issue_scd2  │
                        └──────────────────────────────────────────┘
```

One job, not two. Issue deletes used to need a second, daily job that swept every
project's live issue ids and diffed them against what had been ingested; the audit
log reports deletions directly, so that job is gone.
[§7](#7-how-deletes-work) is the whole story, and it is worth reading before
anything else here.

**Bronze and silver are two pipelines**, one per layer, in one job. Splitting
them is what makes "Full refresh all" on silver — the common one, since every
`conf/<env>.yml` edit needs it — unable to touch the landing layer, and stops a
silver configuration error from halting bronze ingestion. The price is that the
engine can no longer derive the ordering across the boundary, so the job runs
`publish_bronze` before `publish_silver`. Full detail in
[docs/silver.md](docs/silver.md) and
[docs/pipeline.md §7](docs/pipeline.md).

### Why VARIANT everywhere

`bronze_*` tables store the whole Jira object in a single `VARIANT` column, read
as text and parsed with `parse_json`. Jira instances have hundreds of custom
fields whose shapes change without warning; JSON schema inference would produce a
thousand-column table that breaks on the next `customfield_10123`. One fixed
schema, forever — and silver carries that same `payload` through, so the escape
hatch is still there after standardisation:

```sql
SELECT issue_key, payload:fields.customfield_10014::string AS epic_link
FROM   main.bronze.silver_issue_current;
```

---

## 2. Repository layout

```
databricks.yml                       bundle root: variables, wheel artifact, targets
setup.sql                            one-time schema + volume + grants
pyproject.toml                       wheel definition, console scripts

conf/                                ← the per-environment custom field mapping
  dev.yml  uat.yml  prd.yml          canonical names → customfield_NNNNN, per project and window

restatement/                         ← the per-environment value corrections. Optional
  dev.yml  uat.yml  prd.yml          "this column held the wrong value; here is the right one"

resources/
  jira_lakehouse.job.yml             the hourly ingest job: extract -> bronze -> silver
  jira_lakehouse.bronze.pipeline.yml the Volume -> bronze_*
  jira_lakehouse.silver.pipeline.yml bronze_* -> everything you query

src/jira_lakehouse/                  ← everything Python, one package
  naming.py                          {prefix}_<entity>_{suffix} table names
  specs.py                           declarative registry of the 22 reference tables

  extract/                           ← the wheel's job side: Jira → the Volume
    cli.py                           the jira-extract entrypoint
    settings.py                      job params + secret resolution
    client.py                        HTTP: auth, throttle, retry, both paginations
    landing.py                       NDJSON envelope + staged writes to the Volume
    state.py                         watermark table, JQL timestamp rendering
    incremental.py                   the issue search, and the children in it
    full.py                          walks the reference registry
    audit.py                         the audit log, and the deletes read out of it

  silver/                            ← the silver vocabulary, importable, no spark
    fieldmap.py                      conf/<env>.yml: loading, precedence, SQL grammar
    restatement.py                   restatement/<env>.yml: scoped value corrections
    schema.py                        the silver column set and the SCD2 change hash
    reference.py                     one column list per dimension view
    sources.py                       how silver reads bronze: the three "current" rules

  pipelines/bronze/                  ← pipeline 1 of 2, layer 1
    00_landing.py                    Auto Loader → bronze_* streaming tables.
                                     The whole layer; there is nothing else here.

  pipelines/silver/                  ← pipeline 2 of 2, layer 2
    00_field_map.py                  resolved mapping + mapping-error tables
    05_restatement.py                the value corrections, and what each one reached
    10_issue_tables.py               issue_current (AUTO CDC SCD1) + issue_scd2 (SCD2)
    20_issue_children.py             links and watchers, at child grain
    30_dimensions.py                 22 dimension views + a de-fanned sprint view
    40_audit.py                      the audit log, deduped per record id

docs/
  pipeline.md                        how the declarative pipeline works, in depth
  silver.md                          the mapping file, restatements, the two issue tables
  extract-syntax.md                  conf/<env>.yml `extract`: every Jira value shape
  jira-api-pitfalls.md               rate limits, consistency, timezones, gotchas
  queries.md                         how to query VARIANT + monitoring SQL
  local-dev.md                       edit loop, adding a table, before-PR checks
  scaling.md                         what to change as volume grows

tests/                               pure-Python, no Databricks or Jira needed
  test_client.py                     mock Jira: auth, 429 retry, 410, pagination
  test_registry_and_landing.py       the entity set, timezones, envelope
  test_reference_projection.py       dimension projections, stamps, key types
  test_child_projection.py           per-issue projections, aliases, the audit tail
  test_fieldmap.py                   mapping precedence, extract grammar, conf files
  test_restatement.py                correction scope, typed literals, the digest order
  test_table_naming.py               prefix/suffix across every pipeline module
  test_audit.py                      the delete path: ceiling, key lookup, run order
```

> **`pipelines/` is in the package but not in the wheel.** Those seven files are
> *executed* by the pipeline runtime as notebooks — `spark` is injected, there is
> no `__file__`, and the leading digits mean `import` could not reach them anyway.
> They live under `src/jira_lakehouse/` so all the Python is in one place, and
> `pyproject.toml` excludes them from the wheel so site-packages never holds a
> second, stale copy; the two pipeline resources point at the workspace files a
> deploy syncs, one globbing `pipelines/bronze/**` and the other
> `pipelines/silver/**`. The wheel is installed into both pipeline
> environments, which is how these files import `jira_lakehouse.naming`,
> `jira_lakehouse.specs` and `jira_lakehouse.silver.*` and keep the entity
> registry and the naming rules defined exactly once. Anything worth
> unit-testing therefore belongs in the wheel rather than here — which is the
> whole reason `naming.py` and the five `silver/` modules exist as importable
> ones.
>
> **Nothing but pipeline sources goes in that directory.** The pipelines API only
> accepts a bare trailing `**` in a `libraries.glob` — a single asterisk anywhere
> in the path is rejected with `INVALID_PARAMETER_VALUE`, so the glob cannot be
> narrowed to `**/*.py` and every file under `pipelines/` is handed to the engine
> as a source. Documentation for it lives in
> [docs/local-dev.md](docs/local-dev.md).

> **A resource key is the deployed identity.** File names are local —
> `databricks.yml` includes `resources/*.yml` by glob, so moving or renaming a
> *file* changes nothing. A resource *key* is different: change it and the next
> `bundle deploy` **destroys and recreates** that resource.
>
> For the job that costs its job id and its run history, and nothing else — the
> extractor's watermarks live in `jira_sync_state`, not in job state, so no data
> moves and no backfill is triggered.
>
> For a **pipeline** it is more expensive: recreating one drops the tables it
> owns, and for bronze that means a fresh Auto Loader checkpoint and a re-read of
> every file in the Volume. Nothing is *lost* — the Volume is the archive and no
> Jira call is involved — but on a large site it is hours. Rename a pipeline key
> only as a deliberate migration.
>
> **`bundle.name` is a level above all of that.** It decides where the bundle's
> *state* lives, so changing it abandons the old state rather than migrating it:
> the resources already deployed are orphaned — still in the workspace, still
> scheduled, no longer managed — and a second set is created beside them.
> `databricks bundle destroy -t <target>` under the old name first. `setup.sql`
> keeps the schema, the Volume and `jira_sync_state` outside the bundle precisely
> so that destroy is survivable.

---

## 3. One-time setup

**a. Jira API token.** In Jira, *Profile → Security → Create and manage API
tokens → Create API token*. Unscoped, so it inherits the creating user's
permissions — that user's project visibility *is* your ingestion scope. Use a
dedicated service account with Browse Projects on everything you want, not a
person's account. If the token owner leaves, the pipeline stops.

> **The account also needs the `Administer Jira` global permission.**
> `/rest/api/3/auditing/record` requires it, and that endpoint is how issue
> deletes are detected ([§7](#7-how-deletes-work)) — without it the run fails
> rather than quietly stopping deleting. It is a real widening of what that token
> can do, so it is worth deciding deliberately: grant it to a service account that
> exists only for this, never to a person's token. Several reference endpoints
> (`/issuesecurityschemes`, `/permissionscheme`, `/applicationrole`) want the same
> permission and merely degrade without it.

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

5. In the Resource Explorer, run `jira_lakehouse_ingest`. Or:

   ```bash
   databricks bundle run jira_lakehouse_ingest -t dev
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
> [§6](#6-how-incremental-works--and-how-backfill-works) and
> [docs/scaling.md](docs/scaling.md).

---

## 5. What lands in `bronze`

Two layers, both in the `bronze` schema, told apart by name.

**`bronze_<entity>` (26 streaming tables)** — append-only, every payload ever
landed, `VARIANT` + envelope. Bronze makes no attempt to say what is *current*:
no upserts, no snapshots, no deletes applied, no projections. That is what makes
it the replay buffer and the audit trail — every silver table can be rebuilt from
it without calling Jira again — so never truncate it casually.

**`silver_*` (30 tables)** — the ones you query. Standardised and reshaped: custom
field numbers are resolved out of the way by `conf/<env>.yml`, so a query written
against UAT still works in production. Silver stops at "one row per thing that
happened"; aggregation and the definitions it needs are gold's job.

| Table | Grain / model | |
|---|---|---|
| `silver_issue_current` | one row per issue, SCD1 via `AUTO CDC` | the spine. Keyed on the numeric issue **id**, never the key, because keys move between projects. System fields + canonical custom fields + the verbatim `payload` |
| `silver_issue_scd2` | one row per distinct tracked state we **observed**, SCD2 via `AUTO CDC` | which columns count as a change is configurable, `*` for all. A projection over the internal `silver_issue_scd2_states`, which is the flow's target |
| `silver_issue_link` | one directed link | `relationship` reads as a sentence, with the issue as subject |
| `silver_issue_watcher` | one (issue, watcher) | only fetched when `watchCount > 0` |
| `silver_audit_records` | newest row per record id | the whole Jira audit log, every category. `is_issue_delete` is what tombstoned an issue. *Extra vs. the managed connector* |
| `silver_issue_discarded` | one row per issue | issues Jira still returns that neither issue table publishes. Empty in normal operation; a row means a delete resolved to the wrong issue id — see §9 |
| `silver_field_mapping`, `silver_field_mapping_error` | one row per (canonical field, project, window) | what the mapping resolved to, and what is wrong with it. A field whose Jira id migrated has a row per side of the cutover, so `WHERE is_current_rule` for a single answer |
| `silver_projects`, `silver_boards`, `silver_sprints`, `silver_project_board`, `silver_project_components`, `silver_version`, `silver_project_categories`, `silver_project_roles`, `silver_project_role_actor`, `silver_project_permissions`, `silver_permission_schemes`, `silver_security_schemes`, `silver_security_level`, `silver_issue_fields`, `silver_issue_types`, `silver_status`, `silver_status_category`, `silver_priority`, `silver_resolutions`, `silver_users`, `silver_user_group`, `silver_application_roles` | full refresh, latest run wins | 22 dimensions from the declarative registry in `specs.py`; each names the fields its own endpoint returns, and keeps `payload` for the rest |

Plus one internal table, `silver_issue_scd2_states` — the AUTO CDC target behind
`silver_issue_scd2`, which exists only because a Lakeflow CDC flow needs a real
streaming table to write into. It carries the validity interval as the raw
sequence struct. Query `silver_issue_scd2`.

`silver_audit_records` is a genuinely useful table beyond the delete feed it was
added for. Permission scheme edits, project configuration, role and group
membership, user deactivation — none of that is visible anywhere else in the
model, and it is usually the answer when somebody asks why a project's issue count
moved without anyone touching an issue.

Tables can be renamed — `{prefix}_<entity>_{suffix}` — via two independent pairs
in `databricks.yml`: `bronze_table_prefix`/`_suffix` for the landing tables
(`bronze` by default, which is the only reason they are called `bronze_issues` —
set it to `landing` and they are `landing_issues`), and
`silver_table_prefix`/`_suffix` (`silver` by default). The defaults reproduce
exactly the names above. They are two pairs and not one because the renames cost
wildly different amounts: renaming the landing tables resets the Auto Loader
checkpoints and re-reads the whole Volume, and you rarely want that just to
namespace the tables people query. Read
[docs/pipeline.md §5.5](docs/pipeline.md) before changing either: the pipeline
drops tables it no longer defines, so a rename retires the old names and their
data.

One combination is refused up front. Both layers share the schema and 23 entity
names — the dimension views reuse all 22 reference names verbatim, and both carry
an `audit_records` — so clearing **both** prefixes, or setting them to the same
value, would publish those 23 twice. The pipeline says so, naming the setting.
Clearing just one is fine.

Plus `jira_sync_state` — the extractor's watermark table. Owned by the extractor,
not the pipeline, so a pipeline full refresh does not silently trigger a backfill.

SCD2 history on issues is `silver_issue_scd2`, with a configurable tracked-column
set — see [docs/silver.md §4](docs/silver.md). It is what we *observed*, at
extraction granularity: a tracked column that moved twice between two runs shows
one version, not two. `silver_issue_current` deliberately stays SCD1: one current
row per issue is what the child tables join for cascade deletes.

> **One operational consequence of both issue tables being AUTO CDC targets
> rather than materialized views:** a change to `conf/<env>.yml` needs a **full
> refresh** of `silver_issue_current` and of `silver_issue_scd2_states`. A new
> canonical column otherwise arrives NULL on every row already merged — and on the
> SCD2 side the mapping feeds the state digest, so a stale one leaves the row set
> wrong rather than one column NULL. It is not only *new* columns: bounding a rule
> with `effective_from`/`effective_until` changes the **value** of a column that is
> already there. The rest of silver is materialized views and picks the change up
> on the next update for free.
>
> The refresh replays the same bronze payloads rather than calling Jira, so an
> issue nobody has edited since a field migration keeps resolving through the rule
> that was in force when its last payload was read. That is correct — it is the
> field that payload actually carries — and only a re-*extract* gives it a newer
> one. [docs/silver.md §2.6](docs/silver.md) is the whole procedure.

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

One entity does not use JQL and so does not use that window verbatim, but it keeps
the shape — a closed upper bound, its own watermark, a check-point per unit of
work:

- **The audit log.** `/auditing/record` takes ISO-8601 `from`/`to`, so it needs
  none of the JQL timezone or minute-resolution machinery. It is check-pointed per
  window, and a window that comes back filled to the endpoint's 1000-record cap is
  bisected. It runs *after* issues, which [§7](#7-how-deletes-work) explains.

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

Jira Cloud has **no "issues deleted since X" endpoint**, and webhooks would need a
public HTTPS receiver we do not have. What it does have is an audit log, and the
audit log records deletions:

```json
{ "id": 56466, "summary": "Deleted Jira issue", "category": "issue",
  "created": "2026-08-06T07:48:49.976+0000",
  "authorAccountId": "5b10a2844c20165700ede21g",
  "objectItem": { "name": "UTS-3", "typeName": "ISSUE_DELETE" } }
```

That is **positive evidence**, and it is the whole design. Everything below
follows from having it rather than having to infer it.

### Why not reconciliation, which is the obvious approach

Because `GET /rest/api/3/issue/{id}` returns **404 "Issue does not exist or you do
not have permission to see it."** for all of:

- the issue was deleted;
- the token lost Browse Projects on that project;
- an issue security scheme now excludes the token's account;
- the token was revoked or expired;
- it is a JSM issue and the account lost agent access.

The conflation is deliberate — a 403 would leak the fact that the issue exists.
**A per-issue probe cannot distinguish deletion from permission loss**, and
neither can a sweep: an issue that stops coming back from a search looks identical
either way. Any design that treats absence as deletion will erase a project's
history the first time somebody edits a permission scheme.

This repository used to do exactly that, carefully — per-project sweeps, an 80%
ratio floor per project, skipping projects it could not see, and a quarantine that
held candidates for two consecutive runs before acting. All of that machinery
existed to manage an ambiguity the audit log does not have. A permission change
does not write an `ISSUE_DELETE` record. So the sweep, the guardrails, the
quarantine table and `delete_confirm_runs` are gone, along with the second daily
job that ran them.

### What happens instead

Once per hourly run, after the issue extraction:

**1. Read the window.** `GET /rest/api/3/auditing/record` bounded by `from`/`to`,
the same closed-window, check-pointed shape the issue extractor uses, with its own
watermark. **Every** record is landed, not just the issue ones — see
`silver_audit_records` in [§5](#5-what-lands-in-bronze).

**2. Split when the window is too big.** The endpoint caps at 1000 records per
query and has no cursor, so a window that comes back *filled to the cap* is
bisected and re-read as two halves until each fits. The response's `total` looks
like the right thing to test and is not: it counts the whole site's audit log and
ignores `from`/`to` entirely, so it never drops however small the window gets
([§20](docs/jira-api-pitfalls.md)). The number of records actually handed over is
the only honest signal, so that is what the split reads.

**3. Resolve the key.** `objectItem.name` is the issue **key**, and every table
here is keyed on the numeric **id** because keys move between projects. The
mapping comes from `bronze_issues`; `objectItem.id` is used instead when Jira
populates it. A key that resolves to nothing, or to two ids, is counted and
logged, never guessed at.

**4. Tombstone.** One landed record with `_op = "D"`, and no waiting: the evidence
is unambiguous, so there is nothing to confirm across runs.

The ordering in step 1 is load-bearing. Jira's search index is eventually
consistent and every run re-reads a 90-minute overlap, so a run can still see an
issue that was deleted minutes ago. `AUTO CDC` sequences on `(_seq, _row_seq)`, so
whichever landed *last* wins — write the tombstone first and that stale search hit
resurrects the issue. `jira-extract` therefore runs the audit sweep after the
issue extraction, always.

### The three things this does not cover

Stated plainly, because there is no longer a sweep behind it to catch them.

**Audit retention.** Site retention is configurable at 1, 3 or 6 months. An
ingestion outage longer than that loses those deletes permanently — the records
expire before anything reads them. Treat a long outage as a correctness incident,
not just a freshness one.

**Project deletion.** Deleting a project is one administrative action, and there
is no reason to expect one `ISSUE_DELETE` record per issue in it. Its issues stay
in place. The audit record is there in `silver_audit_records` —
[§9](#9-runbook) has the query and the fix.

**Moved and then deleted between two runs.** The audit record names the key the
issue had when it died; bronze still holds the one it had before the move, so the
lookup misses. Rare, and it needs both events inside one hour.

### After that

**Tombstones** are ordinary landed records with `_op = "D"`, so `apply_as_deletes`
in `AUTO CDC` turns them into real row removals. They carry `_event_at` — the
`created` on the `ISSUE_DELETE` audit record — so the history closes at the instant
Jira recorded the delete rather than at the instant our sweep noticed it.

Because both flows sequence on **business time**, a tombstone is **terminal**. A
payload landing afterwards carries the issue's unchanged `updated`, sorts behind
the tombstone and is discarded. That is right for a real delete — Jira Cloud has
no restore, so such a payload is a stale search hit — and it is the cost of a
tombstone written in error, which no longer self-heals and cannot be reset away.
`silver_issue_discarded` is where those show up; see §9.

A tombstone for an id the table does not hold is a **no-op** — nothing matches,
nothing is deleted, no error.

**Cascade deletes** are declarative. Every child table joins
`silver_issue_current`, so when an issue disappears its links and watchers go with
it. No triggers, no cleanup job.

**Child deletes** (a link removed while the issue lives) need no API support at
all. Every time we touch an issue we re-land its *entire* child collection stamped
with the run sequence, and the silver table is "the rows from the highest
sequence for that issue". A removed link is simply absent from the newest
snapshot.

**Issue moves** are handled by not handling them. A move changes the key but keeps
the numeric id, and every table is keyed on the id — so a move is just an update.
The one place a move is visible at all is the audit sweep's key lookup, above.

**Reference data deletes** are free: those entities are re-read in full every run,
and the silver dimension is "the newest run's rows".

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
   (`yyyy-MM-dd'T'HH:mm:ss.SSSZ`) or every timestamp downstream is wrong by the
   offset.

---

## 9. Runbook

**Force a full backfill of the issue family**

```sql
DELETE FROM main.bronze.jira_sync_state WHERE entity = 'issues';
```
Then run `jira_lakehouse_ingest`. It re-discovers the origin and works through the
windows over several runs. The raw tables keep the old records; `AUTO CDC` upserts
over them, so nothing is lost in the meantime.

**It does not undo a delete.** Both issue flows sequence on business time, and a
re-read carries the issue's `updated` unchanged — so a payload for a tombstoned
issue sorts behind its own tombstone and is discarded, on this run and on every
run after it. That is deliberate: a Jira Cloud delete is permanent, so anything
arriving after a correct tombstone is a stale search hit. It also means a
tombstone written against the *wrong* issue id cannot be reset away. See
**A live issue is missing from silver** below.

**A live issue is missing from silver**
Jira still returns it, `silver_issue_current` does not publish it. Exactly one
thing causes that: it was tombstoned by mistake, because an `ISSUE_DELETE` naming
a key that had moved between issues resolved to this id. Find them:
```sql
SELECT issue_id, issue_key, last_landed_at FROM main.silver.silver_issue_discarded;
```
Empty in normal operation. To recover, **edit the issue in Jira** — any edit — so
its `updated` moves past the tombstone; the next run then wins on business time
and the issue comes back on both tables. Nothing inside the pipeline recovers it:
a watermark reset, a full refresh and a pipeline restart all replay the same
unchanged `updated` and converge on the same tombstone. Check
`stale_candidate` and `ambiguous` in the extract task's audit stats to see how the
guards are performing.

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

**Rebuild the silver tables without touching Jira**
Full refresh the **silver** pipeline — that is what the split is for. It rebuilds
all 31 datasets from `bronze_*` and cannot reach the landing layer.

```bash
databricks bundle run jira_lakehouse_silver -t dev --full-refresh-all
```

A full refresh of the **bronze** pipeline is the expensive one — it re-reads every
file in the Volume — and it also breaks silver's two streaming tables until they
are refreshed as well. No pipeline action ever calls Jira. Both, and the pruning
trap: [docs/pipeline.md §7](docs/pipeline.md).

**A silver canonical column is NULL**

```sql
SELECT severity, check_name, canonical_name, project_key, field_id, message
FROM   main.bronze.silver_field_mapping_error WHERE severity = 'error';
```
Empty is the healthy state. `unknown_field_id` means a rule **in force now** names
a field this Jira site does not have — almost always an id carried over from
another environment when a conf file was copied. An *expired* rule naming a field
the site no longer has is not that: it is `retired_field_id` at `info`, and it is
what a completed migration looks like. NULL in *one* project is usually rule 2
doing its job; `silver_field_mapping` says so, with `resolution = 'shadowed'` and
the name of the canonical field that claimed the id. After a change that moves a
rule's window, widen the query to `severity IN ('error', 'warning')`. Full triage
in [docs/silver.md §9](docs/silver.md).

**A value in Jira was wrong, and the history still shows it**

Fixing it in Jira repairs `silver_issue_current` on the next run and cannot repair
`silver_issue_scd2`, which records what we *observed* — so the month of wrong
values stays, and the fix arrives there as one more version describing a Jira edit
rather than a business change. Declare the correction instead:

```yaml
# restatement/prd.yml
restatements:
  - id: rst-1234-team-name
    column: team_name
    reason: "PROJ-1234 was created against team 'Platfrom'; Jira fixed 2026-08-24."
    issues: ["PROJ-1234"]
    match: "Platfrom"
    value: "Platform"
    effective_until: "2026-08-24T00:00:00Z"
```

Deploy, then full-refresh the silver pipeline. The correction is applied when the
payloads are standardised and *before* the state digest, so the replay corrects
the whole history **and merges the two SCD2 versions either side of the Jira fix
into one**. `payload` keeps the original value on purpose — that is the audit
trail, and it is what makes the correction reversible by deleting the entry.

Drop `issues` and keep `match` and the same shape is a site-wide value remap, for
a code that was wrong wherever it appeared. Check what each entry reached:

```sql
SELECT restatement_id, issues_in_scope, states_asserting_value, states_still_matching
FROM   main.bronze.silver_restatement ORDER BY restatement_id;
```

`issues_in_scope = 0` means the entry names no issue this site has, and is an
`error` row in the mapping-error table rather than a silent no-op.
`states_still_matching = 0` means it reached everything it was written for. Full
procedure in [docs/silver.md §2.7](docs/silver.md).

**Adding a custom field to silver**
One entry in **all three** `conf/*.yml`, each with that environment's own field
id. Then `python tests/test_fieldmap.py`, deploy, and full-refresh both issue
tables — they rebuild from `bronze_*` with no Jira calls. The full refresh is not
optional for `silver_issue_current`: it is an AUTO CDC target, so a new column
arrives NULL on every row already merged. The names must match across the three
files, and the test enforces that: a canonical name in one and not another is a
column that appears and disappears with the deploy target.

Which `type` and `extract` the entry needs depends on the shape Jira sends —
option, multi-select, rich text, date, instant, string, number.
[docs/extract-syntax.md](docs/extract-syntax.md) has a worked example of each,
and of what a NULL or a missing key does to it.

**Audit the deletes**
Every delete the pipeline applied has a record on both sides. Jira's:

```sql
SELECT created_at, object_item_name AS issue_key, author_account_id, remote_address
FROM   main.bronze.silver_audit_records
WHERE  is_issue_delete
ORDER  BY created_at DESC;
```

and ours — tombstones are gone from `silver_issue_current` but live forever in
`bronze_issues`:

```sql
SELECT _key AS issue_id, _extracted_at, _run_id
FROM   main.bronze.bronze_issues WHERE _op = 'D'
ORDER  BY _seq DESC;
```

A row in the first with no matching row in the second is a delete we saw and did
not apply. Usually correct — the issue was never ingested — but check the run log
for the reason; `unresolved` and `ambiguous` in the stat block are the two the
sweep counts.

**A whole project's issues are still in bronze after it was deleted**
Deleting a project is a single administrative action, so there is no per-issue
`ISSUE_DELETE` record to read and nothing tombstones those issues. Find it:

```sql
SELECT created_at, summary, object_item_name, object_item_type_name
FROM   main.bronze.silver_audit_records
WHERE  lower(object_item_type_name) LIKE '%project%' AND lower(summary) LIKE '%delet%'
ORDER  BY created_at DESC;
```

Confirm the project is genuinely gone rather than archived (archived projects
still come back from `/project/search`, and `projects.is_archived` says so), then
remove the issues explicitly. There is no automatic path for this by design: one
audit record standing in for thousands of deletions is too much leverage to hand
to a heuristic.

**Delete detection logs "… does not exist yet" and the `deferred` stat is non-zero**
The audit sweep resolves deleted issue keys against the bronze issues table, and
that table is published by the **bronze pipeline** — the `publish_bronze` task,
which runs after `extract`. So there is a window where the extract task is asked for a table
nothing has created yet, and the sweep defers rather than failing: the deletes are
counted, the audit watermark is held behind them, and the window is swept again
next run. One run of this is normal on a first deployment and after any
`bronze_table_prefix` / `bronze_table_suffix` rename — the pipeline creates the
new name on its next update and the following run resolves everything.

It failing to clear is the problem. Either `publish_bronze` is not running (check
the job run — and note it is skipped whenever `extract` fails, for any reason), or the
extractor and the pipeline disagree about the table's *name*, which happens when
`bronze_table_prefix` / `bronze_table_suffix` are set in the pipeline but the
extract task was not given the matching `--bronze-table-prefix` /
`--bronze-table-suffix`. A bundle deploy wires both from the same variables, so
that only bites hand-rolled job definitions. The log line quotes the name it
resolved; compare it with what is in the schema. Deferring is only safe for as
long as the audit log keeps the records — 1, 3 or 6 months
([§21](docs/jira-api-pitfalls.md)) — so a `deferred` count still climbing a day
later is a correctness incident, not a warning.

To unblock it immediately, run the bronze pipeline on its own — it reads the
files already in the Volume and does not need the extract task to run first:

```bash
databricks bundle run jira_lakehouse_bronze -t dev
```

**The run fails with `BronzeIssuesUnreadable`**
The table exists and the read failed anyway — a permission change on the schema is
the usual cause. Unlike the case above, no later run will fix it, so the sweep
refuses rather than logging every delete as unresolvable and reporting success.

**The run fails on `/rest/api/3/auditing/record` with a 403**
The token lost the `Administer Jira` global permission ([§3](#3-one-time-setup)).
This is deliberately fatal rather than tolerated — a 403 here means delete
detection is not happening, and reporting a clean run would hide that. The sweep
runs last, so the issue family for that run has already landed and check-pointed;
restore the permission and the next run catches up through its watermark.

**Deletes were missed while ingestion was down**
If the outage exceeded the site's audit log retention (1, 3 or 6 months, under
*Settings → System → Audit log*), those `ISSUE_DELETE` records expired before
anything read them and there is nothing left to find. Bronze keeps rows for issues
that no longer exist, and no future run will notice. Confirm the span:

```sql
SELECT watermark_utc, last_success_at FROM main.bronze.jira_sync_state
WHERE entity = 'audit_records';
```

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
extraction, a time-in-status query off `silver_issue_scd2`, plus the freshness,
delete-audit and rate-limit checks worth bookmarking.

**Costs look high**
`silver_issue_scd2` keeps one `payload` per distinct state, so it grows with
ingestion history; the two child views are materialized views over bronze's full
landed history and can recompute rather than update incrementally. Those are the
levers — see [docs/scaling.md](docs/scaling.md).

---

## 10. Developing on it

[docs/local-dev.md](docs/local-dev.md) covers the edit loop. The one thing worth
knowing up front: the extractor runs on your laptop, the pipeline does not. Use
the pipeline's **Validate** button for graph errors, and iterate on VARIANT
projections in a SQL editor against `bronze_issues` rather than through pipeline
runs.

Adding a reference table is one line in `specs.py` — `00_landing.py` and silver's
`30_dimensions.py` both iterate the registry. The new table starts on a generic
`id`/`name`/`description` projection; give it real columns with a `REFERENCE`
entry in `jira_lakehouse/silver/reference.py`.

The silver half is the exception to "pipeline code cannot run locally": the
mapping file, its precedence rules and the whole `extract` grammar are ordinary
Python in the wheel, so `python tests/test_fieldmap.py` exercises them in a
second without a workspace.

---

## 11. Known limitations

- **Attachments** are captured as metadata inside the issue `payload` only;
  binaries are not downloaded.
- **Watchers cost one request per watched issue.** There is no bulk watchers
  endpoint. If you do not need them, drop `issue_watcher` from
  `silver/20_issue_children.py`, `issue_watchers` from
  `specs.INCREMENTAL_ENTITIES`, and the `_emit_watchers` call.
- **Sub-minute freshness is not achievable** — JQL has minute resolution and the
  search index is eventually consistent. Hourly is the honest target.
- **`silver_issue_scd2` is *observed* state history**, at extraction granularity.
  Two changes to a tracked column between hourly runs produce one version, not
  two. The extraction schedule is the main knob that moves that; the other is a
  window boundary in `conf/<env>.yml`, which opens a version only where the old
  and the new field id genuinely held different values — a migration that copied
  the values across opens none ([docs/silver.md §2.6](docs/silver.md)).
- **Delete detection inherits the audit log's limits.** Three of them, all in
  [§7](#7-how-deletes-work): records expire after the site's retention setting, a
  deleted *project* is one audit record rather than one per issue, and an issue
  moved and then deleted inside a single hour is recorded under a key bronze does
  not hold. There is no reconciliation sweep behind it to catch any of those.
- **`silver_audit_records` starts when ingestion does.** The first run reaches
  `audit_initial_days` (default 30) back and no further, so the table is not a
  historical audit archive — it becomes one from the day you deploy.
- **No gold layer yet.** Silver stops at "one row per thing that happened", which
  is the last point at which the facts are unambiguous. Cycle time, sprint
  commitment and epic rollups each need a definition somebody owns, so they go in
  gold; they are sketched in [docs/silver.md §10](docs/silver.md).
