# Jira Lakehouse — Technical Design

**System:** Jira Cloud → Databricks Unity Catalog, bronze + silver.
**Repository:** `jira-ingest` · package `jira_lakehouse`.
**Audience:** whoever runs this in production, extends it, or has to answer for a number it produced.

> **Reading this on the web.** The same document, laid out for reading and with the
> figures inline, is published at
> <https://claude.ai/code/artifact/ab62cc71-d76d-44bc-a702-461c5e4fa3bc>.

This is the single design document for the platform. It states the architecture,
the data scope, the deliberate exclusions, and the four operational procedures a
running instance actually needs: schema evolution, restatement, field
standardisation across a Jira field migration, and diagnostics.

Where this document and the code disagree, the code is right. The deep reference
material stays where it is — [`docs/pipeline.md`](pipeline.md) for the
transformation, [`docs/silver.md`](silver.md) for the mapping layer,
[`docs/extract-syntax.md`](extract-syntax.md) for the `extract` grammar,
[`docs/queries.md`](queries.md) for the runnable checks.

| | |
|---|---|
| Platform | Databricks on AWS · Unity Catalog · serverless |
| Source | Jira Cloud REST v3 + Agile v1, `https://<site>.atlassian.net` |
| Auth | Basic auth, unscoped API token (`email:token`) from a secret scope |
| Transform | Lakeflow Declarative Pipelines, Python 3.12 |
| Deploy | Databricks Asset Bundle, targets `dev` / `uat` / `prd` |
| Target | `<catalog>.<schema>` — 26 `bronze_*` tables, 30 `silver_*` datasets |
| Cadence | hourly (`0 17 * * * ?` UTC) — see [§1.7](#17-cadence) |

---

## Contents

1. [Architecture](#1-architecture)
2. [What gets ingested](#2-what-gets-ingested)
3. [What is deliberately left out](#3-what-is-deliberately-left-out)
4. [Schema evolution](#4-schema-evolution)
5. [Restatement — fixing bad data](#5-restatement--fixing-bad-data)
6. [Standardising a field that diverged](#6-standardising-a-field-that-diverged)
7. [Diagnostics](#7-diagnostics)
8. [Appendix A — table inventory](#appendix-a--table-inventory)
9. [Appendix B — diagnostic code index](#appendix-b--diagnostic-code-index)
10. [Appendix C — configuration reference](#appendix-c--configuration-reference)

---

## 1. Architecture

### 1.1 The one decision everything else follows from

**HTTP extraction is a job task. Transformation is a declarative pipeline.** They
are not the same kind of work and they do not live in the same file.

A Lakeflow Declarative Pipeline is a *declarative graph*: the decorated functions
are evaluated to build a plan, and the engine decides when and how often to run
them. That is precisely wrong for paginated HTTP with a stateful watermark, where
you need "call this once, in order, and remember where you stopped", plus
independent retries and rate-limit backoff. Putting `requests` calls inside a
`@dp.table` function means side effects during graph planning, no control over
re-execution, and a full refresh that hammers Jira.

So a serverless Python task talks to Jira and writes immutable files to a Unity
Catalog Volume. The pipelines own everything from the Volume onward, which is
where declarative pays: Auto Loader for exactly-once file intake, `AUTO CDC` for
upserts and deletes, lineage, expectations, and recompute-from-source whenever a
projection changes.

The consequence worth internalising: **no pipeline action ever calls Jira.** The
whole silver layer can be rebuilt at any time, from files, without touching the
source or the rate-limit budget.

### 1.2 The run

![Jira Cloud is read by a serverless extract task that writes gzipped NDJSON to a Unity Catalog Volume; the bronze pipeline reads the Volume with Auto Loader into 26 append-only VARIANT tables, and the silver pipeline reads bronze into 30 standardised datasets using the environment's field mapping file.](img/architecture.svg)

One job, `jira-lakehouse-ingest`, three tasks in a strict chain
(`resources/jira_lakehouse.job.yml`):

| Task | Type | What it does |
|---|---|---|
| `extract` | `python_wheel_task`, entry point `jira-extract` | Jira → gzipped NDJSON in the Volume |
| `publish_bronze` | `pipeline_task` | Volume → 26 `bronze_*` streaming tables |
| `publish_silver` | `pipeline_task` | `bronze_*` → 30 `silver_*` datasets |

`max_concurrent_runs: 1` — two extractors at once would race on the watermark
table. `timeout_seconds: 10800` is the only bound on a run; the extractor has no
wall-clock budget of its own, and being killed mid-backfill is safe because the
watermark check-points after every completed window. The `extract` task carries
`max_retries: 2` at a five-minute interval, for transient Jira 5xx that outlive
the client's own retries.

**Bronze and silver are two pipelines, not one graph.** That split is the second
structural decision:

* *Full refresh all* on silver — the common one, since every `conf/<env>.yml`
  edit needs it — cannot reach the landing layer and cannot re-read the Volume.
* A silver configuration error (a mapping typo, an unresolvable field id, a bad
  `extract`) fails the silver update and leaves bronze ingesting. Bronze is the
  irreplaceable half; silver is the half with configuration in it.

The price is that the engine can no longer derive an edge across the boundary, so
the job asserts the ordering itself with `depends_on`.
[§5.3](#53-refresh-semantics) covers what else that costs.

### 1.3 Extraction

`src/jira_lakehouse/extract/` — `cli.py` orders the work, `client.py` does HTTP,
`state.py` owns the watermark, `incremental.py` the issue family, `full.py` the
reference registry, `audit.py` the audit log and the deletes read out of it,
`landing.py` the Volume writes.

**Order inside a run is load-bearing** (`cli.extract`): incremental issues, then
the audit sweep, then reference data.

* The audit sweep must run *after* the issue extraction. Everything the writer
  lands carries `_seq` (constant per run) and `_row_seq` (incrementing), and
  `AUTO CDC` sequences on that pair — so whichever touches an issue last in a run
  wins. Jira's search index is eventually consistent and every run re-reads a
  lookback overlap, so a run can see an issue deleted minutes earlier. If the
  tombstone were written first, that stale search hit would outrank it and
  resurrect the issue.
* The audit sweep is also the one call needing `ADMINISTER` global permission, so
  it is the most likely to fail on a permission change. Running it last means such
  a failure costs the delete signal and an alert, not the run's issue data.

**The incremental window.** Each run reads a closed window:

```
updated >= <last watermark − lookback>
AND updated <= <run start, floored to the minute>
ORDER BY created ASC          -- fields = *all
```

Four load-bearing choices. The **closed upper bound** stops issues entering the
result set while you page, and gives an unambiguous value to check-point. **`ORDER
BY created ASC`** sorts on an immutable column, so rows cannot move under the
cursor mid-scan — `updated` is the column being filtered on and mutated. The
**lookback overlap** (default 90 min) absorbs search-index lag, and is free because
everything downstream is keyed and idempotent. And the **watermark advances per
window**, not per run, so a backfill killed by `timeout_seconds` keeps everything
it finished. Landed rows are flushed to the Volume *before* each check-point, so a
watermark can never claim rows still buffered in memory.

A from-the-beginning load is the same machinery with more windows
(`backfill_chunk_days`, default 30). With `initial_load_from` empty, the first run
asks Jira for its oldest issue and anchors a day before it, rather than at the hard
1990 floor — the difference between planning ~440 mostly-empty windows and ~38 real
ones.

**The extract task is a Spark task, not pure Python.** `SyncState` runs a
`CREATE TABLE IF NOT EXISTS` for `jira_sync_state` at construction, reads a
watermark per entity and `MERGE`s one back per completed window. It resolves the
session through the Databricks SDK runtime, falling back to
`SparkSession.builder.getOrCreate()`, which is what makes the wheel runnable
locally under Databricks Connect.

**Two pagination styles**, and the registry records which each endpoint uses. The
issue search is cursor-paginated (`POST /rest/api/3/search/jql`, following
`nextPageToken`); the reference endpoints are offset-paginated
(`startAt`/`maxResults`), with a third variant for the handful that return a bare
JSON array rather than a `values` envelope. Links come out of the issue payload's
`fields.issuelinks`; watchers are their own `GET /rest/api/3/issue/{id}/watchers`
call, tolerating 403 and 404.

**The landing format** (`extract/landing.py`) is one JSON object per line, gzipped,
written to `<volume>/_staging/…` and only then moved into
`<volume>/<entity>/ingest_date=YYYY-MM-DD/`, so Auto Loader never sees a
half-written file:

```json
{ "_entity": "issues", "_op": "U", "_key": "10042", "_parent_key": null,
  "_seq": 1753840800123456, "_row_seq": 17,
  "_extracted_at": "2026-07-30T02:00:00.123456+00:00",
  "_run_id": "918273645", "_payload": { "…verbatim Jira object…" } }
```

`_extracted_at` is the column that later decides which mapping rule a payload
resolves through ([§6](#6-standardising-a-field-that-diverged)). It is written
here, into the file, and bronze re-parses it verbatim — which is what makes a
replay off the Volume put every payload back on the branch it took the first time.

### 1.4 Bronze — the landing layer

`src/jira_lakehouse/pipelines/bronze/00_landing.py`, 84 lines for the whole layer.
One streaming table per entity, defined in a loop over `specs.ALL_ENTITIES`.

Auto Loader reads `cloudFiles.format=text` with `pathGlobFilter=*.jsonl.gz`, then
`parse_json(value)` and a fixed projection of the envelope. **Text + `parse_json`
rather than `cloudFiles.format=json` is deliberate**: JSON schema inference on Jira
payloads produces thousands of columns and drifts every time somebody adds a custom
field. One `VARIANT` column gives one fixed schema forever, and
`payload:fields.summary::string` is still ergonomic to query.

Every bronze table has the same shape:

```
_entity  _op  _key  _parent_key  _seq  _row_seq  _extracted_at  _run_id
payload (VARIANT)  _source_file
```

clustered by `(_parent_key, _key)`, with two drop expectations: `has_key`
(`_key IS NOT NULL`) and `has_sequence` (`_seq IS NOT NULL`). A violation there
means the landing envelope is malformed, which should be impossible — treat it as a
bug in `landing.py`, not as bad source data.

**Bronze is append-only and makes no attempt to say what is current.** No upserts,
no snapshots, no deletes applied, no projections. That is what makes it the replay
buffer: every silver dataset can be rebuilt from these 26 tables with no Jira calls,
including after a projection changes.

### 1.5 Silver — where "current" is decided

Because bronze holds every payload ever landed, each silver dataset has to state its
own rule for what "now" means. There are five. Three are shared recipes in
`silver/sources.py` — `newest_row_per_key`, `latest_child_snapshot`, `newest_run`;
the other two are expressed in the `AUTO CDC` flows themselves, as `sequence_by` and
`apply_as_deletes`, rather than in SQL.

![Bronze is append-only, so each silver dataset states its own rule for what current means.](img/silver-patterns.svg)

Ordering is always `(_seq, _row_seq)` descending. Landing order is the only
meaningful order here: Jira's search index is eventually consistent, so a payload's
own `updated` cannot decide which of two payloads we saw last.

**`silver_issue_current`** — SCD1 `AUTO CDC`, keyed on the numeric issue **id**,
never the key, because Jira keys change when an issue moves between projects.
Columns are Jira's system fields, the canonical custom fields for this environment,
and bronze's verbatim `payload` for everything neither of those named.

**`silver_issue_scd2`** — SCD2 `AUTO CDC` over a second stream on the same bronze
table. Two details carry the design:

* `sequence_by` is a **struct**,
  `(_seq, _row_seq, coalesce(updated_at, _extracted_at) AS at)`. It does two jobs —
  it *orders* the merge and it *becomes* `__START_AT` / `__END_AT` — and those want
  different answers. Landing order leads, so a tombstone (which has no payload and
  therefore no `updated`) cannot be outranked by a re-landed payload carrying an
  older business timestamp; the two issue tables would otherwise disagree
  permanently about whether the issue exists. `at` trails, and is what the published
  interval is dated from.
* `track_history_column_list=["state_hash"]` and nothing else. The digest is a
  row-local expression over `issue_scd2.tracked_columns`, so a tracked change moves
  it and opens a version, and an untracked change updates the open row in place.
  `"*"` tracks every standardised column, never `payload`, and never the seven
  self-moving columns — `updated_at`, the three social counters, `subtask_count`
  and the two `aggregate_*` rollups — which move without this issue's own fields
  changing.

It is **observed** state history, at extraction granularity. A tracked column that
moved twice between two runs shows one version, not two. No window function fixes
that; the extraction cadence is the knob.

Deleted from this table on purpose: `version_number`, `is_deleted`,
`is_extrapolated_start`, `state_observed_at`. Each was a window over an issue's
whole history, and putting one back in the view on top would restore the shuffle
this shape exists to remove. `row_number()` at query time gives you the ordinal;
absence from `silver_issue_current` answers "is it deleted".

**The two children**, `silver_issue_link` and `silver_issue_watcher`, use
`latest_child_snapshot`: keep the child rows whose `_seq` equals the *issue's* own
newest `_seq`, read off the spine. Anchoring inside the child table instead looks
equivalent and is not — the case it gets wrong is the collection going empty, where
nothing lands, nothing displaces the old rows, and removed links are republished
forever. The join to the spine is also the cascade delete.

**The 22 dimension views** use `newest_run`: a whole-table `max(_seq)`, not a
per-key one. Per key would keep the last row of an entity that has since been
deleted. Since every reference endpoint is re-read in full each run, that single
rule is the entire delete story for all 22.

**`silver_audit_records`** uses `newest_row_per_key`, because the same immutable
record lands more than once by design — every run re-reads a lookback overlap and
the windows a sweep is bisected into share their seams. Nothing about that changes
what a row *says*; it changes the grain, which is the part that would quietly break
a `COUNT(*)`.

### 1.6 Deletes

Jira Cloud has no "issues deleted since X" endpoint. The audit log is the closest
thing, and using it turns delete detection from an inference into a read: an
`ISSUE_DELETE` record is *positive evidence*, unlike a 404, where "deleted" and
"you may no longer look" are the same answer and cannot be told apart.

![Issue deletes flow from the Jira audit log through key-to-id resolution into a tombstone row, which the SCD1 flow applies as a removal and the SCD2 flow as an interval close.](img/deletes.svg)

Three properties of `/rest/api/3/auditing/record` shape the implementation:

* **It needs `ADMINISTER` global permission.** Every other call works with a plain
  Browse Projects token. A 403 here is a permission regression, never "there were
  no deletes", so it is deliberately in no `allow_status` — it raises and fails the
  run.
* **It caps at 1000 records per query and has no cursor.** A window that fills the
  ceiling is bisected until each half fits. The split decision reads **the number of
  records actually handed over**, never `total` — `from`/`to` filter the records
  correctly, but `total` comes back as the whole-site count ignoring the bounds
  entirely, so bisecting on it would split every window to the floor and log a
  scary, wrong "records are unreachable" at every leaf.
* **Records expire** after the site's retention setting (1, 3 or 6 months). An
  ingestion outage longer than retention loses those deletes permanently, and there
  is no reconciliation sweep behind it to catch them.

`objectItem` carries the issue **key**; everything downstream is keyed on the
numeric **id**, because keys move between projects and ids do not. `objectItem.id`
is used when populated, otherwise the key is looked up in the *bronze* issues table
under the same newest-payload-wins rule `silver_issue_current` is merged with. A
record that cannot be resolved is counted and logged, never guessed at.

The one subtle case: that bronze table is created by `publish_bronze`, which runs
*after* `extract`. On a first deployment — or after a `bronze_table_prefix` rename —
the table does not exist yet. Failing there would be a trap, because
`publish_bronze` depends on `extract`, so a failed extract skips the very pipeline
update that would create the table and the job can never heal itself. So a
**missing** table defers: deletes are left unresolved, the audit watermark is held
behind them, the sweep stops, and the same window is swept next run. A table that
exists and **cannot be read** fails the run, because no later run will fix it.

### 1.7 Cadence

The job is scheduled **hourly** — `quartz_cron_expression: "0 17 * * * ?"`, UTC. Not
on the hour, because Atlassian explicitly asks integrations not to all fire at `:00`.

> **On "daily".** Nothing in the design assumes hourly; the cadence is one cron
> expression and one variable. Moving to daily (`"0 17 3 * * ?"`) costs exactly two
> things, both worth stating rather than discovering:
>
> 1. **`silver_issue_scd2` gets coarser.** It is history at *extraction*
>    granularity, so a daily cadence means a tracked column that moved three times
>    in a day shows one version. Sub-minute freshness is unreachable either way —
>    JQL has minute resolution and the search index is eventually consistent — but
>    hourly versus daily is a real difference in the history table's resolution.
> 2. **The delete window widens.** Deletes stay complete as long as the run interval
>    is far inside the audit log's retention, which daily is; what changes is how
>    long a deleted issue survives in `silver_issue_current`.
>
> A daily cadence *removes* one cost worth knowing about: the 22 reference endpoints
> are a fixed per-run cost, and on a quiet site they are most of the run.
> [`docs/scaling.md`](scaling.md) recommends splitting them onto their own daily job
> (`--full-refresh-reference=false` on the frequent one) rather than slowing the
> issue feed down to match.

---

## 2. What gets ingested

### 2.1 The issue family (watermarked)

Four entities, in `specs.INCREMENTAL_ENTITIES`. These are the ones with a "changed
since" filter and a watermark — the whole distinction the reference registry draws.

| Entity | Endpoint | Grain | Notes |
|---|---|---|---|
| `issues` | `/rest/api/3/search/jql` | one payload per issue per run that touched it | `fields=*all` — the whole Jira object, system and custom, in one payload |
| `issue_links` | embedded in the issue payload | one row per link per issue | re-landed whole every time the issue is touched |
| `issue_watchers` | `/rest/api/3/issue/{id}/watchers` | one row per (issue, watcher) | fetched **only** when `watchCount > 0`; one request per watched issue |
| `audit_records` | `/rest/api/3/auditing/record` | one row per audit record | every category, not just deletes |

`fields=*all` is what makes the model resilient: the issue row carries the whole
object, so a new custom field is captured on the day it is created without a code
change. Only two collections are shredded out to their own grain — links and
watchers — because those are the two worth having as rows rather than as an array
inside a payload. Everything else about an issue is reachable from the payload.

### 2.2 The reference entities (full refresh, 22 published)

Declared as data, not code, in `src/jira_lakehouse/specs.py`. Adding one is a single
dict entry: `00_landing.py` and `30_dimensions.py` both iterate the registry, so a
new `FullSpec` gains its bronze table *and* its silver dimension on the next deploy.
The names mirror the Lakeflow Connect Jira reference exactly, so the bronze tables
are drop-in comparable with the managed connector.

| Group | Entities |
|---|---|
| Projects | `projects`, `project_categories`, `project_components`, `version`, `project_board` |
| Agile | `boards`, `sprints` |
| Issue metadata | `issue_fields`, `issue_types`, `status`, `status_category`, `priority`, `resolutions` |
| People & access | `users`, `user_group`, `application_roles`, `project_roles`, `project_role_actor`, `project_permissions`, `permission_schemes`, `security_schemes`, `security_level` |

Two entities are extracted but **not published** — `_groups` and `_project_roles`
(`specs.INTERNAL_ENTITIES`). They exist only to drive fan-out: the group ids that
membership is queried by, and the `(project, role)` pairs that actually exist.

`fanout` means "call this endpoint once per row of the named entity", and the
extractor walks `SPECS` top to bottom, so a fan-out parent appears first. Fan-out
specs carry a `tolerate` tuple of status codes to swallow — most kanban boards answer
400/404 for sprints, many team-managed projects for roles — and what that hid is
reported per entity in the task log rather than swallowed silently
([§7.3](#73-did-anything-land--bronze-and-the-task-log)).

Two shapes here are worth knowing before you join to them:

* **`sprints` lands at `(sprint, board)` grain**, because Jira returns sprints per
  board and a sprint surfaced by two boards lands twice. `silver_sprints` re-grains
  to one row per sprint, keeping every board that surfaced it in `board_ids`.
* **`projects` is fetched with `status=live,archived`**, so archiving a project is
  not read as a delete. `is_archived` says which.

### 2.3 What a silver issue row carries

`silver_issue_current` and `silver_issue_scd2` share one definition of the
*standardised* columns, in `silver/schema.py`:

* **System columns** (45): key, project, issue type and hierarchy level, parent,
  summary, status and status category, priority, resolution, assignee, reporter,
  creator, security level, labels, component ids and names, fix-version ids and
  names, affects-version names, the five timestamps, `due_date` as a **date** (Jira
  stores no time component and widening it invents a midnight in some timezone), the
  four time-tracking fields, the two aggregate rollups, and the four counters.
* **Canonical columns**, from `conf/<env>.yml` — `story_points`, `sprint_ids`,
  `epic_key` and the rest, resolved per project and per window
  ([§6](#6-standardising-a-field-that-diverged)).
* **`payload`** — the verbatim Jira object, carried through unchanged. Everything
  the two groups above did not name is still reachable: the ADF `description`,
  `environment`, the attachment list, `workratio`, and the parts of a claimed custom
  field that a narrow `extract` did not read.

The two tables are not column-for-column identical, and the difference matters when
you `UNION` them: `silver_issue_scd2` inserts `valid_from_at`, `valid_to_at`,
`is_current` and `state_hash` between the canonical columns and `payload`, and
`silver_issue_current` carries no `state_hash` at all — the SCD1 source view never
computes one.

In the shipped `conf/dev.yml` the canonical set is 18 fields, so
`silver_issue_current` is 69 columns: `issue_id`, 45 system, 18 canonical, `payload`,
and the four-column audit tail. All three environment files declare the same 18
names — that agreement is what `tests/test_fieldmap.py` enforces.

Every numeric-looking key silver publishes is a `STRING`. Seven of the 22 reference
keys are not numbers at all, so a uniform `BIGINT` rule is impossible; and casting
only *some* of them would put the cast in two places — the fact and the dimension —
written by two different pieces of code, where a mismatch is a join that silently
returns nothing. Gold, being one layer and one author, is where a uniform cast is
cheap.

---

## 3. What is deliberately left out

### 3.1 Four entities that used to be ingested and are not

Removed together, taking bronze from 30 landing tables to 26 and silver from 36
datasets to 30:

| Dropped | Why | What was actually lost |
|---|---|---|
| `issue_field_values` | a re-shredding of the same `payload:fields` object the issue row already carries whole, minus nulls | nothing |
| `issue_comments` | the comment collection is still embedded in the issue payload | comment bodies at row grain; the count is a column, the content is in `payload` |
| `issue_worklogs` | same — embedded in the payload | worklogs at row grain |
| `issue_changelog` | **this is the real loss** | Jira's exact transition times, and the one thing here the managed connector does not offer |

The changelog is worth spelling out, because it is the only genuine capability gap.
With it, `silver_issue_change` gave you every value a field ever held and the exact
instant it changed. Without it, `silver_issue_scd2` is history *at extraction
granularity*: two transitions between two runs show as one version. A time-in-status
query is still perfectly answerable off `silver_issue_scd2` — [`docs/queries.md`](queries.md)
has one — it is just answered at the resolution the schedule gave you, not at Jira's.

Gone with them: `silver_issue_scd2_changelog`, `silver_issue_change`,
`silver_issue_worklog` and its CDC target, `silver_issue_comment`, and
`silver_issue_field_value`. `silver_field_mapping_error` lost `field_never_populated`
and `unmapped_common_field`, the two checks that read `issue_field_values`.

An `issue_scd2_changelog:` block left in a conf file is not silently ignored — it
produces a `retired_setting` **warning** naming the table that no longer exists and
saying nothing replaces it.

### 3.2 Out of scope by design

* **No gold layer.** Silver stops at "one row per thing that happened, in plain
  columns", which is the last point at which the facts are unambiguous. Cycle time,
  sprint commitment, epic rollups and "what counts as delivered" each need a
  definition somebody owns, and a definition living in the layer everybody reads is
  a definition nobody can change. Sketched in [`docs/silver.md` §10](silver.md).
* **No aggregates in silver.** Dwell time, cycle time and hierarchy rollups were
  removed deliberately, not merely never written.
* **Attachment binaries.** Metadata is in the issue `payload`; files are not
  downloaded.
* **JSM / Service Desk, Confluence, plans and roadmaps** — no endpoints.
* **Webhooks.** Deletes come from the audit log instead; webhooks would need a
  public endpoint and a delivery guarantee this design does not want.

### 3.3 Limits you inherit rather than choose

* **Sub-minute freshness is unreachable.** JQL has minute resolution and the search
  index is eventually consistent. Hourly is the honest target.
* **Delete detection inherits the audit log's limits.** Records expire after the
  site's retention; a deleted *project* is one audit record rather than one per
  issue, so nothing tombstones those issues; and an issue moved and then deleted
  inside one interval is recorded under a key bronze does not hold.
* **`silver_audit_records` starts when ingestion does.** The first run reaches
  `audit_initial_days` (default 30) back and no further, so it is not a historical
  archive — it becomes one from the day you deploy.
* **Watchers cost one request per watched issue.** There is no bulk endpoint; it is
  the worst ratio in the extractor and the first thing to drop if you do not need it.

---

## 4. Schema evolution

Schema evolution here has an unusual property worth stating first: **the landing
layer never breaks.** A new custom field, a changed field type, an entirely new
object shape — bronze absorbs all of it, because the payload is one `VARIANT` column
and nothing infers a schema. What can break is always downstream, in a *projection*
or in the *mapping*, and both of those rebuild from bronze with no Jira calls.

That gives a single rule of thumb:

> Anything that changes how a payload is *read* is a config or code change plus a
> refresh. Nothing that changes what Jira *sends* requires either.

### 4.1 The change classes

| Change | Automatic? | What you do | Refresh needed |
|---|---|---|---|
| A new custom field appears in Jira | yes — it lands in `payload` from the next run | nothing, until you want it as a column | none |
| You want that field as a canonical column | no | add an entry to **all three** `conf/*.yml` | full refresh `silver_issue_current` + `silver_issue_scd2_states` |
| A canonical field's Jira id changes | no | **bound** the old rule, add the new one — [§6](#6-standardising-a-field-that-diverged) | same two tables |
| A canonical field is retired | no | delete the entry once no replay can reach a payload it covered | same two tables |
| A canonical column is renamed | no | rename in all three conf files; it is a new column and the old one disappears | same two tables |
| `issue_scd2.tracked_columns` edited | no | edit the conf block | full refresh `silver_issue_scd2_states` |
| A new Jira reference entity | no | one `FullSpec` dict entry in `specs.py` | deploy; the new tables appear |
| A dimension projection changes | no | edit `silver/reference.py` | next silver update — it is a materialized view |
| A system column added to the issue tables | no | edit `SYSTEM_COLUMNS` in `silver/schema.py` | full refresh both issue tables |
| A table renamed via prefix/suffix | no | change the bundle variable | bronze rename re-reads the whole Volume; read [`docs/pipeline.md` §5.5](pipeline.md) first |

The recurring "full refresh both issue tables" is not incidental. They are the only
two silver datasets that are **not** materialized views — they are `AUTO CDC` targets
fed by streams — so a mapping change is not picked up without one. A new canonical
column otherwise arrives NULL on every row already merged, and on the SCD2 side the
mapping feeds `state_hash`, so a stale mapping leaves the **row set** wrong rather
than one column NULL. Everything else in silver picks the change up on the next
update for free.

### 4.2 Production scenarios

Twenty things that actually happen on a live Jira site: what each does to *this*
implementation, how you find out, and what you do about it. The last nine are the
ones with no diagnostic, or a misleading one — read those even if you skip the rest.

---

**S1 — A Jira admin renames a custom field.**

*What breaks:* nothing. The mapping is keyed on `customfield_NNNNN`, not on the
display name. The name changes in `silver_issue_fields` on the next run.

*Signal:* `silver_field_mapping.jira_field_name` shows the new name. No error row.

*Action:* none. If a `description:` in the conf file quoted the old name, update it
for the humans.

---

**S2 — A Jira admin moves a value onto a different custom field, site-wide or for
some projects.**

*What breaks:* the canonical column goes NULL from the cutover onward, because the
rule still names the old id.

*Signal:* the column is NULL only for recent rows while `silver_field_mapping_error`
is empty — a mapping that is *valid* but no longer *true*. Nothing else catches this
for you.

*Action:* the whole of [§6](#6-standardising-a-field-that-diverged). Bound the old
rule with `effective_until`, add the new rule with `effective_from`. Do **not**
simplify the file to the new id alone: the next full refresh would read it out of
payloads that never carried it and blank the entire pre-migration history — the
values, and, because the canonical columns feed `state_hash`, the SCD2 versions too.

---

**S3 — A Jira admin deletes a custom field that a rule still names.**

*What breaks:* nothing on the ingestion path; the column resolves to a typed NULL.

*Signal:* depends on whether the rule is still in force, and that distinction is the
point.

* Rule in force now → `unknown_field_id`, **error**.
* Rule expired (`effective_until` in the past) → `retired_field_id`, **info**, whose
  message says this is what a completed migration looks like and that the bounded
  rule is still correctly resolving the payloads inside its window.

*Action:* on `unknown_field_id`, either the deletion was a mistake or the rule needs
bounding. On `retired_field_id`, nothing — delete the rule only once bronze holds no
payload from inside its window ([§6.8](#68-retiring-a-bounded-rule-for-good)).

---

**S4 — A conf file is promoted between environments without re-checking the ids.**

*What breaks:* every rule carrying the wrong environment's id resolves to NULL for
every issue. Silently, because a Jira field that does not exist is indistinguishable
from a field nobody filled in.

*Signal:* this is the headline check. `unknown_field_id` at **error**, one row per
(canonical field, project), with a message pointing at
`SELECT field_id, field_name FROM silver_issue_fields`. `environment_mismatch`
catches the cruder version — the file's own `environment:` key disagreeing with the
environment the pipeline was told to load.

*Action:* fix the ids, redeploy, full-refresh both issue tables.

*Prevention:* `tests/test_fieldmap.py` refuses a field id that appears in two
environment files at all, because that is precisely what a copied-and-not-re-checked
conf file looks like. It also enforces that every canonical name exists in all three
files: a name in one and not another is a column that appears and disappears with the
deploy target, which is the problem the layer exists to solve.

---

**S5 — A new project onboards and keeps its estimate in a different field.**

*What breaks:* `story_points` is NULL for that project only.

*Signal:* `silver_field_mapping` for that project shows `resolution = 'unmapped'`, or
`'site'` pointing at a field that project does not populate. No error row — nothing
is wrong with the file.

*Action:* add a project-scoped `sources:` entry. Rule 1 (a named project beats `*`)
means it disturbs no other project.

---

**S6 — Two canonical fields end up wanting the same field id.**

The real case: `customfield_11016` holds story points everywhere except OPS, where it
holds a T-shirt size. Claiming it for `tshirt_size` in OPS only stops it being
coerced to `double` there and gives it a name that says what it holds.

*Signal:* not an error — `shadowed_by_project_rule` at **info**, and
`silver_field_mapping` for `story_points` in OPS shows `resolution = 'shadowed'`,
`shadowed_by = 'tshirt_size'`. That is rule 2 working as intended.

The genuine conflict — two canonical fields claiming the same id *and* the same
sub-path, in force at the same time — is `ambiguous_claim` at **warning**. Two fields
reading *different* sub-paths of one id (`$[*].id` and `$[*].name`) are complementary
and legal; that is rule 3.

---

**S7 — A field changes type as well as owner.**

An option field read as `string` is replaced by a Jira number field.

*What breaks:* this is the one case a time window **cannot** express. A canonical
field declares one `type` for all of its windows, so the type would be wrong on one
side of the cutover whichever way you declare it.

*Signal:* `type_mismatch` at **warning** — the declared type needs a Jira field of one
type and Jira reports another. Raised only for rules **in force now**, and the
sub-path exemption is narrower than it sounds: a *top-level* array wildcard
(`$[*]`, `$[*].id`) still requires the field itself to be an array, so
`array<...>` rules are checked. Only the numeric and temporal branches sit behind
"reads the whole field", because a `bigint` plucked out of an option object with
`$.id` says nothing about the field being a Jira `number`. `string` is never
flagged either way, which is correct for options, users and versions — and is also
why [S13](#42-production-scenarios) slips past it.

*Action:* declare a **second canonical field** and coalesce the two in gold. Do not
try to express it as two windows of one name.

---

**S8 — A project is archived, or deleted.**

*Archived* is handled: `projects` is fetched with `status=live,archived`, so an
archived project keeps coming back and `is_archived` says so. Nothing disappears.

*Deleted* is not, and deliberately. Deleting a project is a single administrative
action, so there is no per-issue `ISSUE_DELETE` record and nothing tombstones those
issues. There is no automatic path for this: one audit record standing in for
thousands of deletions is too much leverage to hand to a heuristic.

*Signal:* bronze issue counts higher than Jira's for that project
([§7.6](#76-cross-checking-against-jira)); `silver_audit_records` where
`object_item_type_name` mentions a project and the summary mentions a deletion.

*Action:* confirm the project is genuinely gone rather than archived, then remove the
issues explicitly.

---

**S9 — A workflow changes: new statuses, renamed statuses.**

*What breaks:* nothing structurally. `status_id`, `status_name`,
`status_category_key` and `status_category_name` all come off the payload, and
`silver_status` refreshes from the newest run.

*What to watch:* anything downstream keyed on `status_name`. `status_category_key`
(`new` / `indeterminate` / `done`) is the only status attribute stable enough to base
a cycle-time definition on — workflow names are not. And if `tracked_columns` names
`status_name` while a bulk rename sweeps the site, expect one SCD2 version per issue
on the next run: real, but not what anyone meant.

---

**S10 — A new Jira entity has to be ingested.**

*Action:* one `FullSpec` dict entry in `specs.py`. `00_landing.py` and
`30_dimensions.py` both iterate the registry, so the entity gets its bronze landing
table *and* its silver dimension on the next deploy. The dimension starts on a
generic `id` / `name` / `description` projection and **says so in its table
comment**, so it is never silently wrong; give it real columns with a `REFERENCE`
entry in `silver/reference.py` once you know what they should be.

*Caveat:* both loops use a factory function so each closure captures its own entity.
Decorating inside a bare `for` closes over the loop variable, and every view ends up
reading whichever entity happened to be last.

---

**S11 — Someone renames the tables.**

Two independent prefix/suffix pairs, and they are separate because the renames cost
wildly different amounts. Renaming the **silver** tables is cheap: apart from the two
`AUTO CDC` targets, every silver dataset is a materialized view. Renaming the
**bronze** tables drops each streaming table and creates a new one with a fresh Auto
Loader checkpoint, which re-reads every file in the Volume — and resets the silver
streams consuming it.

One combination is refused up front: both layers share the schema and 23 entity
names, so clearing **both** prefixes, or setting them to the same value, would publish
those 23 twice. `naming.assert_distinct` raises, naming the *setting* rather than the
table. Clearing just one is legal.

Two traps: the pipeline **drops tables it no longer defines**, so a rename retires the
old names and their data. And the extract task must be given the matching
`--bronze-table-prefix` / `--bronze-table-suffix`, or the audit sweep looks for the
issues table under the wrong name and defers every delete indefinitely. A bundle
deploy wires both from the same variables; a hand-rolled job definition is where this
bites.

---

**S12 — A rule is bounded and the replacement is never added.**

The half-done version of the [§6](#6-standardising-a-field-that-diverged) procedure,
and **the most dangerous scenario in this list, because it produces no diagnostic row
at all.**

*What breaks:* the canonical column resolves to a typed NULL for every payload
observed after the cutover. The compiled SQL is honest about it:

```sql
CASE WHEN _extracted_at < try_to_timestamp('2026-08-20T00:00:00.000+0000', ...)
     THEN try_variant_get(payload, '$.fields.customfield_100', 'double')
     ELSE CAST(NULL AS DOUBLE) END
```

*Why nothing fires:* `unknown_field_id` and `retired_field_id` both need the field to
be **absent from Jira** — it still exists. And `uncovered_window` reports **interior**
gaps only: the check skips the first and last element of a timeline, because a
timeline that starts or ends unmapped is a field being introduced or decommissioned,
which is ordinary. A trailing unmapped stretch *is* the last element.

*Signal:* it is in `silver_field_mapping`, not the error table, and this query is
worth bookmarking:

```sql
SELECT canonical_name, project_key, effective_from, effective_until
FROM   main.bronze.silver_field_mapping
WHERE  is_current_rule AND resolution = 'unmapped';
```

*Action:* add the successor rule with `effective_from` naming the **same instant** —
the bounds are half-open, so `effective_until: X` and `effective_from: X` meet
exactly. Deploy, full-refresh both AUTO CDC targets.

---

**S13 — A single-select field becomes multi-select.**

Common, and the second silent one.

*What breaks:* `extract: "$.value"` on a field that now returns an array.
`try_variant_get(payload, '$.fields.customfield_X.value', 'string')` over an array
returns NULL. Issues edited after the change read NULL; issues nobody has touched keep
their old value — so the column becomes **half-populated by edit recency**, which
reads as "users stopped filling it in".

*Why the checks miss it:* `type_mismatch` never flags `string` in either direction,
and a sub-path `extract` is exempt from the scalar branches anyway. The check that
*would* have caught it — `field_never_populated` — went with `issue_field_values`
([§3.1](#31-four-entities-that-used-to-be-ingested-and-are-not)). **There is no
automated fill-rate signal for canonical columns.** Worth adding one to your own
monitoring:

```sql
SELECT project_key,
       round(100 * count(story_points) / nullif(count(*), 0), 1) AS pct_populated
FROM   main.bronze.silver_issue_current GROUP BY project_key ORDER BY 2;
```

*Action:* this is [S7](#42-production-scenarios)'s answer, not a window. `type` is
declared per canonical field, not per window, so `string` and `array<string>` cannot
be two sides of one cutover. Declare a second canonical field and coalesce in gold.

---

**S14 — A project key is renamed.**

Jira permits it, and issue keys change with it. This is the gap in the §6 mechanism:
project scoping has **no time dimension** — only the field rule does.

*What breaks, in three places:*

1. The compiled branch is `project_key IN ('IOS')`. New payloads carry the new key,
   the branch stops matching, and the project silently falls through to the site
   `ELSE`.
2. **Old payloads still carry the old key**, so a full refresh still needs the old
   branch for the pre-rename history. Correctness requires listing *both*:
   `projects: ["IOS", "MOB"]`.
3. `unknown_project` then fires at **error** — and never stops. It is a whole-table
   anti-join of every project key the file mentions against the project dimension,
   with no `is_current_rule` filter and no window awareness.

*The asymmetry worth knowing:* `retired_field_id` was deliberately downgraded to
`info` so a completed field migration leaves no standing red row. **There is no
equivalent for a retired project key.** Listing both keys — which is what correctness
requires — permanently violates the "empty means healthy" contract of
`silver_field_mapping_error`.

*Action:* list both keys and accept the standing error, documenting why; or drop the
old key once bronze holds no pre-rename payload. Either way, full-refresh both issue
tables.

---

**S15 — A site import or sandbox refresh reassigns custom field ids.**

Jira does not recycle ids on one site, but a site-to-site import, a sandbox refresh or
a `prd → uat` restore does: the same `customfield_10554` now backs a different field.

*What breaks:* every rule silently reads the wrong field. Types often still match, so
`type_mismatch` stays quiet. **The column is populated, plausible, and wrong** — the
worst failure class in the system.

*Signal:* nothing automatic. `unknown_field_id` only fires if the id vanished
entirely. The manual check is the one the unknown-field message already points at:

```sql
SELECT canonical_name, field_id, jira_field_name, canonical_type, jira_field_type
FROM   main.bronze.silver_field_mapping
WHERE  is_current_rule AND field_id IS NOT NULL
ORDER  BY canonical_name;
```

`jira_field_name` is joined live from `silver_issue_fields`, so a name that no longer
matches the rule's `description:` is the tell.

*Action:* make "diff `jira_field_name` against the descriptions" a standing
post-restore step. `tests/test_fieldmap.py` prevents the environment-copy version of
this by refusing a field id that appears in two conf files at all.

---

**S16 — A reference endpoint is partially refused, and a dimension silently shrinks.**

*What breaks:* `newest_run` is a whole-table `max(_seq)`. If a run lands **zero** rows
for an entity, the dimension safely keeps the previous snapshot. If it lands a
**partial** set — some fan-out calls tolerated at 400/403/404 — then `max(_seq)` moves
to this run and the dimension publishes only the partial set. Projects, components,
sprints or groups disappear.

*Blast radius:* if `silver_projects` shrinks, `silver_field_mapping`'s grid loses those
projects, and every rule scoped to them starts reporting `unknown_project` at
**error**. A transient permission blip on one endpoint therefore surfaces as a
*mapping* error, which is a misleading signal — check the row counts before you touch
the conf file.

*Signal:* a task-log line at INFO (deliberately, so routine kanban 400s do not train
people to ignore warnings) plus a row-count drop:

```sql
SELECT count(*) AS projects_now, max(_extracted_at) FROM main.bronze.silver_projects;
```

*Action:* fix the grant. Reference data is re-read in full every run, so the next run
re-lands the complete set and the materialized view self-heals on the next update. No
refresh needed.

---

**S17 — An issue becomes invisible to the token.**

A security level, a permission scheme edit, or a lost Browse Projects grant.

*What breaks:* the issue drops out of `/search/jql`. It is **never tombstoned** —
deletes come only from `ISSUE_DELETE` audit records — so it sits in
`silver_issue_current` forever, frozen at its last payload. Its watcher fetch would 403
and be swallowed, so its watcher collection empties.

*This is deliberate, and it is the design's central bet.* The reconcile sweep was
removed precisely because `GET /issue/{id}` returns the same 404 for a deletion, a lost
grant, a security-scheme exclusion and a revoked token. Any design that treats absence
as deletion erases a project's history the first time somebody edits a permission
scheme. A frozen row is the lesser error.

*Signal:* only the row-count cross-check against Jira
([§7.6](#76-cross-checking-against-jira)) — bronze *higher* than Jira.

---

**S18 — A wrong tombstone: an issue moves, another takes its vacated key, and that one is deleted.**

The one path that can tombstone the **wrong issue with no diagnostic at all**.

*Mechanism:* the sweep prefers `objectItem.id`, but when Jira leaves it empty it falls
back to the key. A key resolving to two issue ids is refused and counted `ambiguous` —
deleting the wrong one is worse than deleting neither. But if bronze holds only the
**old, moved** issue under that key, because the short-lived replacement was created
and deleted between two runs and never ingested, there is exactly one candidate and the
sweep tombstones the moved issue. `tombstoned` +1, no warning.

*Why it does not self-heal:* the self-healing property holds for an issue whose
`updated` moves — a restore from trash bumps it. A wrongly-tombstoned issue is not
edited, so `updated >= watermark − lookback` never re-selects it. It stays deleted
indefinitely.

*Action:* this is the one restatement that is neither Level 1 nor Level 2 — see
[§5.7](#57-recovering-from-a-wrong-tombstone).

---

**S19 — An entity is retired.**

*What breaks:* removing an entity from the registry deletes its bronze table **and its
data**, and its silver dimension, on the next update — the pipeline drops tables it no
longer defines. **This is the only irreversible schema-evolution action in the
system.** The Volume files survive, so a re-add plus a full refresh recovers the table,
but nothing else does.

*Action:* before removing it, grep silver for reads of it. `tests/test_table_naming.py`
asserts that no read points at a table nobody defines, so it will catch a dangling
reference — but only after you have already deleted the data.

---

**S20 — A new system column collides with an existing canonical name.**

Adding a name to `SYSTEM_COLUMNS` silently **drops** any canonical field already using
it, with `reserved_canonical_name` at **error**.

*Why it is an error and not a warning:* publishing the name twice does not fail as a
duplicate column. It fails as `Reference 'x' is ambiguous`, raised by the *next*
expression that reads it — which is `state_hash` on a streaming view feeding an AUTO
CDC flow. That takes down the **entire silver update, including
`silver_field_mapping_error` itself** — the one table that would have explained the
problem. Dropping the field and reporting it is the only outcome that leaves you
something to read.

`RESERVED_COLUMN_NAMES` is deliberately wider than what is published: it also covers
`_op`, `state_hash`, `valid_from_at`, `valid_to_at` and `is_current`, each of which is
added on the way through the CDC views or the SCD2 projection and would collide just as
hard, one step further from the file that caused it.

---

## 5. Restatement — fixing bad data

### 5.1 What restatement means here

The Volume is the archive. The bronze tables are the replay mechanism. **They are not
the same thing**, and that distinction is the whole of this section.

* Everything in silver is derived. It can be rebuilt from bronze at any time,
  correctly, with no Jira calls.
* Everything in bronze is derived from files in the Volume. It can be rebuilt from
  those, correctly, with no Jira calls.
* Only the files require Jira, and re-fetching them means clearing a watermark.

So restatement is a question of *how far back the wrongness goes*, and the answer
picks the cheapest of three levels.

![The bronze pipeline reads the Volume; silver reads bronze as a stream for the two auto CDC targets and in batch for everything else.](img/refresh.svg)

### 5.2 The three levels

**Level 1 — the reading is wrong. The data is fine.**

A projection has a bug, an `extract` reads the wrong sub-path, a mapping names the
wrong id, a `tracked_columns` list is wrong. The payloads in bronze are correct; what
silver made of them was not.

```bash
# fix the code or conf/<env>.yml, then:
databricks bundle deploy -t <target>
databricks bundle run jira_lakehouse_silver -t <target> --full-refresh-all
```

Rebuilds all 30 silver datasets from the landing tables. No Jira calls, cannot reach
bronze, and typically minutes. **This is the answer to most restatement questions.**

For a targeted fix — which is what every `conf/<env>.yml` edit actually needs —
full-refresh only these two:

```
silver_issue_current
silver_issue_scd2_states
```

Select them in the pipeline UI, or pass them as the CLI's `--full-refresh` table
list (the Pipelines API field is `full_refresh_selection`). Note what is **not** in
that list: `silver_issue_scd2` is a materialized view over the states table and
follows on the next update by itself. Refresh the *states* table, not the projection
over it. The other 28 datasets are materialized views and need nothing.

**Level 2 — bronze is wrong, the Volume is right.**

Rows were pruned out of bronze, a rename orphaned a table, an Auto Loader checkpoint
is suspect, or a landing projection changed.

```bash
databricks bundle run jira_lakehouse_bronze -t <target> --full-refresh-all
# then, and this is not optional:
databricks bundle run jira_lakehouse_silver -t <target> --full-refresh-all
```

The second command is required. `silver_issue_current` and
`silver_issue_scd2_states` read `bronze_issues` with `spark.readStream` — the only
cross-pipeline *stream* in the graph — and a bronze full refresh truncates and
rewrites that table, so the silver update fails with *"Detected a data update in the
source table"*. In one graph the engine cascaded that for you; across pipelines it
cannot see the edge. Every other silver dataset reads bronze in batch and is
unaffected.

This level is expensive: it re-reads every file in the Volume, which is hours on a
large site. It is also why bronze sits behind its own pipeline id rather than one
"Full refresh all" click away from the tables people iterate on.

**Level 3 — the Volume is wrong, or incomplete.**

Only Jira can fix this. Clear the watermark and let the extractor re-fetch:

```sql
DELETE FROM main.bronze.jira_sync_state WHERE entity = 'issues';
```

Then run `jira_lakehouse_ingest`. It re-discovers the origin and works through the
windows over several runs; the watermark advances per window, so it converges even if
each run is cut short by `timeout_seconds`.

Nothing is lost in the meantime. The old records stay in bronze and `AUTO CDC` upserts
over them as the re-fetched payloads land with a higher `_seq`. To backfill *less*
than all history, set `initial_load_from` — but it only takes effect when there is no
watermark, so change it *before* clearing the state row.

**There is a second watermark, and it has a floor.** Restating *deletes* means:

```sql
DELETE FROM main.bronze.jira_sync_state WHERE entity = 'audit_records';
```

which reaches back only `run_start − audit_initial_days` — **30 days** by default.
To restate further you must raise that bundle variable *before* clearing the row,
exactly the same caveat as `initial_load_from`. And beyond the site's own audit
retention (1, 3 or 6 months) nothing comes back at all, however far you reach.

**There is no targeted re-extract.** The CLI exposes no `--jql`, no project filter
and no issue-id list. Restating one project means clearing the whole `issues`
watermark and re-fetching the entire site. Plan Level 3 accordingly — on a large
instance it is a multi-run operation, not a command.

### 5.3 Refresh semantics

| Action | What happens | Jira calls |
|---|---|---|
| Validate | builds the graph, moves no data | none |
| Update (normal run) | Auto Loader reads new files; MVs recompute or update incrementally | none |
| Full refresh a `bronze_*` table | resets its Auto Loader checkpoint, re-reads **every file in the Volume** | none |
| Full refresh a `silver_*` table | truncates and rebuilds from `bronze_*` | none |
| Full refresh all — silver pipeline | rebuilds all 30 silver datasets from the landing tables | none |
| Full refresh all — bronze pipeline | re-reads the whole Volume, and breaks the two silver streams until they follow | none |

### 5.4 The limit of what a replay can do

A full refresh replays the payloads bronze already holds. It changes **how they
resolve**, never **which of them exist**. Two consequences follow, and both are
correct behaviour rather than bugs:

* An issue nobody has edited since a Jira field migration keeps reading the field its
  last payload actually carries. No number of silver refreshes changes that, because
  they replay the same payload. Only a fresh *extract* gives that issue a
  post-migration payload — which is why `silver_issue_current` stays legitimately
  mixed across a cutover.
* `silver_issue_scd2` cannot gain resolution it never had. If two tracked changes
  happened between two runs, no replay recovers the intermediate state, because it was
  never observed.

### 5.5 The pruning trap

Because full refresh rebuilds from `bronze_*`, **the bronze tables are load-bearing,
not archival.** Deleting rows from them by age is a data-loss bug:

```sql
-- WRONG. An issue not touched in 30 days has no snapshot left,
-- so its links disappear entirely on the next refresh.
DELETE FROM bronze_issue_links WHERE _extracted_at < current_timestamp() - INTERVAL 30 DAYS;
```

If you must prune, delete **superseded snapshots**, never a time range:

```sql
-- Safe: keeps exactly the newest snapshot per issue.
DELETE FROM bronze_issue_links AS r
WHERE _seq < (SELECT max(_seq) FROM bronze_issue_links x
              WHERE x._parent_key = r._parent_key);
```

And note which tables may be pruned at all. The batch-read sources — children,
dimensions, audit — tolerate deletes. **`bronze_issues` does not, twice over:** it is
read with `spark.readStream` by both issue flows, so deleting from it breaks the
stream; and `silver_issue_scd2` reconstructs history out of exactly the superseded
snapshots the "safe" prune above removes. Pruning it does not lose current state — it
silently truncates history.

### 5.6 What restatement does to SCD2 history

`silver_issue_scd2` is rebuilt from the same bronze rows in the same sequence order,
so a full refresh converges to the identical row set — *provided the mapping and
`tracked_columns` have not changed*. When they have, the row set is supposed to
change, because `state_hash` is what decides where one version ends and the next
begins. That is exactly why skipping the refresh is worse than doing it: a stale
digest leaves the table quietly describing a state model that is no longer the one in
the file.

Three properties of the rebuilt intervals worth knowing:

* **Version 1 starts when the issue was first observed**, not when Jira created it.
  `created_at` is on every row, so `valid_from_at > created_at` on the earliest
  version is how you see the gap; it is simply no longer filled in.
* **A version opened by a window boundary can have a zero-length interval**, because
  the payload that crosses it is a re-*observation* and its `updated` did not move.
  `interval_is_ordered` passes on equality and will not flag it.
* **An untracked column on a closed interval shows its value as the state *ended*.**
  A payload whose tracked columns are unchanged updates the open row in place rather
  than opening a version. With `tracked_columns: ["*"]` the untracked set is `payload`
  and the audit tail, so this reads as "the last payload that produced this state".
  Narrowing the tracked list reaches further.

### 5.7 Recovering from a wrong tombstone

The case [S18](#42-production-scenarios) produces, and the reason it needs its own
heading: **it is neither Level 1 nor Level 2, and a full refresh makes it worse.**

Bronze holds the right payloads *and* the wrong tombstone, at a higher `_seq`. A full
refresh replays both in sequence order and faithfully reproduces the wrong delete.
Every level that does not call Jira converges on the same wrong answer.

The fix is to make Jira re-land the issue *above* its tombstone:

```sql
-- rewind the issue watermark far enough to re-select the issue
DELETE FROM main.bronze.jira_sync_state WHERE entity = 'issues';
```

Then run the job. The re-landed payload gets a higher `_seq`, so it outranks its own
tombstone even though its `updated` is older than the tombstone's timestamp — which is
precisely why `sequence_by` leads with landing order and trails with business time
([§1.5](#15-silver--where-current-is-decided)).

One mechanical detail: **`SyncState.advance` cannot move a watermark backwards.** The
`MERGE` only updates when the incoming watermark is greater. Rewinding therefore means
deleting the row, or updating it directly — never calling `advance`.

### 5.8 What restatement does not touch

Worth stating, because people assume otherwise:

* **`jira_sync_state` survives every pipeline full refresh.** It is extractor-owned and
  deliberately outside the prefix/suffix knobs, so a pipeline refresh cannot silently
  trigger a backfill and a rename cannot orphan the watermarks.
* **The Volume is never written by a pipeline.** No refresh, at any level, can lose a
  landed file.
* **The schema, the Volume and the grants live in `setup.sql`, outside the bundle** —
  so `databricks bundle destroy` does not take the archive with it. That is why they are
  not bundle-managed ([Appendix C](#appendix-c--configuration-reference)).
* **A bronze full refresh does not re-fetch from Jira**, and a silver full refresh
  cannot reach the Volume.

---

## 6. Standardising a field that diverged

This is the mechanism the design exists for, and the one place where "just fix the
config" is the wrong answer.

### 6.1 The problem

Jira custom fields have no stable identity across sites. "Story Points" is
`customfield_11016` on one instance and `customfield_10554` on the next, because the
number is a per-site auto-increment assigned in whatever order somebody happened to
create fields. Nothing in the payload says the two are the same thing, and nothing
warns you when a projection written against UAT silently returns NULL in production.

Worse, the divergence happens *within* a site: a team migrates its estimate onto a
different field and never backfills the old one, so a single global rule returns NULL
for that project and looks like missing data rather than a mapping problem.

So the mapping is **configuration, per environment** — `conf/dev.yml`,
`conf/uat.yml`, `conf/prd.yml` — declaring canonical names that silver publishes, so
every query downstream is written once and survives a promotion.

### 6.2 The four precedence rules

```yaml
mapping_version: 1
environment: dev

issue_scd2:
  tracked_columns: ["*"]

canonical_fields:
  - name: story_points
    type: double
    description: "Estimate in story points."
    sources:
      - projects: ["*"]
        field_id: customfield_11016
      - projects: ["IOS", "AND"]
        field_id: customfield_11230
        effective_until: "2026-08-20T00:00:00Z"
```

1. **A named project beats `*`.** `story_points` is `customfield_11016` everywhere
   except IOS and AND.
2. **A named project also beats another canonical field's `*`.** If `tshirt_size`
   claims `customfield_11016` for OPS only — because there that field holds
   `M`/`L`/`XL`, not a number — then `story_points` must *not* also read it there, or
   every OPS issue gets a NULL double parsed out of a T-shirt size. It is **shadowed**
   in OPS: explicitly NULL, and the mapping table says which canonical field took the
   id and why.
3. **Two canonical names may share a field id if they read different parts of it.**
   `sprint_ids` (`$[*].id`) and `sprint_names` (`$[*].name`) are complementary, not a
   conflict. Shadowing applies only to the same sub-path of the same field.
4. **Every rule above is also scoped in time.** `effective_from` and
   `effective_until` bound a rule to a half-open interval `[from, until)`, and rules
   1–3 are then read *at that instant*: two rules on one scope clash only if they are
   ever in force together, and a named claim shadows a `*` rule only while both apply.

A `sources:` entry takes **exactly five keys** — `projects`, `field_id`, `extract`,
`effective_from`, `effective_until` — and the key set is closed. That is a deliberate
asymmetry: a typo in `extract` is visibly the wrong value in the first row you look
at, but a typo in `effective_until` leaves the rule *unbounded*, which looks exactly
like a correct file and surfaces months later as a column that went NULL at the
migration. `unknown_source_key` names it, with a did-you-mean.

The `extract` grammar itself — paths, the single-wildcard rule, `adf_text`, the
supported types, and what a NULL or absent key does to each shape — is
[`docs/extract-syntax.md`](extract-syntax.md).

### 6.3 Rule 4, and why deleting a rule is the wrong fix

![Two timelines over payload observation time: deleting the old rule blanks the pre-migration history, bounding it with effective_until preserves it.](img/field-window.svg)

A Jira admin consolidates story points onto `customfield_11016` for every project,
including the mobile ones that had drifted onto `customfield_11230`. The honest
mapping now says so — one `*` rule, no exception. So delete the mobile rule?

**No.** Bronze holds every payload the extractor ever wrote, silver is rebuilt from
those payloads, and in the ones landed before the migration the mobile points are in
`customfield_11230` while `customfield_11016` is empty. Delete the rule and the next
full refresh reads the new id out of payloads that never carried it: `story_points`
is NULL across the entire pre-migration history. And because the canonical columns
feed `state_hash`, `silver_issue_scd2` loses the **versions** as well as the values —
the row set changes, not one column.

Bound the old rule instead. Every payload then resolves through the rule that was in
force when it was read, and the file describes today's Jira *and* every yesterday
bronze still holds.

The same two keys express a site-wide migration with no per-project exception — two
`*` rules meeting at the cutover, which before rule 4 was a `duplicate_site_source`
warning with the second rule silently ignored:

```yaml
    sources:
      - projects: ["*"]
        field_id: customfield_10554
        effective_until: "2026-08-20T00:00:00Z"
      - projects: ["*"]
        field_id: customfield_10999
        effective_from: "2026-08-20T00:00:00Z"
```

### 6.4 Which clock, and why it matters

The window is tested against **`_extracted_at`** — when the extractor *observed* the
payload — never against `updated_at`.

A payload is a snapshot of the site's field layout at read time. An issue last edited
in January and extracted after the cutover carries its points wherever the field lives
*now*; keying on business time would route it to the retired field and return NULL.

`_extracted_at` is also replay-safe. The extractor stamps it into the landed JSONL
line and bronze re-parses it verbatim, so a full refresh off the Volume puts every
payload back in the window it was in the first time.

### 6.5 How it compiles

Project scoping is a `CASE` on `project_key` rather than a join, because the branches
are known when the graph is built — the file names the projects, and `*` is the
`ELSE`. A rule's window is tested in the same `CASE`, against `_extracted_at`, and for
the same reason: it is a literal at build time. That keeps standardisation a pure
projection — no shuffle, no dependency on the project dimension, and the same
expression works over the current snapshot and over historical payloads in the SCD2
build.

Branch order is precedence order — named rules, then shadows, then the `*` rules — and
within each group the windows are disjoint, so at most one branch can match and the
`CASE` is a lookup rather than a sequence of overrides.

Two details that would otherwise be lurking bugs:

* **The bound is folded to a literal carrying its own UTC offset**, never
  `current_timestamp()` and never a bare `TIMESTAMP '…'` that would be read in the
  session timezone. The same mapping cuts over at the same instant whatever either
  pipeline's `spark.sql.session.timeZone` is set to.
* **A mapping with no bounds anywhere emits byte-identical SQL** to the version before
  this feature existed. It is inert until a file uses it.

A tombstone still standardises to NULL on every branch, which is what
`apply_as_deletes` needs. It carries no payload, so `project_key` is NULL and a project
branch is skipped; a purely temporal branch *is* taken, since `_extracted_at` is set on
a tombstone, but its `THEN` reads the payload and yields NULL anyway. Every `THEN` this
builder emits is either a read of `payload` or a typed `CAST(NULL AS …)`.

### 6.6 The procedure

1. **Choose the instant.** Pick a moment in the gap between two extractor runs, so no
   run straddles it:

   ```sql
   SELECT max(_extracted_at) FROM main.bronze.bronze_issues
   WHERE  payload:fields.customfield_11230 IS NOT NULL;
   ```

2. **Bound the old rule** with `effective_until`, and add the new one. If the new rule
   is a `*` rule that already exists, adding nothing is correct — the old scope simply
   falls through to it after the cutover.
3. **Bump `mapping_version`**, so a silver table can be traced to the revision that
   built it.
4. `python tests/test_fieldmap.py && python tests/test_table_naming.py`
5. Deploy to `uat` first, read `silver_field_mapping_error`, then `prd`.
6. **Full-refresh `silver_issue_current` and `silver_issue_scd2_states`.** This is the
   step that gets skipped, because bounding a rule adds no column — it changes the
   value of one already published.
7. **Check with warnings included**, not just errors:

   ```sql
   SELECT severity, check_name, canonical_name, project_key, field_id, message
   FROM   main.bronze.silver_field_mapping_error
   WHERE  severity IN ('error', 'warning')
   ORDER  BY severity, check_name;
   ```

### 6.7 What to expect afterwards

**In `silver_field_mapping`.** The table is grained on (canonical field, project,
**window**), so a project whose field migrated has **two rows** — `effective_until` on
the first, `effective_from` on the second, and NULL bounds where a rule has always
applied. Filter with `is_current_rule` for the single answer that applies to what Jira
holds now, or leave it off and read the timeline:

```sql
SELECT project_key, field_id, effective_from, effective_until, resolution
FROM   main.bronze.silver_field_mapping
WHERE  canonical_name = 'story_points'
ORDER  BY project_key, effective_from NULLS FIRST;
```

A `resolution = 'unmapped'` row between two others is a band nothing covers.

**In `silver_issue_scd2`.** Usually nothing. The digest moves only if the two field
ids held *different values* for that issue — so a migration that copied the values
across resolves identically on both sides and opens no version at all. One that did
not is a real change in what we observed, and a version is the honest answer.

**In `silver_issue_current`.** It stays mixed, and that is correct. Each merged row
carries the values computed from *its own* payload's `_extracted_at`, and incremental
extraction never re-lands an issue nobody edited. A dormant mobile issue keeps
resolving through the retired rule, reading the field its payload actually carries.
Only a full re-*extract* gives those issues a post-migration payload.

**Three checks that fire on a window edit** — all warnings, hence step 7:

| Code | Means |
|---|---|
| `unknown_source_key` | a misspelled key, ignored. `effective_untill` leaves the rule unbounded, which looks exactly like a correct file — the row names the key you meant |
| `duplicate_site_source`, `duplicate_project_scope` | two rules on one scope **in force at once**. Disjoint windows do not trip these |
| `uncovered_window` | two rules that were meant to hand over and do not, leaving a band where the column is NULL. Interior gaps only — an open end is how a field is introduced or decommissioned. The bounds are half-open, so `effective_until: X` and `effective_from: X` meet exactly |

**One safety valve.** Where any rule is time-scoped, the CDC source views gain an
`observed_at_present` expectation. A payload arriving with no `_extracted_at` would
make every window predicate NULL, skip every branch, and silently take the `ELSE` —
the post-cutover rule applied to a payload of unknown vintage. That is the one wrong
answer this feature can produce without saying anything, so it says something. It is a
*warning*, not a drop: the row is still the best record of that issue we have, and
dropping it would trade a wrong story-point value for a missing issue.

The expectation is conditional. With no bounded rule anywhere, `_extracted_at` is pure
traceability and a NULL costs nothing, so it is not declared. For the same reason,
`SilverConfig.standardise` refuses outright an audit tail that drops `_extracted_at`
while a time-scoped column exists, rather than letting Spark raise several frames away
on a column nobody wrote.

### 6.8 Retiring a bounded rule for good

A bounded rule is load-bearing for exactly as long as a replay can still reach a
payload observed inside its window — and that day does not arrive on its own. A silver
full refresh replays `bronze_issues`, and nothing prunes that table, so the rule stays
load-bearing for as long as the table does. It becomes dead weight only once bronze
itself has been rebuilt off a Volume that no longer holds a file from inside the
window.

Meanwhile, if the Jira admin deletes the field, the expired rule produces
`retired_field_id` at **info** rather than `unknown_field_id` at error. That asymmetry
is deliberate: a table whose contract is "empty means healthy" is worth nothing once it
holds a standing false positive. `type_mismatch` narrows the same way — Jira reports a
field's type *now*, which says nothing about how an expired rule's payloads should have
been read.

---

## 7. Diagnostics

Six surfaces, in the order you should reach for them.

### 7.1 Is it running? — `jira_sync_state`

The extractor's own watermark table, owned by the extractor and **not** by either
pipeline, so a pipeline full refresh cannot silently trigger a backfill and a rename
cannot orphan the watermarks.

```sql
SELECT entity, watermark_utc, last_success_at,
       timestampdiff(MINUTE, watermark_utc, current_timestamp()) AS watermark_lag_min,
       rows_landed, notes
FROM   main.bronze.jira_sync_state
ORDER  BY entity;
```

A healthy hourly run keeps `watermark_lag_min` under about 120 — one interval plus the
lookback. Persistently climbing means the extract task is failing or timing out; check
the **job run**, not the pipeline.

During a backfill, `notes` carries `window=<from>..<to> (7/37)`, and the question is
whether the watermark *advances*, not how fast. If it advances every run it is
converging — raise `backfill_chunk_days` or the job's `timeout_seconds`. If it does
not advance at all, the first window is too large to finish inside the timeout: drop
`backfill_chunk_days` to 7 or 1.

### 7.2 Did the mapping resolve? — the two observability tables

**`silver_field_mapping`** — one row per (canonical field, project, window). What the
file actually resolved to *here*: which Jira field id backs `story_points` in project
OPS, whether that came from a named rule, the `*` rule or a shadow, the window it
applies over, and the SQL the standardisation is running. It joins
`silver_issue_fields`, so `field_exists_in_jira`, `jira_field_name` and
`jira_field_type` are on the row.

**`silver_field_mapping_error`** — one row per problem. **Empty is the healthy state.**
Nothing here stops the pipeline: a configuration mistake produces a NULL column and a
row, because the failure being guarded against is a promotion to production that
quietly blanks a dashboard, and the useful artefact then is a list of what broke —
not a pipeline that refused to start and explained nothing.

```sql
-- routine
SELECT severity, check_name, canonical_name, project_key, field_id, message
FROM   main.bronze.silver_field_mapping_error
WHERE  severity = 'error' ORDER BY check_name;

-- after any change that adds or moves a window
... WHERE severity IN ('error', 'warning') ...
```

Thirty-eight codes across three severities; the full index is
[Appendix B](#appendix-b--diagnostic-code-index). The triage shortcuts:

| Symptom | Look for |
|---|---|
| a column is NULL **everywhere** | `unknown_field_id`, `unsupported_extract`, `unsupported_type` |
| a column is NULL where you expected an override | a rule whose `extract` did not compile is **discarded before precedence runs**, so a named project falls through to the `*` rule rather than going NULL — read `silver_field_mapping.resolution` for which rule actually won |
| NULL **in one project** | `silver_field_mapping.resolution` — `'shadowed'` is rule 2 working, `'unmapped'` means no rule covers it |
| NULL **for a date range** | `uncovered_window`, then read the timeline ordered by `effective_from` |
| `silver_issue_scd2` has one row per issue | `check_name LIKE '%tracked%'` — `unknown_tracked_column`, `untrackable_column`, `empty_tracked_columns` |
| a version per extraction run | a self-moving column in `tracked_columns` — `self_moving_tracked_column` at info |
| the two issue tables disagree | expected on an *untracked* column of a *closed* interval; a disagreement on a tracked column of the **open** row means the mapping changed without a full refresh |

### 7.3 Did anything land? — bronze and the task log

```sql
SELECT count(*) AS records, max(_extracted_at) AS newest, count(DISTINCT _run_id) AS runs
FROM   main.bronze.bronze_issues
WHERE  _extracted_at > current_timestamp() - INTERVAL 24 HOURS;
```

Zero rows with a healthy watermark is normal on a quiet hour; zero rows for a day is
not. If you suspect the writer rather than Auto Loader, look at the Volume directly —
`LIST '/Volumes/main/bronze/jira_raw/issues/'`. Files are staged then moved and Auto
Loader only matches `*.jsonl.gz`, so a partial file is never read; a non-empty
`_staging/` directory means a run died mid-flush and is safe to delete.

The failure mode that **cannot** be seen in the data is a reference entity whose
requests were all refused. `newest_run` takes a whole-table `max(_seq)`, so an entity
that lands nothing keeps the previous run's snapshot: the table goes on looking healthy
and quietly stops updating. That is why tolerated errors are reported per entity in the
task log rather than swallowed:

```
WARNING security_schemes: landed 0 rows and 1 request(s) were refused {403: 1}.
        403 with an admin token means a permission regression, not an empty site
INFO    sprints: 1 request(s) refused {400: 1} - rows landed anyway, so this entity is partial
```

The INFO line is routine — most fan-out specs 400/404 on kanban boards and
team-managed projects by design. **The WARNING is not.**

Also in the task log: `jira api requests this run: N`. If N climbs run over run without
the changed-issue count climbing, something is fanning out more than you think —
usually the per-issue watcher list. Sustained `429` with
`RateLimit-Reason: jira-burst-based` means the steady-state rate is too high; lower
`requests_per_second`.

### 7.4 Did the deletes apply? — the audit trail

Every delete has a record on both sides, permanently. Jira's:

```sql
SELECT created_at, object_item_name AS issue_key, author_account_id, remote_address
FROM   main.bronze.silver_audit_records
WHERE  is_issue_delete ORDER BY created_at DESC;
```

and ours — tombstones are gone from `silver_issue_current` but live forever in
`bronze_issues`:

```sql
SELECT _key AS issue_id, _extracted_at, _run_id
FROM   main.bronze.bronze_issues WHERE _op = 'D' ORDER BY _seq DESC;
```

A row in the first with no match in the second is a delete seen and not applied.
Usually correct — an issue created and deleted between two runs was never ingested —
but this is where a systematic problem shows.

The sweep's per-run stat block is in the task log and summarised in
`jira_sync_state.notes` for `entity = 'audit_records'`:

| Field | Meaning if non-zero |
|---|---|
| `tombstoned` | deletes applied this run |
| `unresolved` | `ISSUE_DELETE` records whose key is not in bronze — normally issues never ingested |
| `ambiguous` | a key mapping to two issue ids; nothing was deleted for these |
| `deferred` | the bronze issues table did not exist; the window is held for next run |
| `windows_split` | windows that hit the 1000-record ceiling and were bisected |

One more bound worth knowing, because it does not appear in the stat block at all:
the job passes `--max-deletes-per-run=5000`. On hitting the cap the sweep logs an
error **once**, stops applying deletes for that window, and returns — but the run
still check-points that window's watermark. Only a *deferral* holds the watermark
back. So deletes dropped by the cap are recoverable only through the `lookback`
overlap on the next run; a mass deletion larger than the cap needs the cap raised,
or the audit watermark rewound ([§5.2](#52-the-three-levels)).

Two of those are incidents rather than warnings:

* **`unresolved` climbing steadily while `tombstoned` stays at zero** is the signature
  of a broken key lookup — check that the extract task resolves the same table name
  the pipeline publishes.
* **`deferred` still climbing a day later** is a correctness incident, not a warning.
  One run of it is normal on a first deployment and after a bronze rename; beyond that,
  either `publish_bronze` is not running (it is skipped whenever `extract` fails, for
  any reason) or the extractor and the pipeline disagree about the table's name.
  Deferring is only safe for as long as the audit log keeps the records. Unblock it by
  running the bronze pipeline on its own — it reads the files already in the Volume and
  does not need `extract` to run first.

A related check, resurrections — a tombstone undone by a later upsert, which is the
mechanism that restores an issue pulled out of the project trash:

```sql
WITH ops AS (
  SELECT _key, _op, _seq,
         lag(_op) OVER (PARTITION BY _key ORDER BY _seq) AS prev_op
  FROM   main.bronze.bronze_issues
)
SELECT _key AS issue_id, count(*) AS resurrections
FROM   ops WHERE prev_op = 'D' AND _op = 'U'
GROUP  BY _key ORDER BY resurrections DESC;
```

A handful is the mechanism working as designed. Many, repeatedly, means either issues
are being restored from the trash a lot or a tombstone is racing an upsert inside a
run — which should be impossible now that the sweep runs after the issue extraction.

### 7.5 Pipeline-native observability

Expectations and flow progress land in the Lakeflow event log:

```sql
SELECT timestamp, event_type, message
FROM   event_log(TABLE(main.bronze.silver_issue_current))
WHERE  event_type IN ('flow_progress', 'update_progress')
  AND  timestamp > current_timestamp() - INTERVAL 6 HOURS
ORDER  BY timestamp DESC LIMIT 50;
```

Expectation failures surface under `flow_progress` → `data_quality`. The declared
expectations, and what each is actually asserting:

| Dataset | Expectation | Action | Asserts |
|---|---|---|---|
| every `bronze_*` | `has_key` | **drop** | the landing envelope resolved a key |
| every `bronze_*` | `has_sequence` | **drop** | the row can be ordered |
| `issue_changes` (CDC source) | `issue_key_resolves` | warn | every non-tombstone payload resolves an issue |
| `issue_changes` | `project_key_resolves` | warn | …and a project |
| `issue_changes`, `issue_states` | `observed_at_present` | warn | `_extracted_at` is set — **declared only when a rule is time-scoped** |
| `issue_states` | `state_is_dated` | warn | the sequence is not NULL; a NULL one would sort ahead of every real state and be silently ignored |
| `silver_issue_scd2` | `interval_starts` | warn | the interval has a start |
| `silver_issue_scd2` | `interval_is_ordered` | warn | a payload never arrives with an `updated` older than the state it replaces |

Both bronze drops should be permanently zero. A non-zero count there is a bug in
`landing.py`, not bad source data.

### 7.6 Cross-checking against Jira

```bash
curl -s -u "$JIRA_EMAIL:$JIRA_TOKEN" \
  -X POST "https://acme.atlassian.net/rest/api/3/search/approximate-count" \
  -H 'Content-Type: application/json' -d '{"jql":"project = ABC"}'
```

```sql
SELECT count(*) FROM main.bronze.silver_issue_current WHERE project_key = 'ABC';
```

Slightly lower right after a run is expected — index lag. **Higher means tombstones
are not being applied.** Check, in order: is the audit sweep running at all
(`jira_sync_state` for `audit_records`); is it resolving keys (`unresolved` in the run
log); and was the *project* deleted rather than its issues, which is the one case
nothing tombstones ([S8](#42-production-scenarios)).

Two day-one checks worth running once after the first successful pipeline run, because
they depend on *your* Jira rather than on the code: whether `silver_sprints` is really
one row per sprint on your board layout, and whether each dimension projection actually
found anything (a path that does not match your site's payloads comes back NULL rather
than failing). Both queries are in [`docs/queries.md`](queries.md).

---

## Appendix A — table inventory

### Bronze — 26 streaming tables

Every one has the identical shape. `{prefix}_<entity>_{suffix}`, prefix defaulting to
`bronze`.

**Watermarked (4):** `issues`, `issue_links`, `issue_watchers`, `audit_records`

**Full refresh (22):** `application_roles`, `boards`, `issue_fields`, `issue_types`,
`permission_schemes`, `priority`, `project_board`, `project_categories`,
`project_components`, `project_permissions`, `project_role_actor`, `project_roles`,
`projects`, `resolutions`, `security_level`, `security_schemes`, `sprints`, `status`,
`status_category`, `user_group`, `users`, `version`

Two more are extracted and not published: `_groups` and `_project_roles`, which exist
only to drive fan-out.

### Silver — 30 datasets

| Dataset | Build | Grain |
|---|---|---|
| `silver_issue_current` | AUTO CDC SCD1 (**streaming**) | one row per issue id |
| `silver_issue_scd2_states` | AUTO CDC SCD2 (**streaming**, internal) | one row per state, interval as the raw sequence struct |
| `silver_issue_scd2` | materialized view over the above | one row per observed tracked state, interval unwrapped |
| `silver_issue_link` | `latest_child_snapshot` | one directed link |
| `silver_issue_watcher` | `latest_child_snapshot` | one (issue, watcher) |
| `silver_audit_records` | `newest_row_per_key` | one audit record |
| `silver_field_mapping` | literal frames × the project dimension | (canonical field, project, window) |
| `silver_field_mapping_error` | literal frames + checks against Jira | one problem |
| 22 dimension views | `newest_run` | one row per reference entity row |

Plus `jira_sync_state` — the extractor's watermark table, in the same schema but owned
by neither pipeline.

---

## Appendix B — diagnostic code index

Every code `silver_field_mapping_error` can carry.

### From the file's structure — `silver/fieldmap.py`

| Code | Severity | Trigger |
|---|---|---|
| `environment_mismatch` | error | the file's `environment:` disagrees with the environment loaded |
| `missing_mapping_version` | warning | no `mapping_version:`; recorded as 0 |
| `retired_setting` | info / warning | a top-level key that used to be read — `scd2` → info, `issue_scd2_changelog` → warning |
| `unknown_setting` | info | an unrecognised top-level key, or an unrecognised key inside a table block |
| `malformed_field` | error | a `canonical_fields` entry that is not a mapping |
| `invalid_canonical_name` | error | the name fails the identifier pattern, or collides with a reserved column |
| `duplicate_canonical_name` | error | two entries with the same name |
| `unsupported_type` | error | `type:` outside the supported set |
| `no_sources` | error | a canonical field with no `sources:` |
| `malformed_source` | error | a `sources:` entry that is not a mapping |
| `invalid_field_id` | error | `field_id` missing or not a string |
| `invalid_projects` | error | `projects` is not a list |
| `invalid_project_key` | error | a project key fails the pattern |
| `redundant_projects` | warning | `"*"` mixed with named keys in one entry |
| `unknown_source_key` | warning | a key outside the closed five, **with a did-you-mean** |
| `invalid_effective_bound` | error | a bound that is not a parseable instant |
| `empty_effective_window` | error | `effective_from >= effective_until` |
| `malformed_table_settings` | warning | the `issue_scd2:` block is not a mapping |
| `malformed_tracked_columns` | warning | `tracked_columns` empty or not a list — falls back to `*` |
| `redundant_tracked_columns` | warning | `*` mixed with explicit names |

### From resolving precedence

| Code | Severity | Trigger |
|---|---|---|
| `duplicate_site_source` | warning | two `*` rules for one field whose windows overlap |
| `duplicate_project_scope` | warning | two rules on one project whose windows overlap |
| `uncovered_window` | warning | an interior band with a rule either side and none inside |
| `shadowed_by_project_rule` | info | another canonical field's named rule took this id here — rule 2 working |
| `ambiguous_claim` | warning | two canonical fields claim the same id **and** sub-path, in force together |

### From compiling `extract`

| Code | Severity | Trigger |
|---|---|---|
| `unsupported_extract` | error | the expression is not a supported path or function |
| `multiple_array_wildcards` | error | more than one `[*]` |
| `extract_returns_array` | error | a `[*]` path under a scalar `type` |
| `adf_text_needs_string` | error | `adf_text(…)` under a non-string type |

### From the issue tables' own column set — `silver/schema.py`

| Code | Severity | Trigger |
|---|---|---|
| `reserved_canonical_name` | error | the canonical name is already a column of the issue tables. The field is **dropped** — see [S20](#42-production-scenarios) for why this one is worth an error |

### From resolving `tracked_columns` — `silver/schema.py`

| Code | Severity | Trigger |
|---|---|---|
| `untrackable_column` | error | `payload` named — every extraction would open a version |
| `unknown_tracked_column` | error | a name that is not a column of the table; dropped |
| `self_moving_tracked_column` | info | a column that moves without this issue changing; tracked as asked |
| `empty_tracked_columns` | error | nothing in the list survived — falls back to tracking everything |

### From checking against Jira — `pipelines/silver/00_field_map.py`

| Code | Severity | Trigger |
|---|---|---|
| `unknown_field_id` | **error** | a rule **in force now** names a field this site does not have |
| `retired_field_id` | info | an out-of-force rule names a missing field — expired (a completed migration) or not yet started |
| `unknown_project` | error | the rule scopes to a project the site does not have, or the token cannot see |
| `type_mismatch` | warning | the declared type needs a Jira type Jira disagrees with. Current rules only. `array<…>` is checked whenever the wildcard is top-level; the numeric and temporal checks need a whole-field read; `string` is never flagged |

---

## Appendix C — configuration reference

### What the bundle does *not* manage

Two things are deliberately out-of-band, and a deployment fails without them.

**`setup.sql`, run once per environment before the first deploy.** It creates the
schema, creates the landing Volume, and grants `USE SCHEMA, CREATE TABLE` on the
schema plus `READ VOLUME, WRITE VOLUME` on the Volume to the run identity, and
`SELECT` to readers. It is outside the bundle for two reasons, both worth keeping:
a `mode: development` bundle prefixes resource names, which would give you
`bronze_<your_name>` instead of `bronze`; and `databricks bundle destroy` would drop
the schema and take the landing Volume — the replay archive — with it.

**The secret scope.** `jira-email` and `jira-api-token`, read at task start through
the SDK. Nothing secret is ever passed as a job parameter.

**And one permission.** The audit sweep needs `Administer Jira` global permission.
It is the only call that does, and the only one where a 403 is fatal by design —
reporting a clean run would hide that delete detection had stopped
([§1.6](#16-deletes)).

### Bundle variables — `databricks.yml`

| Variable | Purpose |
|---|---|
| `jira_site_url`, `secret_scope` | source and credentials |
| `catalog`, `schema`, `landing_volume` | where everything lands |
| `field_map_env` | which `conf/<env>.yml` silver standardises with. **Defaults to `dev`** — see the warning below |
| `bronze_table_prefix` / `_suffix` | landing-layer names — renaming re-reads the Volume |
| `silver_table_prefix` / `_suffix` | query-layer names — cheap to rename |
| `lookback_minutes` | overlap re-read each run (default 90) |
| `backfill_chunk_days` | window size for a from-scratch load (default 30) |
| `initial_load_from` | floor for the first backfill; empty probes Jira's oldest issue |
| `requests_per_second` | client throttle (default 8) |
| `audit_chunk_days` | size of one audit-log window (default 1 day); smaller means fewer 1000-record bisections on a busy site |
| `audit_initial_days` | how far the audit sweep reaches with no watermark (default 30) |
| `schedule_pause`, `alert_email` | operational |

> **`field_map_env` defaults to `dev` in two places** — the bundle variable, and the
> pipeline's own `spark.conf.get("jira.field_map_env", "dev")` fallback. A deployment
> that sets neither standardises **production payloads with the dev mapping**, which is
> exactly what `environment_mismatch` exists to catch, reached without any conf file
> being wrong. Every shipped target sets it explicitly; a hand-rolled pipeline is where
> this bites.

### Pipeline configuration keys

Both pipelines set `spark.sql.session.timeZone: UTC` and **both** prefix/suffix pairs
— `naming.assert_distinct` reads both to refuse a collision, and a pipeline that knew
only its own pair would compare against the default rather than against what the other
layer is actually deployed with.

| Key | Bronze | Silver |
|---|---|---|
| `jira.landing_root` | ✓ | |
| `jira.bronze_table_prefix` / `_suffix` | ✓ | ✓ (silver reads bronze by name) |
| `jira.silver_table_prefix` / `_suffix` | ✓ (collision check only) | ✓ |
| `jira.field_map_env`, `jira.field_map_path` | | ✓ |

### The wheel / pipeline-source boundary

The pipeline sources live under the package for one-place-for-the-code reasons, but
they are **excluded from the wheel** (`exclude = ["jira_lakehouse.pipelines*"]`): the
pipeline executes them as notebooks, read from the workspace files a bundle deploy
syncs. Shipping them in the wheel as well would put a second, stale copy in
`site-packages`. The same wheel *is* installed into both pipeline environments, so the
transformations can `import jira_lakehouse.specs` and `.naming` — which is what lets
one registry define both the extractor's output directories and the pipeline's tables.

Both pipelines set `root_path` to the `pipelines` directory and differ only in their
glob. A bare trailing `**` is the only pattern the Pipelines API accepts, so everything
under the layer's directory is a pipeline source — keep documentation out of it.

One deploy hazard follows from the glob `../dist/*.whl`: if `dist/` holds **more than
one wheel**, both are installed and two distributions claim the `jira-extract` entry
point. Clear `dist/` before building.

### Testing without Databricks

The mapping file, its precedence rules and the whole `extract` grammar are ordinary
Python in the wheel, so they are unit-testable in a second:

```bash
python -m pytest tests/          # or: python tests/test_fieldmap.py
```

`tests/test_fieldmap.py` enforces the two cross-environment invariants a copied conf
file breaks: every canonical name exists in all three files, and no field id appears in
two of them.

---

*Written against commit `21b5569` — "Scope a mapping rule in time, so a field
migration keeps its history".*
