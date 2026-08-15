# The silver layer

Everything under `src/jira_lakehouse/pipelines/silver/`, plus the vocabulary it
imports from `jira_lakehouse.silver`. Bronze answers *what did Jira say*; silver
answers *what does the business mean*. It never talks to Jira either — it reads
bronze and nothing else.

Two problems justify the layer, and both of them are things no amount of careful
SQL in a dashboard can fix.

**1. Custom field numbers are per-site.** "Story Points" is `customfield_11016`
in dev, `customfield_10234` in UAT and `customfield_10554` in production, because
the number is an auto-increment assigned in whatever order somebody created
fields. A projection written against UAT returns NULL in production and nothing
warns you. Silver resolves the numbers out of the way with a per-environment
mapping file, and publishes stable canonical names.

**2. Jira's shape is awkward to query.** The changelog names fields by localised
display name, links are a two-column inward/outward puzzle, and the interesting
values are buried in a VARIANT. Silver resolves that once, into plain columns at
one row per thing that happened.

What silver deliberately does **not** do is decide what any of it means. Cycle
time, sprint commitment, epic health — each of those is a definition somebody has
to own, and they belong in gold, in one place, where they can be argued with. See
[§10](#10-what-gold-would-do-next).

---

## 1. Where it runs

Same Lakeflow pipeline as bronze, second folder:

```
src/jira_lakehouse/
  silver/               fieldmap  schema  reference  sources   ← from the wheel
  pipelines/
    bronze/   00_landing
    silver/   00_field_map  10_issue_tables  15_issue_scd2_changelog
              20_issue_facts  25_issue_children  30_dimensions  40_audit
```

The split matters when you go looking for something. The seven files under
`pipelines/silver/` decide *what to publish* and need a live `spark`; the four
modules under `jira_lakehouse/silver/` decide *what the columns are* and *where
the rows come from*, and are plain importable Python — which is what lets
`tests/test_fieldmap.py` check the mapping precedence and the SQL grammar without
Databricks.

`resources/jira_lakehouse.pipeline.yml` globs
`../src/jira_lakehouse/pipelines/**`, so both layers
build one graph. **That is the whole answer to "should silver run after bronze".**
Silver reads bronze tables, the reads create dependency edges, and the engine
refreshes `bronze_issues` before `silver_issue_current` before
`silver_issue_change`. There is no schedule to write and no second job to keep in
step, and a full refresh rebuilds both layers consistently from the Volume.

The trade is blast radius: a silver flow that fails fails the update. That is why
nothing in silver raises on bad configuration — see §2.5. If you later want the
isolation, splitting is a `libraries.glob` change plus a second pipeline resource;
the silver modules do not care.

```
   bronze_issues ──────────────► silver_issue_current      (AUTO CDC SCD1)
        │  (full landed history)
        ├────────────────────────► silver_issue_scd2_states (AUTO CDC SCD2)
        │                                  └──► silver_issue_scd2  (projection)
        │
        ├──────────────────────────────┬► silver_issue_scd2_changelog
   bronze_issue_changelog ─────────────┘      ▲ (silver_status,
        │                                     │  silver_issue_types)
        ├──────────────────────────────► silver_issue_change
   bronze_issue_links ────────────────► silver_issue_link
   bronze_issue_worklogs ─────────────► silver_issue_worklog
   bronze_issue_comments ─────────────► silver_issue_comment
   bronze_issue_watchers ─────────────► silver_issue_watcher
   bronze_issue_field_values ─────────► silver_issue_field_value
   bronze_audit_records ──────────────► silver_audit_records
   bronze_<22 reference> ─────────────► silver_<22 dimensions>
   conf/<env>.yml ────────────────────► silver_field_mapping
                                        silver_field_mapping_error
```

Everything with issue-level grain also joins `silver_issue_current` for its spine
or its cascade, `silver_issue_change` joins `silver_field_mapping` to resolve
field names, and `silver_issue_scd2_changelog` joins two dimension views. The
graph is otherwise flat.

`silver_issue_scd2_changelog` is the one dataset at issue-child grain that does
**not** cascade issue deletes, which is unusual enough to say why: a deleted issue
is not in `silver_issue_current`, so the semi-join would drop its every changelog
item and the table would show one version per deleted issue claiming it looked
that way from creation. Skipping the cascade is what makes its delete semantics
identical to `silver_issue_scd2`'s — see [§4](#4-the-three-issue-tables).

---

## 2. The mapping file

`conf/dev.yml`, `conf/uat.yml`, `conf/prd.yml`. The bundle picks one with the
`field_map_env` variable, set per target; the file declares its own `environment`
and the loader cross-checks the two, because running `prd.yml` against UAT is a
failure with no other symptom.

```yaml
mapping_version: 1
environment: dev

issue_scd2:                           # one block per history table
  tracked_columns: ["*"]
issue_scd2_changelog:
  tracked_columns: ["*"]

canonical_fields:
  - name: story_points
    type: double
    sources:
      - projects: ["*"]
        field_id: customfield_11016
      - projects: ["IOS", "AND"]        # migrated, never backfilled
        field_id: customfield_11230
```

### 2.1 The three precedence rules

They exist because a Jira site with more than a handful of projects never has one
clean answer, and each rule earns its place with a case that actually happens.

**1. A named project beats `*`.** The mobile teams moved to a different field.
Without the override, every mobile issue has a NULL story-point column and looks
like missing data rather than a mapping gap.

**2. A named project also beats *another canonical field's* `*`.** In OPS,
`customfield_11016` holds a T-shirt size, not a number. `tshirt_size` claims it
for OPS, and `story_points` is therefore **shadowed** there — its column is
explicitly `CAST(NULL AS DOUBLE)` for OPS rather than a double parsed out of
`XL`. This is the rule people trip over, so it announces itself:

```sql
SELECT canonical_name, project_key, resolution, shadowed_by
FROM   main.bronze.silver_field_mapping
WHERE  resolution = 'shadowed';
```

**3. Two canonical names may share a field id if they read different parts of
it.** `sprint_ids` (`extract: "$[*].id"`) and `sprint_names`
(`extract: "$[*].name"`) both read the sprint field, and both are right. Shadowing
only applies to two fields wanting the *same sub-path*, which is real ambiguity.

Resolution happens in Python at graph-build time, so a canonical column is one
`CASE` over `project_key` rather than a join:

```sql
CASE WHEN project_key IN ('AND', 'IOS') THEN try_variant_get(payload, '$.fields.customfield_11230', 'double')
     WHEN project_key IN ('OPS')        THEN CAST(NULL AS DOUBLE)
     ELSE try_variant_get(payload, '$.fields.customfield_11016', 'double') END AS story_points
```

That keeps standardisation a projection — no shuffle, no dependency on the
project dimension, and the identical expression works over the current snapshot
and over historical payloads in the SCD2 build.

### 2.2 The `extract` grammar

Which *part* of a field's value the column reads, since a Jira custom field is
rarely a scalar. An `extract` the grammar does not recognise is a configuration
error rather than something passed through to Spark to fail later.

| `type` | `extract` | reads |
|---|---|---|
| scalar or temporal | *(omitted)*, `$` | the field's value |
| scalar or temporal | `$.value`, `$.content.content[0].text` | one value at a path |
| `array<T>` | *(omitted)*, `$`, `$[*]` | an array-valued field |
| `array<T>` | `$[*].id`, `$.a.b[*].c` | one value per array element |
| `string` | `adf_text($)`, `adf_text($.content)` | the prose in a rich-text field |

A path is `$` followed by any number of `.key`, `[0]` and `[*]` segments. It
selects one value, unless it crosses an array with `[*]` and then it selects one
per element — which is the whole type rule: exactly one `[*]` needs `array<T>`,
no `[*]` needs a scalar. Two would be an array of arrays, and the only Jira shape
that wants that is a document, which `adf_text` flattens properly.

Types: `string`, `bigint`, `int`, `double`, `boolean`, `date`, `timestamp`, and
`array<>` of the first five.

`date` and `timestamp` go through the string form deliberately. Jira writes
date-only fields as `2026-07-30` and datetime fields as
`2026-07-30T09:15:22.123+0800`; casting the VARIANT straight to TIMESTAMP drops
the offset on the second, which is wrong by the token owner's UTC offset and,
because it is *consistently* wrong, looks fine.

**[docs/extract-syntax.md](extract-syntax.md) is the full reference**: a worked
example for each of the seven shapes a Jira custom field arrives in — option,
multi-select, rich text, date, instant, string, number — the compiled SQL for
each, and what a NULL, an absent key or a value of the wrong shape does to every
one of them.

### 2.3 `tracked_columns`, per history table

Which columns make a new row. **One block per table, named for the table**, since
the two publish different column sets:

```yaml
issue_scd2:
  tracked_columns: ["*"]

issue_scd2_changelog:
  tracked_columns: [status_name, assignee_account_id, story_points, due_date, sprint_ids]
```

`["*"]` — the default for either block, and what you get when a block is absent —
means *every column that table publishes*. On `silver_issue_scd2` that is every
standardised column, system and canonical; on `silver_issue_scd2_changelog` it is
the smaller set Jira keeps a changelog for (§4), minus `updated_at`.

The two lists are independent: narrowing one leaves the other on `*`.

> **This used to be one shared `scd2.tracked_columns`.** That key is no longer
> read — a file still carrying it gets a `retired_setting` info row naming the
> two blocks that replaced it, and both tables track everything until it is
> split. The share was the problem: a name only one table could honour had to be
> silently reinterpreted for the other, so a typo and a deliberate cross-table
> name looked identical.

**A name that is not a column of the table it is written under is dropped**, with
an `error` row naming it. It opens no version — there is nothing there to change —
and the rest of the list keeps working. Four cases, each with its own check name
so the row says *why*:

| Written under | Name | Check |
|---|---|---|
| either | a typo | `unknown_tracked_column` |
| `issue_scd2` | `payload` | `untrackable_column` |
| `issue_scd2_changelog` | `comment_count`, `vote_count`, `watch_count`, `project_name`, the `aggregate_*` rollups, `payload` | `unreconstructible_tracked_column` — Jira records no history, so that table does not publish them at all |
| `issue_scd2_changelog` | `updated_at` | `untrackable_changelog_column` — published, but it is that row's own timestamp, so every entry would be a version |

The last two are real columns of `silver_issue_scd2` and belong in *its* block;
the error message says so.

**`payload` can never be tracked** on either table. It holds every field Jira
returned, including rollups like `aggregatetimespent` that move whenever a nearby
issue does, so hashing it would make nearly every extraction a new version and
turn the SCD2 table back into a copy of `bronze_issues`.

**A list where nothing resolves falls back to `*`, at `error`.** That is the one
place the layer deliberately does *more* than you asked: tracking nothing would
collapse the table to one row per issue and read as a working table, and the
versions missed meanwhile cannot be recovered once the payloads that produced
them age out of bronze — while extra versions can always be narrowed later. The
error row is the loud part; check for `empty_tracked_columns` and
`empty_changelog_tracked_columns`.

### 2.4 What `payload` is for

Both issue tables carry the verbatim Jira object bronze landed as their last
column before the audit tail. It is the escape hatch: anything the system columns
and the canonical mapping did not name is still one VARIANT path away.

```sql
SELECT issue_key,
       payload:fields.description,                        -- ADF, not prose
       payload:fields.environment::string,
       payload:fields.workratio::int,
       payload:fields.attachment[0].filename::string,
       payload:fields.customfield_10105::string           -- not mapped yet
FROM   main.bronze.silver_issue_current;
```

Three things it reaches that nothing else in silver does:

- **System fields with no standardised column** — `description`, `environment`,
  `attachment`, `workratio`, `progress`, and the human-readable
  `timetracking.originalEstimate` strings that respect the site's workday length.
- **Custom fields nobody has standardised yet.** `check_name =
  'unmapped_common_field'` in `silver_field_mapping_error` lists the best
  candidates; until one is promoted, the raw path works.
- **The parts of a *claimed* field a narrow `extract` did not read.** `severity`
  publishes `$.value`, so the option's `id` — the thing that survives a rename in
  Jira, and whose position in the field config is the real ordering — is only in
  the payload.

Mapping a field is still worth doing: a canonical column gets a stable name, a
real type, and portability across environments. `payload` is what stops the
absence of a mapping being a dead end.

On `silver_issue_scd2` the payload is the one that *produced that version*, not
the current one — which is what makes "reconstruct this issue as it stood on 3
March" answerable for fields nobody standardised.

### 2.5 Nothing raises

A configuration mistake produces a NULL column and a row in
`silver_field_mapping_error`. Only an unreadable or structurally empty file
raises, because there is nothing to run at all in that case.

That is a deliberate choice about which failure is worse. The scenario being
guarded against is a promotion to production that quietly blanks six dashboards,
and the useful artefact then is *a list of what broke* — not a pipeline that
refused to start and explained nothing while the rest of the layer, which was
fine, also stopped.

---

## 3. The two observability tables

Read these first when a silver column is unexpectedly NULL.

### `silver_field_mapping`

One row per (canonical field, project). What the file resolved to *here*:

| Column | |
|---|---|
| `field_id`, `extract` | the Jira field in force for this project |
| `resolution` | `project` (named rule), `site` (`*` rule), `shadowed`, `unmapped` |
| `shadowed_by` | which canonical field took the id, when shadowed |
| `jira_field_name`, `jira_field_type`, `field_exists_in_jira` | joined from `issue_fields` |
| `sql_expression` | the SQL the standardisation is actually running |

### `silver_field_mapping_error`

Empty is the healthy state. Six checks, three severities:

| `check_name` | Severity | What it means |
|---|---|---|
| `unknown_field_id` | error | **the headline check** — the id does not exist on this site, which is what a rule copied from another environment looks like |
| `unknown_project` | error | a rule is scoped to a project Jira does not have, or the token cannot see |
| `environment_mismatch` | error | the file says `prd`, the deployment says `uat` |
| `unsupported_type`, `unsupported_extract`, `duplicate_canonical_name`, … | error | static problems in the file |
| `unknown_tracked_column`, `unreconstructible_tracked_column`, `untrackable_changelog_column`, `untrackable_column` | error | a `tracked_columns` block names a column that table does not have; it is dropped and opens no version there (§2.3) |
| `empty_tracked_columns`, `empty_changelog_tracked_columns` | error | nothing in a block resolved, so that table tracks every column instead (§2.3) |
| `type_mismatch` | warning | declared `double`, Jira says `option` — the cast returns NULL rather than failing |
| `field_never_populated` | warning | the id exists but no issue in that project ever had a value; usually a rule written against the wrong project |
| `ambiguous_claim` | warning | two canonical names read the same sub-path of the same field |
| `shadowed_by_project_rule` | info | rule 2 fired — records *why* a column is NULL in one project |
| `unmapped_common_field` | info | a custom field with values in **every** project that nobody has standardised yet: the to-do list for the mapping |
| `retired_setting` | info | the file still carries the shared `scd2.tracked_columns`, which is no longer read (§2.3) |

```sql
SELECT severity, check_name, canonical_name, project_key, field_id, message
FROM   main.bronze.silver_field_mapping_error
WHERE  severity = 'error'
ORDER  BY check_name;
```

---

## 4. The three issue tables

| | grain | built from | columns |
|---|---|---|---|
| `silver_issue_current` | one row per issue | `bronze_issues`, streamed | all |
| `silver_issue_scd2` | one row per state we **observed** | `bronze_issues`, streamed | all |
| `silver_issue_scd2_changelog` | one row per state Jira **recorded** | `bronze_issues` + `bronze_issue_changelog` | fewer (§4.1) |

All three read the same landing table; what differs is how much of it they use.
The first two carry the same columns, from the same definitions in
`jira_lakehouse.silver.schema`: Jira's system fields, the canonical custom fields,
and the verbatim `payload` (§2.4). The third carries a subset, in the same order.

### `silver_issue_current` — one row per issue id

An `AUTO CDC` flow streams `bronze_issues` through the standardisation and merges
it on `issue_id`, keeping the highest `(_seq, _row_seq)` per key and turning a
tombstone into a real row removal. Incremental, which matters because this is the
largest table and the one everything else joins.

The price: **a change to `conf/<env>.yml` needs a full refresh of this table.** A
new canonical column arrives NULL on every row the flow already merged.

### `silver_issue_scd2` — one row per distinct tracked state per issue

The same stream, with `state_hash` computed on the way past, into an `AUTO CDC`
**SCD Type 2** flow that tracks history on the digest alone. A payload whose
tracked columns are unchanged updates the open row; one that moves the digest
closes it and opens the next.

| Column | |
|---|---|
| `valid_from_at` / `valid_to_at` | the interval; `valid_to_at` is NULL for the current version |
| `is_current` | |
| `state_hash` | the digest that defined this state, for debugging |
| `payload` | the verbatim Jira object *as of this version*, not the current one |

Two tables, not one: the flow's target is `silver_issue_scd2_states`, where the
interval is still `__START_AT` / `__END_AT` and typed as the sequence struct.
`silver_issue_scd2` is a projection over it that unwraps those into timestamps —
no window, no join. Query the second; the first is internal and its comment says
so.

Four things are worth being blunt about.

**It is *observed* state history, at extraction granularity.** If a tracked
column changed twice between two hourly runs, only the later value was ever
visible to us, and the table shows one version. No window function fixes that —
which is why `silver_issue_scd2_changelog` exists (§4.1).

**A change to `conf/<env>.yml` needs a full refresh of this table too, and the
failure is worse here.** On `silver_issue_current` a stale mapping means one
column is NULL on old rows. Here the mapping feeds `state_hash`, and `state_hash`
decides where one version ends and the next begins — so a stale mapping makes the
**row set** wrong, not a column. Same for any edit to `issue_scd2.tracked_columns`.

**An untracked column on a closed interval shows its value as the state
*ended*.** The SCD2 flow updates the open row in place when nothing tracked
moved, so the row carries the last payload that produced the state rather than
the first. With `tracked_columns: ["*"]` the untracked set is `payload` and the
audit tail; narrow the list and it reaches further.

**A delete is the end of an interval, not a state.** A tombstone carries no
payload, so publishing it as a version would produce a row where every business
column is NULL — indistinguishable from an issue that was blanked. Instead
`apply_as_deletes` closes the open interval and leaves the history in front of it,
and because a later payload simply opens a newer version, a false-positive
tombstone self-heals here exactly as it does on `silver_issue_current`.

There is no `is_deleted` column: a deleted issue has *no* open row, so
`is_current` is false on every row it has. `silver_issue_current` answers the same
question by absence.

#### What this table does not publish

`version_number`, `is_deleted`, `is_extrapolated_start` and `state_observed_at`
were each a window over an issue's whole history, which is what made the table a
full recompute. `AUTO CDC` computes none of them, and rebuilding them in the
projection would put the shuffle straight back.

| Gone | Instead |
|---|---|
| `version_number` | `row_number() OVER (PARTITION BY issue_id ORDER BY valid_from_at)` — the intervals are contiguous |
| `is_deleted` | no open row for the issue; or its absence from `silver_issue_current` |
| `state_observed_at` | `valid_from_at`, which is now the same value |
| `is_extrapolated_start` | — see below |

**Version 1 now starts when we first observed the issue, not at `created_at`.**
During a backfill those differ by however long the issue existed before ingestion
started, so "as of" queries return nothing for the window in front of an issue's
first extraction. The gap is still visible — `created_at` is on every row, and
`valid_from_at > created_at` on the earliest version marks it — it is just no
longer filled in. `silver_issue_scd2_changelog` still backdates, and still
publishes all four columns, because it computes its history itself.

```sql
-- Every issue as it stood at the end of Q1.
SELECT * FROM main.bronze.silver_issue_scd2
WHERE  valid_from_at <= '2026-03-31'
  AND (valid_to_at   >  '2026-03-31' OR valid_to_at IS NULL);
```

### 4.1 `silver_issue_scd2_changelog` — the same history, without the gap

Same `valid_from_at` / `valid_to_at` / `is_current` / `state_hash`, and the same
query above works against it unchanged. The difference is where the states come
from: Jira's changelog rather than the payloads we happened to land. **A change
that happened between two runs is a version here and is invisible on the SCD2
table.** If the job runs hourly and somebody moves an issue through three statuses
in ten minutes, this table has three rows and the SCD2 table has one.

It is still a materialized view, computing an issue's whole history from the
changelog on every update, which is why it can afford the two windowed columns
the SCD2 table gave up: it also publishes `version_number` and `is_deleted`. It
needs no `is_extrapolated_start`, because its version 1 is a synthetic creation
row dated from `created_at` — genuinely the issue's first state, not an
extrapolation from the first payload we happened to land. When the exact start of
an issue's history matters, this is the table to read.

It carries four more columns the SCD2 table does not, all from the changelog
itself:

| Column | |
|---|---|
| `changed_columns` | every column Jira logged a change for since the previous version, tracked or not — empty on version 1, and never naming a derived column, since the changelog names `status_id` rather than `status_category_key` |
| `changed_by_account_id`, `changed_by_display_name` | who made the change that opened it |
| `change_history_id` | Jira's `historyId` for that transaction; NULL on version 1 |

A version opens where the **digest of the tracked columns** moves, not where a
changelog item happens to name a tracked column. That distinction is load-bearing
for the four derived columns: nothing in the changelog is ever called
`status_category_key`, so `tracked_columns: [status_category_key]` tested by name
would match nothing and publish one row per issue — which looks exactly like a
working table. It also means Jira's occasional no-op item, changing a field to
the value it already held, is correctly not a state.

**Untracked columns are replayed, but do not open a version.** This is the
behaviour to have straight before using it. Every column below is reconstructed
at every instant; only a change to a *tracked* column creates a row, and the
untracked changes that happened since the previous version are carried into it.
Two consequences, both of which look like bugs and are not:

- **A change to untracked columns alone produces no row at all.** If the last
  thing that happened to an issue was an untracked change, the `is_current` row
  predates it and does not show it. `silver_issue_current` is what answers "what
  does it look like now".
- **The row set is not the SCD2 table's row set.** Same issues, different
  boundaries, usually many more of them.

**Which columns survive, and why the rest are gone.** Jira keeps history for the
fields it keeps history for, and that is the whole constraint. These are **not
published here** — not NULL, absent:

```
payload   project_name   comment_count   watch_count   vote_count
subtask_count   aggregate_time_spent_seconds   aggregate_original_estimate_seconds
```

The only value a reconstructed row could carry for any of them is *today's*,
dated to last March, with nothing in the row to say so. Dropping them makes a
query that needs one fail loudly instead; `silver_issue_scd2` observed them
honestly and is the table to read. Everything else is published, in the same
order, filled from one of four places:

| | |
|---|---|
| replayed from the changelog | the 30 system fields Jira logs, plus every canonical field the mapping resolves |
| `created_at`, `creator_account_id` | cannot move, so the current payload is right at every instant |
| `status_category_key`, `status_category_name`, `is_subtask`, `issue_type_hierarchy_level` | joined to `silver_status` / `silver_issue_types` on the **reconstructed** id, so they follow the replay |
| `updated_at`, `status_changed_at` | read off the version's own position in the timeline |

`jira_lakehouse.silver.schema` names all four groups and **raises on import** if a
system column belongs to none of them — a column nobody classified would be
carried from the current payload and published as today's value on a historical
row, which is exactly what this table exists not to do.

**How the replay works.** A changelog item carries the whole prior value as well
as the new one, so this is a lookup rather than a delta replay: a scalar column's
value at any instant is the newest item at or before it, falling back to the
`from` of the earliest item after it, falling back to the current payload for a
column that never changed. Nothing accumulates, so nothing drifts.

`components`, `fixVersions` and `versions` are the exception — Jira logs those
one element at a time, as an add or a remove, never as a snapshot. Those are
folded: un-apply every item backwards from the current value to recover the
starting set, then re-apply forwards. It has to be an ordered fold rather than
set arithmetic, because an element added *and then removed* after the instant
being asked about cancels out under union/except and must not.
`tests/test_fieldmap.py` pins that case.

**Deletes work exactly as they do on the SCD2 table**, which is the reason this
one takes its changelog snapshot *without* cascading issue deletes into it. Every
other dataset at issue-child grain semi-joins `silver_issue_current` and so loses
a tombstoned issue's rows; here that would leave a deleted issue with no changelog
at all, and a single version claiming it looked that way from creation. Instead
the tombstone closes the last interval and sets `is_deleted`, the history in front
of it survives, and a false-positive tombstone self-heals.

**Three limits, all properties of the changelog rather than of the code.**

1. **Values are display text.** Every cast is a `try_`, so a date Jira rendered in
   the site's locale (`30/Jul/26`) recovers as NULL rather than as a wrong date.
   System fields are ISO and unaffected; a custom date field on a site with a
   non-ISO display format is the case to watch.
2. **Custom fields are resolved against the issue's project *today*.** An issue
   moved between projects has its custom fields replayed through the destination
   project's rules. `silver_issue_change` makes the same approximation.
3. **The reference joins are against current reference data.** A status
   re-categorised in the workflow since then reports its category as it is now.

```sql
-- Time in each status, at Jira's granularity rather than the job's.
SELECT issue_key, status_name, valid_from_at,
       timestampdiff(HOUR, valid_from_at, coalesce(valid_to_at, current_timestamp()))
         AS hours_in_status
FROM   main.bronze.silver_issue_scd2_changelog
WHERE  array_contains(changed_columns, 'status_id')
ORDER  BY issue_key, version_number;
```

---

## 5. The per-issue facts and children

Six tables around the spine, one per bronze child entity. Three are *reshaped*
into a grain and vocabulary a query can use directly; three are straight
projections, because Jira's grain is already the one you want.

They are projections and joins — never aggregations. Anything that would require
*defining* something (when work starts, what counts as delivered, which ancestor
is "the epic") is left for gold; see [§10](#10-what-gold-would-do-next).

All six take their rows from `silver.sources.latest_child_snapshot`: the newest
`_seq` per issue is that issue's current collection, so a comment deleted in Jira
is absent from the newest snapshot and therefore absent here, with no delete feed
and no extra API calls. The three plain projections cascade issue deletes with a
semi-join against the spine; the three reshaped ones `inner`-join the spine
anyway, which does the same thing.

### `silver_issue_change`

Every changelog item, with the project's canonical field name joined on and a
`change_category` of `status` / `schedule` / `estimate` / `sprint` / `scope` /
`assignment` / `resolution` / `classification` / `other`. Dates and numbers are
parsed, so `date_shift_days` and `number_delta` are columns.

The canonical join is what makes this portable: Jira names changelog entries by
*display name*, which is localised and renameable, so "the sprint field" is
matched through the mapping rather than through a hardcoded string.

Status transitions are `change_category = 'status'`, with `from_value_id` /
`to_value_id` holding the status ids — join `silver_status` for the category
(`new` / `indeterminate` / `done`) and build dwell time in gold. Sprint membership
is `change_category = 'sprint'`, where Jira writes the field as comma-separated id
lists, so a transition is the difference between two sets rather than one value.

### `silver_issue_link`

One row per directed link. `relationship` reads as a sentence with the issue as
subject — `blocks`, `is blocked by` — which Jira's inward/outward field pair does
not. `related_issue_is_invisible` flags a link into a project the token cannot
see.

The four inward/outward *issue* columns Jira sends are not republished, because
the reshape makes them redundant: `link_direction` says which side
`related_issue_id` sits on, and the other side is always `issue_id`. The two
`link_type_*` phrasings *are* kept — `relationship` picks one of them per row, so
without both you could never recover the reverse wording of a link type.

### `silver_issue_worklog`

Logged effort with the issue's dimensions on it, plus `started_date` for
bucketing, the ADF `comment_adf` and the verbatim `payload`.

The one child with a real delete feed, so the only one that does not use the
snapshot rule: `/worklog/deleted` reports a worklog removed from a live issue,
which no snapshot could infer. It is therefore built in two steps — an AUTO CDC
flow into `silver_issue_worklog_scd` for the worklog deletes, then this view,
which joins the spine and so picks up the issue deletes the feed does not report.
`silver_issue_worklog_scd` is internal; query this one.

### `silver_issue_comment`, `silver_issue_watcher`, `silver_issue_field_value`

Straight projections at child grain, named for the row rather than the collection.
Comment bodies stay Atlassian Document Format in a VARIANT rather than being
flattened to text. `silver_issue_field_value` is the one the mapping checks itself
against — "is this field ever actually populated in this project" is a query
against it (§3).

---

## 6. The dimension views

One materialized view per full-refresh entity — `silver_projects`,
`silver_status`, `silver_users`, 22 in all. Each takes the rows from the newest
extractor run and projects the fields its own endpoint returns; `payload` comes
through too, so anything not projected is one VARIANT path away.

"Newest run" is the entire delete story for all 22: an entity re-read in full every
run and no longer coming back is simply absent from the newest snapshot. It is a
whole-table maximum on `_seq`, not a per-key one — per key would keep the last row
of an entity that has since been deleted, because its newest row is still its
newest row.

The column lists live in `jira_lakehouse/silver/reference.py` rather than in the
pipeline module, so they are an ordinary import and
`tests/test_reference_projection.py` needs no Spark to check them: that every
published entity has a projection, that the aliases are unique and the SQL
balanced, that keys stay STRING, and that a fan-out stamp is only read on an
entity whose `FullSpec` actually writes it.

They are materialized views rather than views because Lakeflow publishes tables
and MVs; there is no declarative published-`VIEW` dataset. For a projection this
thin the refresh is close to free, and the MV brings a schema and a comment in
Unity Catalog that a plain view would not.

Driven off `jira_lakehouse.specs`, so a new `FullSpec` gains its dimension view on
the next deploy exactly as it gains its bronze landing table. The column lists
live in `jira_lakehouse/silver/reference.py` — in the wheel, so they are testable
without a Spark.

**`silver_sprints` is the one exception**, and it is a fix rather than a liberty.
Jira returns sprints per board, so `bronze_sprints` holds one row per
*(sprint, board)* — a sprint surfaced by two boards lands twice — and joining
anything to that grain on `sprint_id` alone would fan out.
The silver view is one row per sprint, preferring the row from the
origin board and falling back to any other, with every board that surfaced it kept
in `board_ids`. Filtering on `board_id = origin_board_id` instead reads cleaner and
silently drops every sprint whose origin board was deleted or is invisible.

### Why the ids are still STRING

Every numeric-looking key silver publishes is a STRING, and that is a decision
rather than an omission. Seven of the 22 reference keys are not numbers at all —
`customfield_10014`, `BROWSE_PROJECTS`, an `accountId` and three composites — so a
uniform BIGINT rule is impossible, and a partial one would have to be applied in
two places, the fact and the dimension, from two different pieces of code. A
mismatch between them is a join that silently returns nothing, which is worse than
`ORDER BY CAST(project_id AS BIGINT)`. Silver keeps the strings Jira sent and
stays internally consistent; gold, which is one layer and one author, is where a
uniform cast is cheap.

---

## 7. Naming

`{prefix}_<entity>_{suffix}`, from `silver_table_prefix` / `silver_table_suffix`,
defaulting to `silver` / empty. Silver is one of two independent pairs — see
[pipeline.md §5.5](pipeline.md).

Both layers share the schema and 23 entity names — the dimension views reuse all
22 reference names verbatim, and both layers carry an `audit_records` — so the two
prefixes are what tell `silver_projects` from `bronze_projects`. Clearing **both**,
or setting them to the same value, would publish those 23 twice;
`naming.assert_distinct` refuses that up front, naming the setting, rather than
letting the pipeline fail later on a duplicate dataset. Clearing just one is fine.

Renaming silver is the cheaper of the two — almost every dataset is a materialized
view over bronze, with no Auto Loader checkpoint to reset and no Jira calls to
repeat. It is still a rename: the pipeline drops tables it no longer defines.

---

## 8. Cost

Two things dominate, and both are recompute rather than incremental update:

**`silver_issue_scd2`.** A window over the whole of `bronze_issues` — every payload
ever landed, not just the current ones. It grows with ingestion history, not with
the issue count, and it stores one `payload` per distinct state, which puts it in
the same size class as a deduplicated `bronze_issues`.

**`silver_issue_scd2_changelog`.** A different shape of expensive. It stores no
`payload` at all, so it is far smaller on disk, but the compute is heavier: one
`groupBy` to collapse changelog items into transactions, then a single window
pass carrying roughly three expressions per published column over every
transaction of every issue. It grows with the number of *changes*, not with
ingestion history, so unlike the SCD2 table it does not get more expensive just
by running for longer. Two of its window frames are unbounded in both directions,
which holds one issue's transactions in memory at a time — fine for the issue
that has been edited four hundred times, and the thing to look at first if an
update starts spilling.

`silver_issue_current` is cheap by comparison, and for a different reason: it is
the one incremental dataset here. Standardisation is two `selectExpr` passes with
no join and no shuffle, applied to the rows arriving in this update rather than to
everything ever landed, and AUTO CDC merges them on the key. Carrying `payload`
costs storage, not compute — VARIANT is shredded columnar, so a query that touches
no payload path does not read it.

Both history tables follow the same rule as `silver_issue_field_value` and
`silver_issue_change`: fine at hundreds of thousands of issues, worth revisiting
beyond that. See [scaling.md](scaling.md). Neither is load-bearing for the rest of
the layer — nothing in silver reads either one — so deleting `issue_scd2` from
`10_issue_tables.py`, or the whole of `15_issue_scd2_changelog.py`, removes that
cost outright and, per §7, removes the table from the schema on the next update.
Narrowing `tracked_columns` is the cheaper first move, and each table's block can
be narrowed on its own.

---

## 9. Runbook

**A canonical column is NULL everywhere**

```sql
SELECT * FROM main.bronze.silver_field_mapping_error WHERE severity = 'error';
```
`unknown_field_id` means the mapping names a field this site does not have —
almost always an id carried over from another environment. Compare against
`SELECT field_id, field_name FROM main.bronze.silver_issue_fields WHERE is_custom`.

**A canonical column is NULL in one project**

```sql
SELECT resolution, field_id, shadowed_by, sql_expression
FROM   main.bronze.silver_field_mapping
WHERE  canonical_name = 'story_points' AND project_key = 'OPS';
```
`resolution = 'shadowed'` is rule 2 working as intended and `shadowed_by` says
which field took the id. `resolution = 'unmapped'` means no rule covers that
project. `field_never_populated` in the error table means the id exists but that
project has never used it.

**Adding a canonical field**

1. Add the entry to **all three** conf files with that environment's field id.
   The names must match across files — a name in one and not another is a column
   that appears and disappears with the deploy target, which is the problem the
   layer exists to solve. `tests/test_fieldmap.py` enforces it.
2. `python tests/test_fieldmap.py && python tests/test_table_naming.py`
3. Deploy, then full-refresh the three issue tables. They rebuild from bronze and
   the landing tables — no Jira calls.
4. Check `silver_field_mapping_error`.

**A history table has one row per issue and nothing else**

That table's `tracked_columns` resolved to columns that never change — or, if the
block names columns the table does not have, they were dropped and the fallback
tracked everything, which is a different symptom. Either way the error table
says which:

```sql
SELECT check_name, canonical_name, message
FROM   main.bronze.silver_field_mapping_error
WHERE  check_name LIKE '%tracked%';
```

`unknown_tracked_column`, `unreconstructible_tracked_column` and
`untrackable_changelog_column` each name a column that was dropped from a block
and now opens no version there; `empty_tracked_columns` means nothing in a block
survived.

**The SCD2 table has a version per extraction run**

Something in the tracked set changes every time Jira is read. With `["*"]` the
usual culprits are aggregate rollups (`aggregate_time_spent_seconds`) on a busy
parent issue. Narrow `tracked_columns` to the columns you actually reason about.
Note that those rollups are not published on `silver_issue_scd2_changelog` at all
(§4.1), so this symptom is specific to the observed-history table.

**A column on `silver_issue_scd2_changelog` is NULL before some date and fine after**

The replay ran out of changelog. Check the column is one Jira logs at all —

```sql
SELECT count(*) FROM main.bronze.silver_issue_change
WHERE  issue_id = '10042' AND canonical_name = 'story_points';
```

— and if it is, that the value is not simply unparseable display text (limit 1 in
§4.1): `silver_issue_change.to_value` is the raw string the replay was handed.

**`silver_issue_scd2_changelog` disagrees with `silver_issue_current`**

Expected, on untracked columns. Only a tracked change opens a row, so the newest
row here is as of the last *tracked* change and does not carry untracked changes
made since. `changed_columns` on that row says what it did absorb. If the
disagreement is on a *tracked* column, that is a real problem — start with
`silver_issue_change` for the issue and compare its transitions against the
versions.

**Promoting a mapping change to production**

Deploy to `uat` first and read `silver_field_mapping_error`; bump
`mapping_version` so a silver table can be traced to the revision that built it;
then `databricks bundle deploy -t prod`.

---

## 10. What gold would do next

Nothing here is gold, on purpose. Silver stops at "one row per thing that
happened, in plain columns", because that is the last point at which the facts
are unambiguous. Everything past it needs a definition somebody owns, and a
definition living in the layer everybody reads is a definition nobody can change.

So gold is where these go, each built off `silver_issue_change` or
`silver_issue_scd2_changelog` and the spine:

- **status history and cycle time** — `silver_issue_scd2_changelog` already is
  this, near enough: consecutive versions where `status_id` changed, with the
  interval as dwell time and `status_category_key` joined on, and version 1
  already opening at `created_at` rather than needing a synthetic row. What is
  left for gold is the definitions — whether the clock starts at creation or at
  first `indeterminate`, and whether "delivered" means `resolved_at` or first
  entry into `done`. Track `[status_id]` alone and the table is one row per
  status transition and nothing else;
- **sprint membership and commitment** — `change_category = 'sprint'` diffed set
  against set, backstopped by the issue's current `sprint_ids` for issues created
  straight into a sprint, joined to `silver_sprints`. Committed-at-start versus
  injected-after-start is the pair worth having. `silver_issue_scd2_changelog`
  carries `sprint_ids` as a reconstructed array per version, which is the diff
  already done — at the cost of the versions being wherever the tracked columns
  put them rather than one per sprint change;
- **the hierarchy rollup** — climb `parent_issue_id`, or the `epic_key` canonical
  column in company-managed projects, and decide there which ancestor level counts
  as "the epic". Check first whether `parent_issue_key` already covers what
  `epic_key` does on your instance; modern Jira populates both;
- **a date spine and a `fact_delivery`** at (date × team × project) grain, with
  RAG thresholds — business rules, in one place;
- **cast the ids to BIGINT** there, once, consistently (§6).
