# The silver layer

Everything under `pipelines/silver/`. Bronze answers *what did Jira say*; silver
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

**2. Jira's shape is not a delivery model.** Cycle time lives in the changelog,
sprint commitment lives in comma-separated id lists inside changelog strings, and
"is this epic on track" needs a hierarchy walk. Silver does that work once, at a
grain a gold model can group.

---

## 1. Where it runs

Same Lakeflow pipeline as bronze, second folder:

```
pipelines/
  bronze/   00_raw  10_issues  20_issue_children  30_reference
  silver/   00_field_map  10_issue_tables  20_issue_facts  30_issue_delivery  40_dimensions
```

`resources/jira_lakehouse.pipeline.yml` globs `../pipelines/**`, so both layers
build one graph. **That is the whole answer to "should silver run after bronze".**
Silver reads bronze tables, the reads create dependency edges, and the engine
refreshes `issues` before `silver_issue_current` before `silver_issue_delivery`.
There is no schedule to write and no second job to keep in step, and a full
refresh rebuilds both layers consistently from the Volume.

The trade is blast radius: a silver flow that fails fails the update. That is why
nothing in silver raises on bad configuration — see §2.5. If you later want the
isolation, splitting is a `libraries.glob` change plus a second pipeline resource;
the silver modules do not care.

```
       raw_issues ────────────────────────────┐
            │                                 │ (full landed history)
            ▼                                 ▼
   bronze.issues ─────────────► silver_issue_current    silver_issue_scd2
   bronze.issue_changelog ────► silver_issue_change ──► silver_issue_status_history
   bronze.issue_links ────────► silver_issue_link            │
   bronze.issue_worklogs ─────► silver_issue_worklog         ├──► silver_issue_sprint
   bronze.<22 reference> ─────► silver_<22 dimensions>       │
   conf/<env>.yml ────────────► silver_field_mapping         ▼
                                silver_field_mapping_error   silver_issue_delivery
```

---

## 2. The mapping file

`conf/dev.yml`, `conf/uat.yml`, `conf/prd.yml`. The bundle picks one with the
`field_map_env` variable, set per target; the file declares its own `environment`
and the loader cross-checks the two, because running `prd.yml` against UAT is a
failure with no other symptom.

```yaml
mapping_version: 1
environment: dev

scd2:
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

Five forms, and nothing else. An `extract` this does not recognise is a
configuration error rather than something passed through to Spark to fail later.

| `type` | `extract` | reads |
|---|---|---|
| scalar or temporal | *(omitted)* | the field's value |
| scalar or temporal | `$.value`, `$.child.value` | one key of an object-valued field |
| `array<T>` | *(omitted)* or `$[*]` | an array-valued field |
| `array<T>` | `$[*].id` | one key from each array element |

Types: `string`, `bigint`, `int`, `double`, `boolean`, `date`, `timestamp`, and
`array<>` of the first five.

`date` and `timestamp` go through the string form deliberately. Jira writes
date-only fields as `2026-07-30` and datetime fields as
`2026-07-30T09:15:22.123+0800`; casting the VARIANT straight to TIMESTAMP drops
the offset on the second, which is wrong by the token owner's UTC offset and,
because it is *consistently* wrong, looks fine.

### 2.3 `scd2.tracked_columns`

Which columns make a new row in `silver_issue_scd2`. `["*"]` — the default —
means every standardised column, system and canonical. An explicit list narrows
it:

```yaml
scd2:
  tracked_columns: [status_name, assignee_account_id, story_points, due_date, sprint_ids]
```

Names are validated against the columns silver actually publishes, so a typo
becomes a mapping-error row rather than a column that silently never triggers a
version. Two behaviours worth knowing:

- **`payload_fields` cannot be tracked.** It is computed *after* the distinct
  states are worked out, so it cannot be an input to deciding what they are — and
  it changes whenever any unmapped custom field does, which would make nearly
  every extraction a new version. Naming it produces an explicit error row rather
  than silently doing nothing.
- **A list where nothing resolves falls back to `*`.** Hashing an empty column
  list would collapse every issue to one row and look like it was working.

### 2.4 What lands in `payload_fields`

Every **custom** field populated on the issue that no canonical name claimed, as
`MAP<STRING, STRING>` keyed on the field's display name:

```sql
SELECT payload_fields['Acceptance Criteria'],
       parse_json(payload_fields['Approvers']):[0].displayName::string
FROM   main.bronze.silver_issue_current;
```

Values are the field's JSON — `{"value":"Payments"}` for an option, `12.0` for a
number — except plain strings, which are unquoted. Field names are not unique in
Jira, so colliding names are qualified: `Team [customfield_11101]`.

Only `customfield_*` is a candidate. System fields are either published as
standardised columns or deliberately left in bronze's `payload`; sweeping them in
would put every issue's ADF description into a map column.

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
| `unsupported_type`, `unsupported_extract`, `duplicate_canonical_name`, `unknown_tracked_column`, … | error | static problems in the file |
| `type_mismatch` | warning | declared `double`, Jira says `option` — the cast returns NULL rather than failing |
| `field_never_populated` | warning | the id exists but no issue in that project ever had a value; usually a rule written against the wrong project |
| `ambiguous_claim` | warning | two canonical names read the same sub-path of the same field |
| `shadowed_by_project_rule` | info | rule 2 fired — records *why* a column is NULL in one project |
| `unmapped_common_field` | info | a custom field with values in **every** project that nobody has standardised yet: the to-do list for the mapping |

```sql
SELECT severity, check_name, canonical_name, project_key, field_id, message
FROM   main.bronze.silver_field_mapping_error
WHERE  severity = 'error'
ORDER  BY check_name;
```

---

## 4. The two issue tables

Both carry the same columns, from the same definitions in
`jira_lakehouse.silver`: Jira's system fields, the canonical custom fields, and
`payload_fields`.

### `silver_issue_current` — one row per issue id

Reads `bronze.issues`, so it inherits bronze's delete semantics for free: a
tombstoned issue is already gone from the source.

### `silver_issue_scd2` — one row per distinct tracked state per issue

Reads `raw_issues` — every payload the extractor ever landed — hashes the tracked
columns, keeps rows whose hash differs from their predecessor, and dates the
survivors.

| Column | |
|---|---|
| `version_number` | 1, 2, 3 … per issue |
| `valid_from_at` / `valid_to_at` | the interval; `valid_to_at` is NULL for the current version |
| `is_current`, `is_deleted` | |
| `state_observed_at` | the `updated` on the payload that produced this state |
| `is_extrapolated_start` | see below |
| `state_hash` | the digest that defined this state, for debugging |

Three things are worth being blunt about.

**It is *observed* state history, at extraction granularity.** If a tracked
column changed twice between two hourly runs, only the later value was ever
visible to us, and the table shows one version. No window function fixes that.
So the two histories answer different questions:

- *"what did this issue look like on 3 March"* → `silver_issue_scd2`. Whole rows,
  point in time.
- *"when exactly did the due date move, and who moved it"* →
  `silver_issue_change` / `silver_issue_status_history`, built from Jira's own
  changelog. They see every transition, including the ones between our runs.

**Version 1 starts at `created_at`, not at the payload's `updated`.** During a
backfill those differ by however long the issue existed before ingestion started,
and dating version 1 from the payload leaves a hole in front of every issue where
"as of" queries return nothing. `is_extrapolated_start` marks the rows where that
extrapolation happened, and `state_observed_at` keeps the honest timestamp next
to it.

**A delete is the end of an interval, not a state.** A tombstone carries no
payload, so publishing it as a version would produce a row where every business
column is NULL — indistinguishable from an issue that was blanked. Instead it
closes the last interval and sets `is_deleted`, and because a later upsert is
simply a newer version, a false-positive tombstone self-heals here exactly as it
does in bronze.

```sql
-- Every issue as it stood at the end of Q1.
SELECT * FROM main.bronze.silver_issue_scd2
WHERE  valid_from_at <= '2026-03-31'
  AND (valid_to_at   >  '2026-03-31' OR valid_to_at IS NULL);
```

---

## 5. The delivery facts

Five tables around the spine, each at the grain a delivery model wants.

### `silver_issue_change`

Every changelog item, with the project's canonical field name joined on and a
`change_category` of `status` / `schedule` / `estimate` / `sprint` / `scope` /
`assignment` / `resolution` / `classification` / `other`. Dates and numbers are
parsed, so `date_shift_days` and `number_delta` are columns.

The canonical join is what makes this portable: Jira names changelog entries by
*display name*, which is localised and renameable, so "the sprint field" is
matched through the mapping rather than through a hardcoded string.

### `silver_issue_status_history`

One row per status the issue has been in, with `dwell_seconds`. Includes a
**synthetic opening row** from `created_at` to the first transition — without it,
every cycle-time calculation silently loses the time before the first transition,
which for a backlog item is most of its life. `is_synthetic` marks those rows;
issues that have never moved get one too.

`to_status_category_key` (`new` / `indeterminate` / `done`) is joined from
`bronze.status`. Base cycle-time definitions on the category, never on the status
name: workflow names differ per project and get renamed.

### `silver_issue_sprint`

One row per (issue, sprint) the issue has ever belonged to. Jira writes the Sprint
field's changelog as comma-separated id lists, so membership is the difference
between two sets; the issue's current sprint field is the authority on
`is_current_member` and the backstop for issues created straight into a sprint.

`was_committed_at_start` versus `added_after_start` is the commitment-versus-
reality pair: scope carried into the sprint at start, against scope injected
after it began.

### `silver_issue_link`

One row per directed link. `relationship` reads as a sentence with the issue as
subject — `blocks`, `is blocked by` — which the bronze inward/outward column pair
does not. `related_issue_is_invisible` flags a link into a project the token
cannot see.

### `silver_issue_worklog`

Logged effort with the issue's dimensions on it, plus `started_date` for
bucketing.

### `silver_issue_hierarchy`

Parent, epic and the root of the branch, resolved by **three bounded hops** rather
than a recursive walk. Company-managed projects carry the epic in a custom field
keyed by issue key (`epic_key` in the mapping); team-managed ones use the ordinary
parent. Both routes are resolved and `epic_issue_key` prefers whichever answered.
`hierarchy_may_be_truncated` is true when the climb used all three hops.

---

## 6. `silver_issue_delivery`

One row per issue, every measure on it. This is the table gold groups —
deliberately wide and deliberately denormalised, so that portfolio health,
throughput, cycle time and slippage are all `GROUP BY` over one table rather than
six joins re-derived per dashboard.

| Question | Columns |
|---|---|
| portfolio delivery health | `epic_issue_key`, `root_issue_key`, `is_done`, `is_overdue`, `days_overdue`, `story_points` |
| commitment vs reality | `committed_due_date` vs `due_date`, `sprints_committed_at_start` vs `sprints_joined_after_start`, `commitment_slip_days`, `was_injected_mid_sprint` |
| schedule slippage & due-date drift | `due_date_drift_days`, `due_date_pushouts`, `due_date_pull_ins`, `target_end_date_drift_days`, `schedule_slip_days`, `delivered_on_time` |
| cycle time | `cycle_time_days`, `lead_time_days`, `response_time_days`, `seconds_in_todo` / `_in_progress` / `_in_done`, `reopen_count` |
| throughput | `delivered_date` / `delivered_week` / `delivered_month` + `count(*)` or `sum(story_points)` |
| delivery traceability | `epic_issue_key`, `root_issue_key`, `contributor_count`, plus `silver_issue_link` alongside |

Two definitions to argue with before trusting a number:

**Delivered** is `resolved_at` if Jira set one, otherwise the first entry into a
`done`-category status. Resolution date is the better signal where teams use it,
but plenty of workflows move an issue to Done without ever setting a resolution,
and those issues would otherwise never appear in a throughput count.

**Cycle time** starts at the first entry into an `indeterminate` status, not at
creation — that is lead time, and it is a separate column. An issue that was never
in progress has a lead time and a **NULL** cycle time rather than a zero, because
averaging in a zero there is how a backlog makes a team look fast.

```sql
-- Monthly throughput and median cycle time, by team.
SELECT delivered_month, team_name,
       count(*)                                   AS delivered,
       sum(story_points)                          AS points,
       percentile_approx(cycle_time_days, 0.5)    AS median_cycle_days,
       avg(CASE WHEN delivered_on_time THEN 1.0 ELSE 0 END) AS on_time_rate
FROM   main.bronze.silver_issue_delivery
WHERE  delivered_month >= add_months(current_date(), -6)
GROUP  BY delivered_month, team_name
ORDER  BY delivered_month;
```

---

## 7. The dimension views

One materialized view per bronze reference entity — `silver_projects`,
`silver_status`, `silver_users`, 22 in all — same grain, same columns. Thin by
design: bronze already gives each entity its own projection, so re-projecting here
would be a second copy of the same decisions, drifting from the first. `payload`
and the extraction stamps come through too.

They are materialized views rather than views because Lakeflow publishes tables
and MVs; there is no declarative published-`VIEW` dataset. For a projection this
thin the refresh is close to free, and the MV brings a schema and a comment in
Unity Catalog that a plain view would not.

Driven off `jira_lakehouse.specs`, so a new `FullSpec` gains its silver view on
the next deploy exactly as it gains its bronze table.

**`silver_sprints` is the one exception**, and it is a fix rather than a liberty.
Bronze `sprints` is one row per *(sprint, board)* — a sprint surfaced by two
boards lands twice — so joining `silver_issue_sprint` to it on `sprint_id` alone
would fan out. The silver view is one row per sprint, preferring the row from the
origin board and falling back to any other, with every board that surfaced it kept
in `board_ids`. Filtering on `board_id = origin_board_id` instead reads cleaner and
silently drops every sprint whose origin board was deleted or is invisible.

### Why the ids are still STRING

`docs/pipeline.md` says the numeric-looking bronze keys should be cast "once, in
silver". They are not, and that is a decision rather than an omission. The silver
dimensions are thin views over bronze, so a cast would have to be applied in two
places — the fact and the dimension — from two different pieces of code, and a
mismatch between them is a join that silently returns nothing. That failure mode
is worse than `ORDER BY CAST(project_id AS BIGINT)`. Silver keeps bronze's string
keys and stays joinable to bronze; gold, which is one layer and one author, is
where a uniform cast is cheap.

---

## 8. Naming

`{prefix}_<entity>_{suffix}`, from `silver_table_prefix` / `silver_table_suffix`,
defaulting to `silver` / empty. Silver is the third of three independent pairs —
see [pipeline.md §5.5](pipeline.md).

**The `silver` default is load-bearing**, unlike `raw`. Silver shares the schema
with bronze and its dimension views reuse the bronze reference entity names
verbatim, so clearing the prefix collides with all 22 of them.
`naming.assert_distinct` refuses that up front, naming the setting, rather than
letting the pipeline fail later on a duplicate dataset.

Renaming silver is the cheapest of the three — every dataset is a materialized
view over bronze, with no Auto Loader checkpoint to reset and no Jira calls to
repeat. It is still a rename: the pipeline drops tables it no longer defines.

---

## 9. Cost

Two things dominate, and both are recompute rather than incremental update:

**`payload_fields`.** Exploding every issue's field map, joining the field
catalogue and regrouping is a shuffle proportional to (issues × populated custom
fields). It runs on `silver_issue_current` and again on `silver_issue_scd2`, where
the row count is the number of distinct states rather than the number of issues.

**`silver_issue_scd2`.** A window over the whole of `raw_issues` — every payload
ever landed, not just the current ones. It grows with ingestion history, not with
the issue count.

Both follow the same rule as bronze's `issue_field_values` and `issue_changelog`:
fine at hundreds of thousands of issues, worth revisiting beyond that. See
[scaling.md](scaling.md). If SCD2 history is not needed at all, deleting
`issue_scd2` from `10_issue_tables.py` removes the expensive half of the layer —
and, per §8, removes the table from the schema on the next update.

---

## 10. Runbook

**A canonical column is NULL everywhere**

```sql
SELECT * FROM main.bronze.silver_field_mapping_error WHERE severity = 'error';
```
`unknown_field_id` means the mapping names a field this site does not have —
almost always an id carried over from another environment. Compare against
`SELECT field_id, field_name FROM main.bronze.issue_fields WHERE is_custom`.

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
3. Deploy, then full-refresh `silver_issue_current` and `silver_issue_scd2`.
   They rebuild from bronze — no Jira calls.
4. Check `silver_field_mapping_error`.

**The SCD2 table has one row per issue and nothing else**

`scd2.tracked_columns` resolved to nothing, or to columns that never change.
Check for `unknown_tracked_column` and `empty_tracked_columns` in the error table.

**The SCD2 table has a version per extraction run**

Something in the tracked set changes every time Jira is read. With `["*"]` the
usual culprits are aggregate rollups (`aggregate_time_spent_seconds`) on a busy
parent issue. Narrow `tracked_columns` to the columns you actually reason about.

**Promoting a mapping change to production**

Deploy to `uat` first and read `silver_field_mapping_error`; bump
`mapping_version` so a silver table can be traced to the revision that built it;
then `databricks bundle deploy -t prod`.

---

## 11. What gold would do next

Nothing here is gold, on purpose. Silver stops at issue grain and sprint grain
because that is where the facts are unambiguous. Gold is where the aggregation
and the opinions go:

- a date spine and a `fact_delivery` at (date × team × project) grain;
- sprint burndown and say/do ratio off `silver_issue_sprint`;
- a portfolio view rolling `silver_issue_delivery` up `silver_issue_hierarchy` to
  epic and initiative, with RAG thresholds — which are business rules, and belong
  in one place rather than in the layer everybody reads;
- cast the ids to BIGINT there, once, consistently (§7).
