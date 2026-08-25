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

**2. Jira's shape is awkward to query.** Links are a two-column inward/outward
puzzle, dates arrive as offset-carrying strings, and the interesting values are
buried in a VARIANT. Silver resolves that once, into plain columns at one row per
thing that happened.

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
    silver/   00_field_map  10_issue_tables  20_issue_children
              30_dimensions  40_audit
```

The split matters when you go looking for something. The five files under
`pipelines/silver/` decide *what to publish* and need a live `spark`; the four
modules under `jira_lakehouse/silver/` decide *what the columns are* and *where
the rows come from*, and are plain importable Python — which is what lets
`tests/test_fieldmap.py` check the mapping precedence and the SQL grammar without
Databricks.

**Silver is its own pipeline.** `resources/jira_lakehouse.silver.pipeline.yml`
globs `../src/jira_lakehouse/pipelines/silver/**` and nothing else;
`jira_lakehouse.bronze.pipeline.yml` takes the other half. The silver modules do
not care — they read bronze by table name either way — so the split is entirely
a matter of which glob is in which resource.

Two things it buys, and the one it costs:

* **A full refresh of silver cannot touch bronze.** Every edit to
  `conf/<env>.yml` needs one (§4), and it now rebuilds from the landing tables
  without going near the Volume. In CI/CD it is one pipeline id rather than a
  `--full-refresh-selection` listing 30 table names.
* **Failure isolates in the direction that matters.** Silver is the half with
  configuration in it. In one graph a mapping typo failed the update and stopped
  bronze landing data with it; bronze is the irreplaceable half, so it keeps
  ingesting now while silver is broken. Nothing in silver raises on bad
  configuration either — see §2.5 — and the two are complementary, not
  redundant.
* **Ordering is no longer derived.** The engine cannot see an edge across a
  pipeline boundary, so the job runs `publish_bronze` before `publish_silver` —
  see `resources/jira_lakehouse.job.yml`. A full refresh of `bronze_issues` also
  no longer cascades into the two silver streaming tables that read it; see
  [pipeline.md §7](pipeline.md#7-refresh-semantics--read-this-before-clicking-anything).

```
   bronze_issues ──────────────► silver_issue_current      (AUTO CDC SCD1)
        │  (full landed history)
        └────────────────────────► silver_issue_scd2_states (AUTO CDC SCD2)
                                           └──► silver_issue_scd2  (projection)

   bronze_issue_links ────────────────► silver_issue_link
   bronze_issue_watchers ─────────────► silver_issue_watcher
   bronze_audit_records ──────────────► silver_audit_records
   bronze_<22 reference> ─────────────► silver_<22 dimensions>
   conf/<env>.yml ────────────────────► silver_field_mapping
                                        silver_field_mapping_error
```

Everything with issue-level grain also joins `silver_issue_current` for its spine
or its cascade, and `silver_field_mapping` is built by crossing the mapping file
with `silver_projects` and joining `silver_issue_fields`. The graph is otherwise
flat.

---

## 2. The mapping file

`conf/dev.yml`, `conf/uat.yml`, `conf/prd.yml` — the three the bundle targets
are wired to, and the three `tests/test_fieldmap.py` holds to the same-names
invariant. The bundle picks one with the `field_map_env` variable, set per
target; the file declares its own `environment` and the loader cross-checks the
two, because running `prd.yml` against UAT is a failure with no other symptom.

`field_map_env` will load any `conf/<name>.yml` that exists, so a mapping for a
site that is not yet a deploy target can live here without joining that
invariant — `conf/prod-site.yml` is one. The moment a second environment runs
the same field list, the names have to be replicated across all of them, or a
query written against one target breaks against the next.

```yaml
mapping_version: 1
environment: dev

issue_scd2:                           # which columns open a new version
  tracked_columns: ["*"]

canonical_fields:
  - name: story_points
    type: double
    sources:
      - projects: ["*"]
        field_id: customfield_11016
      - projects: ["IOS", "AND"]                    # mobile read a different field
        field_id: customfield_11230
        effective_until: "2026-08-20T00:00:00Z"     # ...until the admin consolidated
```

A `sources:` entry takes five keys and only these five — anything else is
ignored, with a `warning` row naming it and suggesting the key you probably
meant, because a misspelled `effective_until` looks exactly like a correct file:

| Key | |
|---|---|
| `projects` | `["*"]`, or the project keys the rule applies to |
| `field_id` | the Jira custom field it reads |
| `extract` | which part of that field's value — §2.2 |
| `effective_from` | when the rule starts applying, inclusive |
| `effective_until` | when it stops, exclusive |

### 2.1 The four precedence rules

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

**4. All three of the above are read "at that instant".** `effective_from` and
`effective_until` bound a rule to a half-open window `[from, until)` over the
payload's `_extracted_at`. Two rules on one scope clash only if they are ever in
force together, so disjoint windows are a migration rather than a mistake; and a
named claim shadows a `*` rule only while both apply. §2.6 is the case it exists
for.

Resolution happens in Python at graph-build time, so a canonical column is one
`CASE` over `project_key` — and, where a rule is bounded, over `_extracted_at` —
rather than a join:

```sql
CASE WHEN project_key IN ('AND', 'IOS')
      AND _extracted_at < try_to_timestamp('2026-08-20T00:00:00.000+0000', "yyyy-MM-dd'T'HH:mm:ss.SSSZ")
                                        THEN try_variant_get(payload, '$.fields.customfield_11230', 'double')
     WHEN project_key IN ('OPS')        THEN CAST(NULL AS DOUBLE)
     ELSE try_variant_get(payload, '$.fields.customfield_11016', 'double') END AS story_points
```

That keeps standardisation a projection — no shuffle, no dependency on the
project dimension, and the identical expression works over the current snapshot
and over historical payloads in the SCD2 build. The bound is a literal folded at
graph-build time, never `current_timestamp()`: a column definition that moved
with the wall clock would read as an edited graph on every pipeline update, and
the same payload would resolve differently on two runs of one full refresh. The
offset travels inside the literal, so the cutover is one instant whatever
`spark.sql.session.timeZone` is set to — the same argument §2.2 makes about
Jira's own timestamps.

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

### 2.3 `tracked_columns`

Which columns make a new row in `silver_issue_scd2`. **Written under the table it
configures**, so the list is never ambiguous about which history it is about:

```yaml
issue_scd2:
  tracked_columns: [status_name, assignee_account_id, story_points, due_date, sprint_ids]
```

`["*"]` — the default, and what you get when the block is absent — means *every
column that changes when the issue does*: every standardised column, system and
canonical, **except** the ones that move on their own.

| Left out of `"*"` | Because |
|---|---|
| `updated_at` | the issue's own last-modified stamp, so it moves on every transaction — including the ones below. Track it and every landed payload is a new version, each carrying a full copy of `payload`, and the tracked list means nothing at all. |
| `comment_count`, `watch_count`, `vote_count` | somebody commenting, watching or voting is not an edit to the issue. |
| `subtask_count`, `aggregate_time_spent_seconds`, `aggregate_original_estimate_seconds` | rolled up from *other* issues, so they move when a subtask does. |

Naming one of them explicitly still works — it is a decision at that point, not
a default — and produces an `info` row (`self_moving_tracked_column`) saying what
it will cost.

> **This used to be a top-level `scd2.tracked_columns`.** That key is no longer
> read — a file still carrying it gets a `retired_setting` info row naming the
> block that replaced it, and the table tracks the default until it is moved.
> `issue_scd2_changelog` gets the same treatment at `warning`: the changelog
> history table was removed, and nothing replaces it.

**A name that is not a column of the table is dropped**, with an `error` row
naming it. It opens no version — there is nothing there to change — and the rest
of the list keeps working. Two cases, each with its own check name so the row
says *why*:

| Name | Check |
|---|---|
| a typo, or a canonical field this environment does not map | `unknown_tracked_column` |
| `payload` | `untrackable_column` |

**`payload` can never be tracked.** It holds every field Jira returned, including
rollups like `aggregatetimespent` that move whenever a nearby issue does, so
hashing it would make nearly every extraction a new version and turn the SCD2
table back into a copy of `bronze_issues`.

**A list where nothing resolves falls back to `*`, at `error`.** That is the one
place the layer deliberately does *more* than you asked: tracking nothing would
collapse the table to one row per issue and read as a working table, and the
versions missed meanwhile cannot be recovered once the payloads that produced
them age out of bronze — while extra versions can always be narrowed later. The
error row is the loud part; check for `empty_tracked_columns`.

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
- **Custom fields nobody has standardised yet.** `SELECT field_id, field_name
  FROM silver_issue_fields WHERE is_custom` is the catalogue to shop from; until
  one is promoted, the raw path works.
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

### 2.6 Surviving a Jira field migration

The case rule 4 exists for, and the one that costs history if it is got wrong.

A Jira admin consolidates story points onto `customfield_11016` for every
project, including the mobile ones that had drifted onto `customfield_11230`. The
honest mapping now says so — one `*` rule, no exception. So delete the mobile
rule?

**No.** Bronze holds every payload the extractor ever wrote, silver is rebuilt
from those payloads, and in the ones landed before the migration the mobile
points are in `customfield_11230` while `customfield_11016` is empty. Delete the
rule and the next full refresh reads the new id out of payloads that never
carried it: `story_points` is NULL across the entire pre-migration history. And
because the canonical columns feed `state_hash`, `silver_issue_scd2` loses the
**versions** as well as the values — the row set changes, not one column.

Bound the old rule instead:

```yaml
  - name: story_points
    type: double
    sources:
      - projects: ["*"]
        field_id: customfield_11016
      - projects: ["IOS", "AND"]
        field_id: customfield_11230
        effective_until: "2026-08-20T00:00:00Z"
```

Every payload now resolves through the rule that was in force when it was read.
The file describes today's Jira *and* every yesterday bronze still holds.

The same two keys express a site-wide migration with no per-project exception —
two `*` rules meeting at the cutover, which before rule 4 was a
`duplicate_site_source` warning with the second rule silently ignored:

```yaml
    sources:
      - projects: ["*"]
        field_id: customfield_10554
        effective_until: "2026-08-20T00:00:00Z"
      - projects: ["*"]
        field_id: customfield_10999
        effective_from: "2026-08-20T00:00:00Z"
```

**Which clock.** The window is tested against `_extracted_at` — when the
extractor *observed* the payload — not `updated_at`. A payload is a snapshot of
the site's field layout at read time, so an issue last edited in January and
extracted after the cutover carries its points wherever the field lives now;
keying on business time would route it to the retired field and return NULL.
`_extracted_at` is also replay-safe: the extractor writes it into the landed
JSONL line and bronze re-parses it verbatim, so a full refresh off the Volume
puts every payload back in the window it was in the first time.

**Choosing the instant.** Pick a moment in the gap between two extractor runs, so
no run straddles it:

```sql
SELECT max(_extracted_at) FROM main.bronze.bronze_issues
WHERE  payload:fields.customfield_11230 IS NOT NULL;
```

**What it does to `silver_issue_scd2`.** Usually nothing. The digest moves only
if the two field ids hold *different values* for that issue — so a migration that
copies the values across resolves identically on both sides and opens no version
at all. One that does not is a real change in what we observed, and a version is
the honest answer; note that its interval can be zero-length, because the payload
that crosses the boundary is a re-*observation* and its `updated` did not move.

**What it does to `silver_issue_current`.** It stays mixed, and that is correct.
Each merged row is standardised from *its own* payload's `_extracted_at`, and
incremental extraction never re-lands an issue nobody edited — so a dormant
mobile issue keeps reading `customfield_11230`, which is the field its payload
actually carries. No silver full refresh changes that, since it replays the same
payloads; only a full re-*extract* gives those issues a post-migration payload.

**Three things the checks will tell you.** Widen the triage query to
`severity IN ('error', 'warning')` after a window edit:

| | |
|---|---|
| `unknown_source_key` | warning — a misspelled key, ignored. `effective_untill` leaves the rule unbounded, which looks exactly like a correct file; the row names the key you meant |
| `duplicate_site_source`, `duplicate_project_scope` | warning — two rules on one scope **in force at once**. Disjoint windows do not trip these |
| `uncovered_window` | warning — two rules that were meant to hand over and do not, leaving a band where the column is NULL. The bounds are half-open, so `effective_until: X` and `effective_from: X` meet exactly |

**What a window cannot express.** A canonical field declares one `type` for all
of its windows. A migration that also changes the field's *shape* — a select
option read as `string` replaced by a Jira number — is not two windows of one
name, because the type would be wrong on one side whichever way it is declared.
Declare a second canonical field and coalesce the two in gold.

**Retiring a rule for good.** A bounded rule is load-bearing for exactly as long
as a replay can still reach a payload observed inside its window — and that day
does not arrive on its own. A silver full refresh replays `bronze_issues`, and
nothing prunes that table, so the rule stays load-bearing for as long as the
table does. It is dead weight only once bronze itself has been rebuilt off a
Volume no longer holding a file from inside the window; [scaling.md](scaling.md)
is where that trade is set out.

If the Jira admin deletes the field itself in the meantime, the expired rule
produces a `retired_field_id` **info** row rather than an `unknown_field_id`
error: a bounded rule pointing at a field this site no longer has is what a
completed migration looks like, not a mistake.

---

### 2.7 Correcting a value Jira got wrong

§2.6 is about a field *moving*. This is about a field being *wrong*, and it is a
different problem with a different answer.

An issue is created against team `Platfrom`. Thirty daily runs land thirty
payloads carrying the typo. Somebody notices, an admin fixes the field in Jira,
and the next run repairs `silver_issue_current` on its own — that table publishes
the newest payload, and the newest payload is now right.

`silver_issue_scd2` is **not** repaired, and cannot be. It records what we
observed, and for thirty days we observed the wrong name. The Jira fix lands there
as one more version: every point-in-time query over that month still returns the
typo, and there is now a version boundary describing an *edit to Jira* rather than
anything the business did.

Bronze cannot be edited either — it is the archive of what Jira said, and what
Jira said was wrong. Editing it destroys the evidence.

So a correction is a third thing, declared in `restatement/<env>.yml`, a sibling
of `conf/`:

```yaml
restatement_version: 1
environment: prd

restatements:
  - id: rst-1234-team-name
    column: team_name
    reason: >-
      PROJ-1234 was created against team 'Platfrom'. The admin corrected it in
      Jira on 2026-08-24; bronze holds 30 days of payloads carrying the typo.
    issues: ["PROJ-1234"]
    match: "Platfrom"
    value: "Platform"
    effective_until: "2026-08-24T00:00:00Z"
```

**The file is optional.** No file means nothing has been corrected, which is the
healthy state and what every environment ships with. It is picked by the same
`field_map_env` the mapping is, because the two describe the same Jira site.

#### The keys

| | |
|---|---|
| `id` | required — the handle the correction is known by, in `silver_restatement`, in an error row, and in the conversation six months from now |
| `column` | required — any column of the issue tables, system or canonical. Not `issue_id` or `payload` |
| `value` | required — what it should have held. `value: null` is a real correction and is **not** the same as omitting the key |
| `reason` | why. Optional, warned about when absent, and the only account of the correction a reader will find |
| `issues` | issue keys, numeric ids, or a mix |
| `projects` | project keys |
| `match` | only correct rows where the column currently holds this. Null-safe, so `match: null` is a valid guard |
| `effective_from`, `effective_until` | the window, over `_extracted_at`, exactly as in `sources:` |

Everything after `value` is optional and they are **ANDed** — an entry applies to
a row inside every scope it names. Which is what makes one shape cover both cases
people bring:

* name `issues` and you have corrected one issue;
* omit `issues`, keep `match`, and you have a site-wide value remap — *wherever
  this column read `D-0042` it should have read `D-4200`* — which needs no list
  of issue keys at all and corrects issues nobody has found yet.

#### Why the versions merge

A correction is one more pass of `selectExpr` inside standardisation, after the
canonical columns and **before** `state_hash`:

```sql
CASE WHEN payload IS NOT NULL
          AND (issue_id IN ('10234') OR issue_key IN ('PROJ-1234'))
          AND team_name <=> CAST('Platfrom' AS STRING)
     THEN CAST('Platform' AS STRING)
     ELSE team_name END AS team_name
```

Row-local, so it costs a projection and no shuffle, and it is the same expression
over the streaming snapshot and over every historical payload the SCD2 build
replays.

That ordering is the whole feature. The digest is taken over the *corrected*
columns, so after a full refresh the thirty pre-fix payloads and the first
post-fix one produce the same `state_hash`, `AUTO CDC` opens no version at the
boundary, and **the two intervals merge into one**, keeping the earlier
`valid_from_at`. The version that recorded a Jira edit rather than a business
change stops existing. Nothing writes to the SCD2 table to achieve that; it falls
out of replaying corrected states through a flow that versions on the digest.

Three things follow:

* **Only for a tracked column.** The digest reads `issue_scd2.tracked_columns`
  (§2.3), so correcting a column outside that list changes the value on both
  tables and merges nothing. You get an `untracked_restated_column` **info** row
  saying so.
* **It needs a full refresh**, like any mapping edit and for the same reason —
  only a replay re-standardises payloads already merged. This is the one change
  that can make the SCD2 row set *smaller*.
* **`payload` keeps the original value on purpose.** After the correction
  `team_name` reads `Platform` while `payload:fields.customfield_11101.value`
  still reads `Platfrom`. That disagreement is the audit trail: it is how you
  prove the correction was ours rather than Jira's, and it is what makes a
  correction reversible — delete the entry, refresh again, and the observed
  history comes back, versions and all.

#### Checking it landed

A correction leaves no mark on the rows it changes — that is the design, so a
corrected value is indistinguishable from one Jira always had right. The cost is
that an entry which quietly does nothing looks exactly like one that worked. So
`silver_restatement` counts what each entry reached:

```sql
SELECT restatement_id, column_name, issues_in_scope,
       states_asserting_value, states_still_matching
FROM   main.bronze.silver_restatement
ORDER  BY restatement_id;
```

`issues_in_scope = 0` means the entry names no issue this site has — a mistyped
key, almost always — and is an **error** row in the mapping-error table rather
than a silent no-op.

`states_still_matching` is the one to read after a refresh. It counts the states
that **still** hold the value `match` guards on, so **zero** means the correction
reached everything it was written for, and anything above zero means it did not —
a window that closed too early, or a project the scope left out. NULL for an
entry with no `match`.

**None of the counts uses the entry's window**, and that is deliberate. A state
row carries the audit tail of the *newest* payload that produced it, because an
untracked change updates the open row in place — so on an interval a correction
has merged, `_extracted_at` is the post-fix payload's, outside the window that
produced the merge. Counting through the window would score zero for exactly the
corrections that worked best, and `restatement_matched_nothing` would fire on
them.

Nor does `states_asserting_value` count on the guard, for the mirror-image
reason: once the correction is applied the column no longer holds the value
`match` names.

#### What it does not do

* It does not reach the per-issue children, the dimension views or the audit log
  — those are projections over bronze that never standardise an issue.
* It does not touch bronze, or the Volume.
* It is **not** cross-checked between environments. The three `conf/` files are
  held to the same canonical names, because a column that appears and disappears
  with the deploy target is the failure that design prevents. A correction is the
  opposite kind of fact — *this issue, on this site, was wrong* — so requiring
  the three restatement files to agree would be requiring the same typo in three
  Jira instances. Do not promote an entry between them: an issue key names a
  different issue on a different site.

#### What it costs when nothing is corrected

Nothing. With no entries the third pass is not built at all, so the query plan of
a deployment with no restatement file is byte-for-byte what it was before the
feature existed.

---

## 3. The three observability tables

Read these first when a silver column is unexpectedly NULL, or holds a value you
cannot find in Jira.

### `silver_field_mapping`

One row per (canonical field, project, **window**). What the file resolved to
*here*, and when:

| Column | |
|---|---|
| `field_id`, `extract` | the Jira field in force for this project, over this window |
| `effective_from`, `effective_until` | the window, over the payload's `_extracted_at`; NULL where the rule has always applied |
| `is_current_rule` | whether this is the window in force right now |
| `resolution` | `project` (named rule), `site` (`*` rule), `shadowed`, `unmapped` |
| `shadowed_by` | which canonical field took the id, when shadowed |
| `jira_field_name`, `jira_field_type`, `field_exists_in_jira` | joined from `issue_fields` |
| `sql_expression` | the SQL the standardisation is actually running |

The window is the grain to notice. A field that migrated (§2.6) has **two rows**
per project — one either side of the cutover — so a query that expects one answer
needs `WHERE is_current_rule` to get today's:

```sql
SELECT canonical_name, project_key, field_id, effective_from, effective_until
FROM   main.bronze.silver_field_mapping
WHERE  canonical_name = 'story_points' AND project_key = 'IOS'
ORDER  BY effective_from NULLS FIRST;
```

### `silver_restatement`

One row per value correction declared in `restatement/<env>.yml` (§2.7). Usually
empty — most environments have corrected nothing.

| Column | |
|---|---|
| `restatement_id`, `column_name`, `reason` | what the entry asserts, and why |
| `issue_keys`, `issue_ids`, `project_keys`, `match_value`, `match_is_set` | its scope |
| `effective_from`, `effective_until`, `is_current_rule` | its window, and whether it is in force now |
| `restated_value`, `value_sql` | what the column is set to, and the typed literal it became |
| `is_tracked_column` | whether the correction can merge SCD2 versions, or only change values |
| `identity_sql`, `scope_sql`, `predicate_sql` | which issues it is about, which rows it can reach, and the branch it actually became |
| `issues_in_scope`, `states_in_scope` | what it names in `silver_issue_scd2` — zero issues is an error |
| `states_asserting_value`, `states_still_matching` | how much of that history agrees with it, and how much still does not. `states_still_matching = 0` is the healthy answer |

The counts are the reason the table exists — see §2.7, *Checking it landed*.

### `silver_field_mapping_error`

Empty is the healthy state. It reports on **both** configuration files —
`conf/<env>.yml` and `restatement/<env>.yml` — and `mapping_path` on each row
says which. One table rather than two, because the triage query is the same
question either way and a second table is a second query somebody has to remember
to run. Three severities:

| `check_name` | Severity | What it means |
|---|---|---|
| `unknown_field_id` | error | **the headline check** — the id does not exist on this site, which is what a rule copied from another environment looks like. Only for a rule *in force now*: an expired one gets `retired_field_id` instead |
| `unknown_project` | error | a rule is scoped to a project Jira does not have, or the token cannot see |
| `environment_mismatch` | error | the file says `prd`, the deployment says `uat` |
| `unsupported_type`, `unsupported_extract`, `duplicate_canonical_name`, … | error | static problems in the file |
| `unknown_tracked_column`, `untrackable_column` | error | `issue_scd2.tracked_columns` names a column that table does not have, or cannot version on; it is dropped and opens no version (§2.3) |
| `empty_tracked_columns` | error | nothing in the block resolved, so the table tracks every column instead (§2.3) |
| `type_mismatch` | warning | declared `double`, Jira says `option` — the cast returns NULL rather than failing. Current rules only: Jira reports a field's type *now*, which says nothing about how an expired rule's payloads should have been read |
| `ambiguous_claim` | warning | two canonical names read the same sub-path of the same field, in windows that overlap |
| `unknown_source_key` | warning | a `sources:` entry has a key that is not read — the misspelled-`effective_until` check (§2.6) |
| `duplicate_site_source`, `duplicate_project_scope` | warning | two rules on one scope in force at the same time; the second is ignored. Disjoint windows do not trip these (§2.6) |
| `uncovered_window` | warning | two rules with a band between them that neither covers, so the column is NULL for exactly that band (§2.6) |
| `invalid_effective_bound` | error | `effective_from`/`effective_until` is not ISO-8601; the bound is dropped and the rule stays in force on that side |
| `empty_effective_window` | error | `effective_from` is at or after `effective_until`, so the rule is never in force and reads nothing |
| `shadowed_by_project_rule` | info | rule 2 fired — records *why* a column is NULL in one project, and over which window |
| `retired_field_id` | info | an *expired* rule names a field this site no longer has — what a completed migration looks like, not a mistake (§2.6) |
| `retired_setting` | info / warning | the file carries a setting that is no longer read: top-level `scd2.tracked_columns` (info, §2.3), or `issue_scd2_changelog`, whose table was removed (warning) |
| `self_moving_tracked_column` | info | `issue_scd2.tracked_columns` names a column that moves without the issue changing, so it will version often (§2.3) |
| `reserved_canonical_name` | error | a canonical field is named after a column the issue tables already publish; it is dropped, because publishing it would emit the name twice and fail the update |

And from `restatement/<env>.yml` (§2.7), told apart by `mapping_path`:

| `check_name` | Severity | What it means |
|---|---|---|
| `restatement_matched_nothing` | error | **the headline check** — the entry's scope selects no issue this site has, so it corrects nothing. A mistyped key, almost always; a key is also rewritten when an issue moves between projects, and the numeric id is not |
| `unknown_restated_column` | error | no such column on the issue tables; the entry is dropped, with the near miss named |
| `untouchable_restated_column` | error | `issue_id` (the key both AUTO CDC flows merge on), `payload` (the evidence), or an extraction stamp |
| `invalid_restated_value` | error | `value` or `match` is not of the column's type. Refused rather than coerced, because a `CASE` whose branches disagree could widen the published column |
| `missing_restated_value` | error | no `value` key — write `value: null` if the correction is that the column should have been empty |
| `missing_restated_column`, `invalid_restatement_id`, `duplicate_restatement_id` | error | the entry cannot be identified or applied; it is dropped and the rest of the file still works |
| `unscoped_restatement` | warning | no issues, no projects, no `match`, no window: the entry overwrites the column on every issue on the site, forever |
| `overlapping_restatement` | warning | two entries on one column can claim the same row; the first in file order wins, so the second is unreachable there |
| `restated_identity_column` | warning | the entry corrects `issue_key` or `project_key`, which the canonical columns already resolved against one pass earlier — the published column moves and which field id was read does not |
| `unknown_restatement_key` | warning | an entry has a key that is not read. An ignored `effective_until` never stops asserting the value and looks exactly like a correct file |
| `missing_restatement_reason` | warning | applied anyway, but `payload` keeps the original value on purpose, so this sentence is the only record of why the two disagree |
| `untracked_restated_column` | info | the column is not in `issue_scd2.tracked_columns`, so values change and no versions merge (§2.7) |
| `no_restatement_file` | info | this environment has corrected nothing, and here is where the loader looked |
| `environment_mismatch` | error | the file says `uat`, the deployment says `prd`. An issue key names a different issue there |

```sql
SELECT severity, check_name, canonical_name, project_key, field_id, message
FROM   main.bronze.silver_field_mapping_error
WHERE  severity = 'error'
ORDER  BY check_name;
```

---

## 4. The two issue tables

| | grain | built from |
|---|---|---|
| `silver_issue_current` | one row per issue | `bronze_issues`, streamed |
| `silver_issue_scd2` | one row per state we **observed**, or restated | `bronze_issues`, streamed |

Both read the same landing table and carry the same columns, from the same
definitions in `jira_lakehouse.silver.schema`: Jira's system fields, the canonical
custom fields, and the verbatim `payload` (§2.4). What differs is how much of the
landing history they keep.

### `silver_issue_current` — one row per issue id

An `AUTO CDC` flow streams `bronze_issues` through the standardisation and merges
it on `issue_id`, keeping the highest `(_seq, _row_seq)` per key and turning a
tombstone into a real row removal. Incremental, which matters because this is the
largest table and the one everything else joins.

The price: **a change to `conf/<env>.yml` needs a full refresh of this table.** A
new canonical column arrives NULL on every row the flow already merged — and so
does an edit that adds no column at all, since changing a rule's `field_id` or
its window changes the *value* of a column on rows already merged. Note what a
refresh cannot do: it replays the same bronze payloads, so after a field
migration a dormant issue keeps resolving through the rule that was in force when
its last payload was read. That is the right answer for it; §2.6 says why, and
what to do if you want otherwise.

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

**How a version is dated.** From `updated` — Jira's own last-modified stamp —
raised to a cutover where a bounded rule in `conf/<env>.yml` or a bounded
correction in `restatement/<env>.yml` is what changed the value. That floor is the
difference between a queryable version and an invisible one: a payload
re-observing an unedited issue across a cutover moves the digest with `updated`
standing still, and without the floor the version it closes would start and end at
the same instant. The as-of predicate below is closed at the start and open at the
end, so nothing is ever *inside* such an interval — the pre-cutover value would sit
in the table and never be returned.

`interval_is_nonempty` reports the ones that are left. The main remaining cause is
a denormalised name — `status_name`, `assignee_display_name`, `project_name` —
changing under a full re-extract when nobody edited the issue. That case is open;
see §"Known gaps".

A delete closes the interval at `_event_at`, the `created` on the `ISSUE_DELETE`
audit record, so it is dated when Jira recorded the delete rather than when the
sweep found it.

Two tables, not one: the flow's target is `silver_issue_scd2_states`, where the
interval is still `__START_AT` / `__END_AT` and typed as the sequence struct.
`silver_issue_scd2` is a projection over it that unwraps those into timestamps —
no window, no join. Query the second; the first is internal and its comment says
so.

Four things are worth being blunt about.

**It is *observed* state history, at extraction granularity.** If a tracked
column changed twice between two hourly runs, only the later value was ever
visible to us, and the table shows one version. No window function fixes that:
it is a property of snapshot-based history, and the extraction schedule is the
knob that moves it. The one other thing that can open a version is a mapping
window boundary (§2.6) — and only when the old and new field ids genuinely held
different values, which is still a change in what we observed.

**A change to `conf/<env>.yml` needs a full refresh of this table too, and the
failure is worse here.** On `silver_issue_current` a stale mapping means one
column is NULL on old rows. Here the mapping feeds `state_hash`, and `state_hash`
decides where one version ends and the next begins — so a stale mapping makes the
**row set** wrong, not a column. Same for any edit to `issue_scd2.tracked_columns`.
It is also why §2.6 matters: *deleting* a rule that used to be right, rather than
bounding it, destroys history on the next refresh, and the payloads that would
rebuild it are still sitting in bronze.

**An untracked column on a closed interval shows its value as the state
*ended*.** The SCD2 flow updates the open row in place when nothing tracked
moved, so the row carries the last payload that produced the state rather than
the first. With `tracked_columns: ["*"]` the untracked set is `payload`, the
self-moving columns of §2.3, and the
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
longer filled in.

```sql
-- Every issue as it stood at the end of Q1.
SELECT * FROM main.bronze.silver_issue_scd2
WHERE  valid_from_at <= '2026-03-31'
  AND (valid_to_at   >  '2026-03-31' OR valid_to_at IS NULL);
```

---

## 5. The per-issue children

Two tables around the spine, one per bronze child entity. `silver_issue_link` is
*reshaped* into a grain and vocabulary a query can use directly;
`silver_issue_watcher` is a straight projection, because Jira's grain is already
the one you want.

They are projections and joins — never aggregations. Anything that would require
*defining* something (when work starts, what counts as delivered, which ancestor
is "the epic") is left for gold; see [§10](#10-what-gold-would-do-next).

Both take their rows from `silver.sources.latest_child_snapshot`: the rows
stamped with the `_seq` of the **last payload landed for that issue** are that
issue's current collection, so a link removed in Jira is absent from the newest
snapshot and therefore absent here, with no delete feed and no extra API calls.

The anchor is the issue's own `_seq`, read off `silver_issue_current`, and not the
newest `_seq` the *child* table happens to hold for that parent. The two agree
while a collection is non-empty and part company exactly when it empties: the last
watcher stops watching, the extractor re-reads the issue and writes no watcher rows
at all — there are no child tombstones — so a per-parent maximum inside the child
table never moves off the old run and republishes the ex-watchers forever. The
same join is what cascades an issue delete into both tables.

One consequence: a run where the issue landed but its `/watchers` call answered
403 or 404 publishes an empty collection rather than the previous one. That is
the honest reading of a snapshot, and it is what the table comment claims.

### `silver_issue_link`

One row per directed link. `relationship` reads as a sentence with the issue as
subject — `blocks`, `is blocked by` — which Jira's inward/outward field pair does
not. `related_issue_is_unresolved` flags a link whose target is not in
`silver_issue_current` — either its project is invisible to the ingestion token,
or the issue has been deleted and this link has not been re-read since. The two
are indistinguishable from this table; `silver_audit_records` where
`is_issue_delete` tells them apart.

The four inward/outward *issue* columns Jira sends are not republished, because
the reshape makes them redundant: `link_direction` says which side
`related_issue_id` sits on, and the other side is always `issue_id`. The two
`link_type_*` phrasings *are* kept — `relationship` picks one of them per row, so
without both you could never recover the reverse wording of a link type.

### `silver_issue_watcher`

One row per (issue, watcher), named for the row rather than the collection. The
list costs one request per issue, so it is only fetched for issues reporting a
watch count above zero — an issue absent from this table has no watchers rather
than unknown ones.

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

One thing dominates:

**`silver_issue_scd2`.** It stores one `payload` per distinct state, which puts it
in the same size class as a deduplicated `bronze_issues`, and it grows with
ingestion history rather than with the issue count. The flow itself is
incremental — AUTO CDC merges the rows arriving in this update — so what grows is
the stored table, not the work per update.

`silver_issue_current` is cheap by comparison, and for a different reason: it is
the one incremental dataset here. Standardisation is two `selectExpr` passes with
no join and no shuffle — three where `restatement/<env>.yml` has an entry, and the
third is a passthrough by name for every column no correction mentions — applied
to the rows arriving in this update rather than to everything ever landed, and
AUTO CDC merges them on the key. Carrying `payload` costs storage, not compute —
VARIANT is shredded columnar, so a query that touches no payload path does not
read it.

The two child views are the other recompute: materialized views over bronze's
full landed history, fine at hundreds of thousands of issues and worth revisiting
beyond that. See [scaling.md](scaling.md).

The history table is not load-bearing for the rest of the layer — nothing in
silver reads it — so deleting `issue_scd2` from `10_issue_tables.py` removes that
cost outright and, per §7, removes the table from the schema on the next update.
Narrowing `tracked_columns` is the cheaper first move.

---

## 9. Runbook

**A canonical column is NULL everywhere**

```sql
SELECT * FROM main.bronze.silver_field_mapping_error WHERE severity = 'error';
```
`unknown_field_id` means a rule **in force now** names a field this site does not
have — almost always an id carried over from another environment. Compare against
`SELECT field_id, field_name FROM main.bronze.silver_issue_fields WHERE is_custom`.

An *expired* rule naming a field the site no longer has is not this: it produces
`retired_field_id` at `info`, and is what a completed migration looks like (§2.6).

**A canonical column is NULL only for a date range**

The symptom of a window that does not cover what you thought it did. Widen the
triage to warnings and look for `uncovered_window` — two rules that were meant to
hand over and do not — then read the timeline:

```sql
SELECT project_key, field_id, effective_from, effective_until, resolution
FROM   main.bronze.silver_field_mapping
WHERE  canonical_name = 'story_points'
ORDER  BY project_key, effective_from NULLS FIRST;
```

A `resolution = 'unmapped'` row between two others is the band. Fix the bounds
and full-refresh both issue tables — the payloads are still in bronze, so nothing
is lost.

**A canonical column is NULL in one project**

```sql
SELECT resolution, field_id, shadowed_by, sql_expression
FROM   main.bronze.silver_field_mapping
WHERE  canonical_name = 'story_points' AND project_key = 'OPS';
```
Add `AND is_current_rule` for a single answer, or leave it off and read the whole
timeline — a project whose field migrated has a row per side of the cutover.
`resolution = 'shadowed'` is rule 2 working as intended and `shadowed_by` says
which field took the id. `resolution = 'unmapped'` means no rule covers that
project. If the rule looks right, check the field is populated there at all:
`SELECT payload:fields.customfield_11016 FROM silver_issue_current WHERE
project_key = 'OPS' LIMIT 20`.

**Adding a canonical field**

1. Add the entry to **all three** conf files with that environment's field id.
   The names must match across files — a name in one and not another is a column
   that appears and disappears with the deploy target, which is the problem the
   layer exists to solve. `tests/test_fieldmap.py` enforces it.
2. `python tests/test_fieldmap.py && python tests/test_table_naming.py`
3. Deploy, then full-refresh both issue tables. They rebuild from bronze and the
   landing tables — no Jira calls.
4. Check `silver_field_mapping_error`.

**A value in Jira was wrong, and the history still shows it**

Fix it in Jira first and let the next run repair `silver_issue_current`. Then
declare a correction in `restatement/<env>.yml` — §2.7 is the whole procedure —
deploy, check the two tables below, and full-refresh the silver pipeline, which is
what carries the correction into history and merges the two SCD2 versions either
side of the Jira fix:

```sql
SELECT restatement_id, issues_in_scope, states_asserting_value, states_still_matching
FROM   main.bronze.silver_restatement ORDER BY restatement_id;

SELECT * FROM main.bronze.silver_field_mapping_error
WHERE  severity IN ('error', 'warning') ORDER BY check_name;
```

**A correction is deployed and the history is unchanged**

Three causes, in the order to check them:

1. **No full refresh.** A correction reaches `silver_issue_current` on the next
   ordinary run and reaches history only through a replay. `databricks bundle run
   jira_lakehouse_silver --refresh-all -t <target>`.
2. **The entry names nothing.** `restatement_matched_nothing` at `error`, and
   `issues_in_scope = 0` in `silver_restatement`. A mistyped key, or a key that
   Jira rewrote when the issue was moved between projects — the numeric id does
   not move, so scope by id when a move is in play.
3. **It reached the issues but not their history.** `states_still_matching > 0`
   with no error row: the entry found the issues and left states still holding
   the value `match` names. Usually a window that closed too early — the states
   before `effective_from` or after `effective_until` are untouched. Read what
   the history actually holds:
   `SELECT DISTINCT team_name FROM silver_issue_scd2 WHERE issue_key = 'PROJ-1234'`.

If the file is not being read at all, `no_restatement_file` at `info` names every
path the loader tried.

**Withdrawing a correction**

Delete the entry and full-refresh again. Nothing was overwritten — bronze and
`payload` still hold what Jira sent — so the observed history comes back, versions
and all. That reversibility is the reason `payload` is left disagreeing with the
corrected column rather than patched to match it.

**A Jira admin moved a custom field**

Do **not** simplify the mapping to the new id — bronze still holds payloads that
carry the old one, and the next full refresh would blank that history. Bound the
old rule with `effective_until` and add the new one; §2.6 is the whole procedure,
including how to pick the instant. Then step 2 to 4 above, and widen step 4 to
`severity IN ('error', 'warning')` so `uncovered_window` and `unknown_source_key`
are visible.

**`silver_issue_scd2` has one row per issue and nothing else**

`tracked_columns` resolved to columns that never change — or, if the block names
columns the table does not have, they were dropped and the fallback tracked
everything, which is a different symptom. Either way the error table says which:

```sql
SELECT check_name, canonical_name, message
FROM   main.bronze.silver_field_mapping_error
WHERE  check_name LIKE '%tracked%';
```

`unknown_tracked_column` and `untrackable_column` each name a column that was
dropped from the block and now opens no version; `empty_tracked_columns` means
nothing in it survived.

**The SCD2 table has a version per extraction run**

Something in the tracked set changes every time Jira is read. With `["*"]` the
usual culprits are aggregate rollups (`aggregate_time_spent_seconds`) on a busy
parent issue. Narrow `tracked_columns` to the columns you actually reason about.

**A column disagrees with `payload` on the same row**

Expected where a correction covers that row (§2.7): `payload` is the verbatim
Jira object and deliberately keeps the value Jira sent. `silver_restatement` says
which entry claims the column, and `predicate_sql` is the exact branch.

**`silver_issue_scd2` disagrees with `silver_issue_current`**

Expected, on untracked columns. A payload whose tracked columns are unchanged
updates the open row in place rather than opening a version, so on a *closed*
interval an untracked column shows its value as the state ended. If the
disagreement is on a *tracked* column of the **open** row, that is a real problem:
compare `state_hash` against `silver_field_mapping.sql_expression` for the
columns involved, and check whether the mapping changed without a full refresh.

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

So gold is where these go, each built off `silver_issue_scd2` and the spine:

- **status history and cycle time** — `silver_issue_scd2` already is this, near
  enough: consecutive versions where `status_id` changed, with the interval as
  dwell time and `status_category_key` joined on. Track `[status_id]` alone and
  the table is one row per observed status transition and nothing else. What is
  left for gold is the definitions — whether the clock starts at creation or at
  first `indeterminate`, and whether "delivered" means `resolved_at` or first
  entry into `done` — and living with the extraction granularity (§4);
- **sprint membership and commitment** — `silver_issue_scd2` carries `sprint_ids`
  per version, so a transition is one version's array diffed against the previous
  one, joined to `silver_sprints`. Committed-at-start versus injected-after-start
  is the pair worth having;
- **the hierarchy rollup** — climb `parent_issue_id`, or the `epic_key` canonical
  column in company-managed projects, and decide there which ancestor level counts
  as "the epic". Check first whether `parent_issue_key` already covers what
  `epic_key` does on your instance; modern Jira populates both;
- **a date spine and a `fact_delivery`** at (date × team × project) grain, with
  RAG thresholds — business rules, in one place;
- **cast the ids to BIGINT** there, once, consistently (§6).
