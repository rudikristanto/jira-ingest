# How the transformation pipeline works

Everything under `src/jira_lakehouse/pipelines/bronze/`. This is the half of the
system that turns files in a Volume into the tables people query. It never talks
to Jira.

If you only read one thing: there are **four curated table patterns**, and which
one an entity uses is decided entirely by *how Jira tells us that something was
deleted*. That single question explains every other design choice here — including
the fourth pattern, which is what you get when the answer is "it never is".

> The same pipeline also builds the silver layer, from the sibling
> `pipelines/silver/` directory. It is
> a separate concern with its own document — [silver.md](silver.md) — and the only
> thing you need from here is that silver reads bronze tables, so the engine
> derives the ordering per table and refreshes bronze first. Everything below is
> about bronze.

---

## 1. What the pipeline is and is not responsible for

| | Extractor (`jira_lakehouse.extract`) | Pipeline (`jira_lakehouse/pipelines/bronze/`) |
|---|---|---|
| Talks to Jira | yes | never |
| Holds a watermark | yes (`jira_sync_state`) | no |
| Knows about rate limits | yes | no |
| Decides what a delete means | yes (`audit.py`) | no |
| Owns table schemas | no | yes |
| Reruns are safe | yes (idempotent) | yes (deterministic from raw) |

The split matters when something breaks: **if data is missing, it is an extractor
problem; if data is present but wrong-shaped, it is a pipeline problem.** Check
the Volume before you debug SQL.

---

## 2. The contract between them

The extractor writes gzipped NDJSON, one object per line, always with this
envelope. The pipeline depends on nothing else:

```json
{
  "_entity":       "issue_comments",
  "_op":           "U",
  "_key":          "555",
  "_parent_key":   "10042",
  "_seq":          1785376327106729,
  "_row_seq":      2,
  "_extracted_at": "2026-07-30T01:52:07.107066+00:00",
  "_run_id":       "918273645",
  "_payload":      { "id": "555", "body": { "type": "doc" }, "...": "..." }
}
```

| Field | What the pipeline does with it |
|---|---|
| `_key` | natural primary key of the curated row |
| `_parent_key` | issue id, for child entities — the join and grouping key |
| `_op` | `U` upsert, `D` tombstone |
| `_seq` | constant for one extractor run; the ordering axis |
| `_row_seq` | monotonic within a run; breaks ties inside `_seq` |
| `_payload` | the verbatim Jira object, becomes `VARIANT` |

`_seq` + `_row_seq` together are the sequence. `_seq` alone is not enough: it is
constant across a whole run, so two rows for the same key landed in one run would
tie, and AUTO CDC would pick one arbitrarily.

---

## 3. The shape

```
  /Volumes/<cat>/bronze/jira_raw/<entity>/*.jsonl.gz
                     │
                     │  00_raw.py — Auto Loader, text + parse_json
                     ▼
        bronze.raw_<entity>          30 append-only streaming tables
        ┌──────────────────────┐     every payload ever landed, VARIANT
        │ _key _op _seq payload│     this is the replay buffer
        └──────────┬───────────┘
                   │
      ┌────────────┼──────────────┬─────────────────┬─────────────────┐
      │            │              │                 │                 │
      ▼            ▼              ▼                 ▼                 ▼
 10_issues.py  20_issue_       20_… (worklogs)  30_reference.py   40_audit.py
 AUTO CDC SCD1  children.py    AUTO CDC SCD1    latest run        newest per
      │        latest snapshot + semi join           │            record id
      ▼        per parent            │               ▼                 │
 bronze.issues + semi join           ▼        bronze.projects          ▼
   (the spine)      │        bronze.issue_worklogs   boards     bronze.audit_
                    ▼                                status …          records
           bronze.issue_comments                     (22 tables)
                  issue_changelog
                  issue_links
                  issue_watchers
                  issue_field_values
```

`bronze.issues` is the only one of those with an arrow back into the extractor:
the audit sweep reads it to turn the issue *key* an `ISSUE_DELETE` record names
into the numeric id everything is keyed on. It is the one curated table whose
*name* the extractor depends on — see §5.5.

Curated child tables read `bronze.issues`, which creates a dependency edge — the
engine refreshes `issues` first, then the children. You get that ordering for
free; there is no scheduling to write.

---

## 4. Layer 1 — `raw_*` (`00_raw.py`)

One streaming table per entity, append-only, 30 of them, all with the identical
schema.

### Why text + `parse_json` and not `cloudFiles.format=json`

This is the single most consequential line in the file:

```python
.option("cloudFiles.format", "text")
...
.withColumn("rec", expr("parse_json(value)"))
```

A Jira instance carries 200–600 custom fields, and `customfield_10123` can hold a
string on one issue and an object on the next. JSON schema inference on that
produces a table with thousands of columns that gains new ones every time somebody
adds a field in Jira, and breaks outright when a field changes type. Reading each
line as text and parsing it into a single `VARIANT` gives **one schema, forever**.
Schema drift stops being an ingestion concern and becomes a query concern, which
is where it belongs.

Querying is still fine — both of these work:

```sql
SELECT payload:fields.summary::string                       FROM bronze.raw_issues;
SELECT try_variant_get(payload, '$.fields.summary','string') FROM bronze.raw_issues;
```

### The other options, and why

| Option | Reason |
|---|---|
| `pathGlobFilter=*.jsonl.gz` | the writer stages files elsewhere and moves them in, so a partial file is never visible — this is the second line of defence |
| `includeExistingFiles=true` | a newly added entity picks up history already sitting in the Volume |
| `useIncrementalListing=auto` | directory listing rather than file notification; the writer makes few large files, and notification mode would need SNS/SQS wiring on AWS |
| `cluster_by=["_parent_key","_key"]` | the child patterns group and join on exactly these |

### Expectations

```python
@dp.expect_or_drop("has_key", "_key IS NOT NULL")
@dp.expect_or_drop("has_sequence", "_seq IS NOT NULL")
```

These should never fire. They are not validating Jira — they are validating
`landing.py`. A non-zero drop count in the event log means the envelope is
malformed, which is a bug in our own writer, not bad source data. Treat it as a
P1, not as noise to tune away.

### Why keep raw at all

Three things depend on it:

1. **Replay.** Change a projection, full-refresh the curated table, and it
   rebuilds from raw with zero Jira calls.
2. **Delete audit.** Tombstones are removed from `issues` but live forever in
   `raw_issues` — the record that our side of a deletion happened. Pair it with
   `bronze.audit_records WHERE is_issue_delete` for Jira's side: who deleted it,
   when, and from which address.
3. **Debugging.** When a column is null, you can see the payload it came from.

---

## 5. Layer 2 — the four patterns

### The decision rule

> **How does Jira tell us this thing was deleted?**
>
> - *It has a delete feed, or we synthesise tombstones* → **Pattern A: AUTO CDC**
> - *We re-fetch the parent's whole collection each time* → **Pattern B: latest snapshot per parent**
> - *We re-read the entire entity every run* → **Pattern C: latest run**
> - *It is never deleted at all* → **Pattern D: newest row per key**

Everything else follows.

### Pattern A — AUTO CDC SCD1 (`bronze.issues`, `issue_worklogs_scd`)

```python
dp.create_streaming_table(name="issues", cluster_by=["project_key", "issue_id"])

dp.create_auto_cdc_flow(
    target="issues",
    source="issue_changes",                              # a streaming temp view
    keys=["issue_id"],
    sequence_by=struct(col("_seq"), col("_row_seq")),
    apply_as_deletes=expr("_op = 'D'"),
    except_column_list=["_op"],
    stored_as_scd_type=1,
)
```

Used where a real delete signal exists: issues (tombstones written by `audit.py`
from the `ISSUE_DELETE` records in Jira's audit log) and worklogs
(`/worklog/deleted`). AUTO CDC keeps the row with the highest sequence per key,
and `apply_as_deletes` turns a tombstone into an actual row removal rather than a
soft-delete flag.

Three consequences worth internalising:

- **Out-of-order arrival is fine.** The outcome is "highest sequence wins", so
  replaying the whole raw history in any order converges to the same state.
- **A tombstone written in error self-heals.** The next incremental run re-lands
  the issue with a higher sequence and it reappears. No manual repair. That is
  also what restores an issue somebody pulled back out of the project trash.
  The same rule read the other way is why the extractor runs the audit sweep
  *after* the issue extraction: a stale search hit for a just-deleted issue would
  otherwise land second and undo the tombstone.
- **A tombstone for a key the table does not hold is a no-op.** Nothing matches,
  nothing is deleted, no error. This is what happens when an issue is created and
  deleted between two runs.
- **`except_column_list=["_op"]`** keeps the control column out of the published
  table. `_seq`, `_row_seq` and `_extracted_at` are deliberately kept — they are
  how you answer "when did we last see this row".

Switching to SCD2 is one character: `stored_as_scd_type=2`, and the target gains
`__START_AT` / `__END_AT`.

### Pattern B — latest snapshot per parent (the five child tables)

```python
raw    = spark.read.table(f"raw_{e}")
latest = raw.groupBy("_parent_key").agg(sql_max("_seq").alias("_seq"))
live   = spark.read.table("issues").select(col("issue_id").alias("_parent_key"))

return (raw.join(latest, ["_parent_key", "_seq"], "inner")   # newest snapshot
           .join(live,   ["_parent_key"], "leftsemi")        # cascade delete
           .selectExpr(*cols))
```

Used for `issue_comments`, `issue_links`, `issue_watchers`, `issue_field_values`,
`issue_changelog`.

The trick: every time the extractor touches an issue it re-lands that issue's
**entire** child collection, stamped with the run's `_seq`. So "the current state
of issue X's comments" is exactly "the rows carrying the highest `_seq` we hold for
issue X". A comment deleted in Jira is simply absent from the newest snapshot, so
it is absent from the table. **No delete feed, no extra API calls, no
reconciliation.**

Two joins, two jobs:

- the **inner join to `latest`** collapses history to the current snapshot →
  handles child deletes;
- the **`leftsemi` against `issues`** drops children of issues that no longer
  exist → handles cascade deletes.

The second one is why a deleted issue takes its comments, links, watchers, field
values and changelog with it, with no cleanup job anywhere.

### Pattern C — latest run (the 22 reference tables)

```python
raw    = spark.read.table(f"raw_{e}")
newest = raw.groupBy().agg(sql_max("_seq").alias("_seq"))   # whole-table max
return raw.join(newest, ["_seq"], "inner").selectExpr(*REFERENCE[e])
```

Reference entities are re-read in full every run, so "current" means "the newest
run's rows". A project, component, sprint or group that stops coming back is
absent from the newest snapshot — deletes handled, again for free.

#### One projection per entity

`REFERENCE` in `30_reference.py` is a dict of entity → column list, same shape as
`CHILDREN` in `20_issue_children.py`. Each entity names the fields that endpoint
actually returns: `projects` gets `project_type_key` and `is_archived`,
`issue_fields` gets `field_type` and `custom_field_number`, `application_roles`
gets the licence seat counts.

`payload` is still on every table and is still the answer for anything not
projected:

```sql
SELECT project_key, payload:insight.totalIssueCount::bigint FROM bronze.projects;
```

This file used to emit *one* generic list for all 22 tables — `id`, `name`,
`description`, the five fan-out foreign keys, `payload`. That was cheap to
maintain and wrong in three ways, all of which are worth understanding because
they explain what the columns are now:

**The fan-out keys only mean something on four tables.** `_projectId`,
`_boardId`, `_roleId`, `_groupId` and `_schemeId` are *stamps* — the extractor
writes them onto rows fetched from a per-parent endpoint (`fanout_stamp` in
`specs.py`), because the response body frequently does not say which parent it
came from:

| Entity | Endpoint | Without the stamp |
|---|---|---|
| `user_group` | `/group/member?groupId=X` | rows are plain user objects with **no group field at all** — the membership is unrecoverable |
| `project_role_actor` | `/project/{id}/role/{roleId}` | rows are bare actor objects — no project, no role |
| `sprints` | `/board/{boardId}/sprint` | payload has `originBoardId`, which is the board the sprint was *created* on, not the one that returned it |
| `project_board` | `/board/{boardId}/configuration` | the `{projectId}:{boardId}` key is built entirely from stamps |
| `project_components`, `version`, `security_level` | `/project/{id}/component`, … | payload usually carries `projectId` / `issueSecuritySchemeId` too, so the stamp corroborates rather than being the only route |

On the other eighteen tables all five were NULL forever.
`tests/test_reference_projection.py` now enforces both directions: a projection
may only read a stamp its `FullSpec` actually writes, and a stamp the extractor
bothers to write must be surfaced.

**`name` was NULL on the person-shaped tables.** Jira's GDPR migration removed
`name` and `username` from user objects, replacing them with `accountId` +
`displayName`, so `users`, `user_group` and `project_role_actor` had a
silently-empty column where the answer was `displayName` all along. They now
project `display_name` directly. (`project_role_actor` is the softest case:
`RoleActor` does still carry a deprecated `name`, so *group* actors may populate
it while *user* actors never do — `actor_display_name` is populated for both.)

**Everything else was stringly-typed or hidden.** Booleans, timestamps, dates
and counts are typed properly now.

Two conventions in the new lists:

- **Ids stay STRING.** `bronze.issues` carries `project_id`, `status_id` and the
  rest as strings, and a bronze layer where half the keys are BIGINT and half
  STRING means a cast on every join. It is only the *keys* that are left alone.
  Cast in silver, once, where the fact tables can be cast to match.
- **The grain is unchanged** — in particular `sprints` is still one row per
  *(sprint, board)*. See below.

#### Renaming the curated tables

Covered in §5.5 — it applies to the whole curated layer, not just these 22.

#### Caveat — `sprints` is one row per *(sprint, board)*, not per sprint

`sprints` fans out over `boards`, calling `/rest/agile/1.0/board/{boardId}/sprint`
once per board, and keys each row on the sprint id alone. That is fine as long as
each sprint is returned by exactly one board — which Jira does not guarantee.

Atlassian documents the opposite ([Sprints appearing on multiple
boards](https://support.atlassian.com/jira/kb/sprints-appearing-on-multiple-boards-in-jira-data-center-server-or-cloud/)).
A sprint shows up on more than one board when:

* a board referencing the sprint was **copied** — the sprint references are
  copied with it;
* two boards have **overlapping JQL filters**, so issues carrying the sprint
  match both.

When that happens the extractor lands the same sprint once per board. The rows
are not identical — each carries its own `_boardId` stamp — so the reference view
emits all of them and `bronze.sprints` holds *N* rows for that sprint, differing
only in `board_id`.

This is a grain question, not corruption: the table is genuinely
`(sprint × board that surfaced it)`. Nothing is lost, but
`SELECT count(*) FROM bronze.sprints` over-counts, and any join on `sprint_id`
alone fans out.

`origin_board_id` is the discriminator — it holds the board the sprint was
actually created on, and is now a real column alongside `board_id`:

```sql
-- One row per sprint, attributed to its origin board.
SELECT * FROM bronze.sprints WHERE board_id = origin_board_id;

-- Or, robust to an origin board the token cannot see:
SELECT * FROM bronze.sprints
QUALIFY row_number() OVER (PARTITION BY sprint_id ORDER BY board_id) = 1;
```

Prefer the `QUALIFY` form for anything load-bearing. Filtering on
`origin_board_id` looks cleaner but silently drops sprints whose origin board has
been deleted or is invisible to the ingestion token, and those sprints are
exactly the ones you are least likely to notice missing.

Check which situation you are in before assuming:

```sql
SELECT sprint_id, sprint_name, count(*) AS boards, collect_set(board_id) AS on_boards
FROM   bronze.sprints
GROUP  BY sprint_id, sprint_name
HAVING count(*) > 1;
```

An empty result means your boards do not overlap and you can treat `sprint_id` as
unique — but re-check it after anyone copies a board.

### `issue_worklogs`: A and B together

Worklogs are the one entity that needs both. Jira reports worklog deletions
(`/worklog/deleted`) but does *not* report the worklogs destroyed when an issue is
deleted. So:

```
raw_issue_worklogs → AUTO CDC SCD1 → issue_worklogs_scd → MV semi-join issues → issue_worklogs
                     (real deletes)                        (cascade deletes)
```

`issue_worklogs_scd` is internal plumbing; query `issue_worklogs`.

### Pattern D — newest row per key (`bronze.audit_records`)

```python
return (
    spark.read.table("raw_audit_records")
    .selectExpr("*", "row_number() OVER (PARTITION BY _key "
                     "ORDER BY _seq DESC, _row_seq DESC) AS _rn")
    .where("_rn = 1")
    .selectExpr(*AUDIT_COLS)
)
```

The audit log is the one entity where the decision rule's question has no answer:
records are immutable and Jira never deletes them — they age out of the retention
window instead, and a record that has aged out is not "deleted", it is simply
outside every window we will ever ask for.

So there is no delete mechanism to build, and the only work left is
de-duplication. The same record lands more than once by design: every run re-reads
the `lookback` overlap, and a sweep that had to bisect a window shares the seam
between the halves, so a record can arrive twice *within one run* as well as
across runs. `_seq` is constant per run and `_row_seq` breaks ties inside it, so
newest-wins on the pair collapses both cases. The rows are identical either way —
what would otherwise break is `COUNT(*)`.

### Which entity uses what

| Pattern | Tables | Delete mechanism |
|---|---|---|
| A — AUTO CDC SCD1 | `issues` | tombstones from `ISSUE_DELETE` audit records |
| A + B | `issue_worklogs` | `/worklog/deleted` + cascade |
| B — snapshot per parent | `issue_comments`, `issue_links`, `issue_watchers`, `issue_field_values`, `issue_changelog` | absence from newest parent snapshot + cascade |
| C — latest run | the 22 reference tables | absence from newest full refresh |
| D — newest per key | `audit_records` | none; the records are immutable |

---

## 5.5 Renaming tables

Every table the pipeline defines is named `{prefix}_<entity>_{suffix}` by the
same rule, from **three independent pairs** of bundle variables:

| Layer | Variables | Defaults | Covers |
|---|---|---|---|
| Curated | `bronze_table_prefix` / `bronze_table_suffix` | `` / `` | `issues`, the five per-issue children, `issue_worklogs` (+ internal `issue_worklogs_scd`), `audit_records`, the 22 reference tables |
| Landing | `raw_table_prefix` / `raw_table_suffix` | `raw` / `` | the 30 streaming tables |
| Silver | `silver_table_prefix` / `silver_table_suffix` | `silver` / `` | the 11 silver facts and the 22 dimension views |

Empty parts drop out with their separator. **There is no hardcoded `raw_` or
`silver_` anywhere** — the landing tables are called `raw_issues` purely because
their prefix defaults to `raw`, and changing it changes the whole name:

| curated | landing | silver | Result |
|---|---|---|---|
| `` / `` | `raw` / `` | `silver` / `` — the defaults | `issues`, `projects`, `raw_issues`, `silver_projects` |
| `bronze` / `` | `raw` / `` | `silver` / `` | `bronze_issues`, `bronze_projects`, `raw_issues` |
| `` / `` | `landing` / `` | `silver` / `` | `issues`, `projects`, `landing_issues` |
| `bronze` / `v2` | `landing` / `hist` | `slv` / `v3` | `bronze_issues_v2`, `landing_issues_hist`, `slv_issue_current_v3` |

> **Colliding pairs are refused.** All three layers live in one schema and their
> entity sets overlap heavily: raw and curated share `issues`, the children and
> all 22 reference names, and the silver dimension views reuse those same 22
> names verbatim. If two pairs normalise to the *same* prefix and suffix, every
> shared entity produces two datasets with one name. Clearing `raw_table_prefix`
> without setting a curated prefix, or clearing `silver_table_prefix`, are the
> two ways to reach that by accident. `naming.assert_distinct` raises at
> graph-build time naming the setting, rather than letting the pipeline fail
> later on a duplicate dataset.

### Why three pairs and not one

Because the renames cost wildly different amounts, and you almost always want
only the cheap ones.

**Curated is cheap.** Materialized views and streaming targets that rebuild from
the landing layer with no Jira calls.

**Silver is cheaper still.** Every silver dataset is a materialized view over
bronze — no checkpoint, no Jira, and nothing downstream of it yet.

**Landing is not.** These are streaming tables. A rename **drops the old table
and creates a new one with a fresh Auto Loader checkpoint**, so it re-reads every
file in the Volume — and the `AUTO CDC` flows that consume the issues and worklog
landing tables by stream reset with it. It is correct, and it assumes the Volume
is still the full archive rather than something that has been pruned (§7). One
shared knob would have made "namespace the tables people query" quietly drag all
of that along behind it.

Two things stay out of both pairs:

- **The temporary views** `issue_changes` and `worklog_changes` are not tables in
  the schema, so there is nothing to rename — and they stay the `source` of their
  `AUTO CDC` flows while the `target` follows.
- **`jira_sync_state`** belongs to the extractor, not the pipeline. Renaming it
  would orphan every watermark.

### The one place a rename leaves the pipeline

The audit sweep in `extract/audit.py` reads the curated `issues` table. An
`ISSUE_DELETE` audit record names the issue by **key**, and everything here is
keyed on the numeric **id**, so that table is where the two are joined up. It is a
job task, not a pipeline flow, so it cannot see `jira.bronze_table_prefix`; it
takes `--bronze-table-prefix` / `--bronze-table-suffix` instead, and
`resources/jira_lakehouse.job.yml` feeds both from the **same bundle variables**
the pipeline uses:

```yaml
- --bronze-table-prefix=${var.bronze_table_prefix}
- --bronze-table-suffix=${var.bronze_table_suffix}
```

So on a bundle deploy the two cannot drift. A hand-rolled job definition can
still get it wrong, and it would be a silent failure — every delete becoming an
unresolvable key, logged one line at a time, while the run reports success. It
refuses instead:

```
cannot read main.bronze.issues: [TABLE_OR_VIEW_NOT_FOUND] … The extractor has
landed issues before, so this is not a first run and the table should exist.
The usual cause is a naming mismatch … Delete detection is refusing to continue
rather than drop deletes it could not look up.
```

The `jira_sync_state` watermark is what separates that from a genuine first run,
where no curated table exists yet and skipping is correct.

> **This is a migration, not a setting.** Changing any of the four renames a whole
> layer at once, and §8 applies: the pipeline **drops tables it no longer
> defines**, so the old names disappear from the schema on the next update along
> with their data, and anything pointing at them breaks. Schedule it, don't flip
> it.

### The failure mode this can cause

The table *definitions* are not the hard part. The **reads between them** are:
every curated table reads a landing table, the children semi-join `issues` for
cascade deletes, and `issue_worklogs` reads `issue_worklogs_scd`. Silver makes
this worse, not better — it reads bronze in a dozen places and reads *itself* as
well: every fact joins `silver_issue_current` for its spine, and
`silver_issue_change` joins `silver_field_mapping` to resolve field names. A
rename that lands on the definitions but not on those reads builds perfectly
cleanly and returns **empty tables** — a join against a name that no longer
exists.

Two more ways to get it wrong, both of which the removed `raw_` infix used to
make impossible: reaching for the *curated* namer to build a landing name
(`bronze_raw_issues` when the table is `landing_issues_hist`), and hardcoding
`f"raw_{entity}"` in a read so it ignores the prefix entirely.

So every module takes its names from one place, and says which layer it means:

```python
from jira_lakehouse.naming import curated_namer, raw_namer, silver_namer

table_name  = curated_namer(spark)   # jira.bronze_table_{prefix,suffix}
raw_name    = raw_namer(spark)       # jira.raw_table_{prefix,suffix}
silver_name = silver_namer(spark)    # jira.silver_table_{prefix,suffix}

ISSUES     = table_name("issues")            # -> bronze_issues_v2
RAW_ISSUES = raw_name("issues")              # -> landing_issues_hist
CURRENT    = silver_name("issue_current")    # -> slv_issue_current_v3
```

`tests/test_table_naming.py` executes all nine transformation modules against a
stubbed `spark`, *calls every flow body* (module-level execution alone never
reaches the reads), and across nine configurations asserts that each knob moves
only its own layer, that the defaults still produce today's names, that
colliding namespaces are refused, and that **no read points at a table nobody
defines**. That last check is the one that matters — it catches all three failure
modes above, across all 91 tables.

---

## 6. Worked example: one comment, end to end

Someone edits comment `555` on issue `10042` at 09:15.

1. **10:17** the extractor's window covers 09:15, so issue `10042` comes back from
   `/search/jql`. Its `comment` node is re-read whole.
2. It lands `{_entity: issue_comments, _key: "555", _parent_key: "10042", _seq: 1785…, _payload: {...}}`
   into `/Volumes/.../issue_comments/`, alongside every other comment on that issue.
3. **Auto Loader** picks up the file, `parse_json` makes `payload` a VARIANT, and a
   row is appended to `bronze.raw_issue_comments`. The previous version of comment
   `555` is still there, with a lower `_seq`.
4. **The MV** computes `max(_seq)` for `_parent_key = "10042"`, which is now this
   run, and keeps only rows from it. The old version drops out.
5. The `leftsemi` confirms `10042` is still in `bronze.issues`.
6. `bronze.issue_comments` shows the new body.

Now suppose someone **deletes** comment `554` instead. Nothing signals that. But
step 2 re-lands the collection *without* `554`, so at step 4 it is not in the
newest snapshot and vanishes from the curated table. The deletion propagated with
zero API support.

And if the **issue** is deleted: the next run's audit sweep reads an
`ISSUE_DELETE` record naming `ABC-7`, resolves that key to `10042` against
`bronze.issues`, and writes `{_entity: issues, _key: "10042", _op: "D"}` — after
the issue extraction in the same run, so nothing can outrank it. AUTO CDC removes
it from `bronze.issues`, and at step 5 every one of its children fails the
semi-join.

---

## 7. Refresh semantics — read this before clicking anything

| Action | What happens | Jira calls |
|---|---|---|
| **Validate** | builds the graph, moves no data | none |
| **Update** (normal run) | Auto Loader reads new files; MVs recompute or update incrementally | none |
| **Full refresh** on a `raw_*` table | resets the Auto Loader checkpoint, re-reads **every file in the Volume** | none |
| **Full refresh** on a curated table | truncates and rebuilds from `raw_*` | none |
| **Full refresh all** | both of the above | none |

**No pipeline action ever calls Jira.** That is the point of the landing zone —
you can rebuild the entire bronze layer from files, at any time, without touching
the source or your rate-limit budget. Change a projection, full-refresh, done.

A full refresh of `issues` replays every `U` and `D` in `raw_issues` in sequence
order and converges to the identical final state, tombstones included.

### The pruning trap

Because full refresh rebuilds from `raw_*`, **the raw tables are load-bearing, not
just archival.** Deleting rows from them by age is a data-loss bug:

```sql
-- WRONG. An issue not touched in 30 days has no snapshot left,
-- so its comments disappear entirely on the next refresh.
DELETE FROM bronze.raw_issue_comments WHERE _extracted_at < current_timestamp() - INTERVAL 30 DAYS;
```

If you must prune, delete **superseded snapshots**, never a time range:

```sql
-- Safe: keeps exactly the newest snapshot per issue.
DELETE FROM bronze.raw_issue_field_values AS r
WHERE _seq < (SELECT max(_seq) FROM bronze.raw_issue_field_values x
              WHERE x._parent_key = r._parent_key);
```

And note **which raw tables you may prune at all**:

- Pattern B and C sources are read with `spark.read` (batch) → deletes are fine.
- `raw_issues` and `raw_issue_worklogs` are read with `spark.readStream` → deleting
  from them **breaks the stream** with a "detected a data update in the source
  table" failure. You would have to add `.option("skipChangeCommits", "true")` to
  the reader, and then you have permanently given up the ability to full-refresh
  `issues` correctly. Don't prune these.

The Volume files are the real archive; the raw tables are the replay mechanism.
They are not the same thing.

---

## 8. The loop pattern, and its one sharp edge

`00_raw.py` and `30_reference.py` define tables in a `for` loop, driven by
`jira_lakehouse.specs`. That is why adding a reference entity is still one dict
entry: an entity with no `REFERENCE` projection yet falls back to the old generic
`id`/`name`/`description` shape and says so in its table comment, so it is never
silently missing while you write the real column list.

The factory function is not stylistic:

```python
def define_raw_table(entity: str) -> None:
    @dp.table(name=f"raw_{entity}")
    def _raw(source_entity: str = entity):     # bound at definition time
        ...

for _entity in ALL_ENTITIES:
    define_raw_table(_entity)
```

Decorating inside a bare loop closes over the loop variable, so every table ends up
reading whichever entity happened to be last. The factory plus the default-argument
binding gives each closure its own value. This is a documented LDP footgun and it
fails silently — 30 tables, all containing the same data.

Silver's `30_dimensions.py` iterates the same registry, for the same reason and
with the same factory.

> **The sharp edge:** the pipeline drops tables it no longer defines. Remove an
> entity from `ALL_ENTITIES` and its table disappears from the schema on the next
> update, along with its data — *and* its silver dimension view. Retire tables
> deliberately, and check what in silver reads them first.

---

## 9. Timestamps

Jira returns `2026-07-30T09:15:22.123+0800` — an offset-local string, not UTC and
not `Z`. Every timestamp column goes through:

```python
JIRA_TS = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"
to_timestamp(try_variant_get(payload, '$.fields.updated', 'string'), JIRA_TS)
```

The `Z` pattern consumes `+0800` and produces a true instant. Cast naively and
every timestamp in bronze is silently wrong by the token owner's UTC offset — and
because it is *consistently* wrong, nothing looks broken.

The pipeline also pins `spark.sql.session.timeZone = UTC` (in
`resources/jira_lakehouse.pipeline.yml`) so nobody has to wonder what a bronze
timestamp is expressed in. The original string is always still in `payload`.

---

## 10. Debugging

| Symptom | Likely cause | First check |
|---|---|---|
| Table empty, extractor green | files not landing where the pipeline looks | `LIST '/Volumes/<cat>/bronze/jira_raw/issues/'` |
| A column is all null | wrong VARIANT path | run the `try_variant_get` against `raw_*` in a SQL editor |
| Rows dropped by expectations | malformed envelope — our bug | event log `data_quality`, then `landing.py` |
| Child table missing rows for one issue | that issue is not in `bronze.issues` | the semi-join is doing its job; is it tombstoned? |
| Child rows are stale | a newer snapshot exists but the MV has not refreshed | `SELECT max(_seq) FROM raw_… WHERE _parent_key = …` vs the curated row |
| Everything stale after a deploy | pipeline failed on graph build | **Validate**, not Start |
| MV refresh very slow | full recompute over a large raw table | `docs/scaling.md` |

Work from raw outward. `raw_*` holds the truth about what the extractor actually
produced, and 90% of pipeline bugs are a VARIANT path typo that a 30-second query
against `raw_issues` will settle:

```sql
SELECT _key,
       try_variant_get(payload, '$.fields.customfield_10020', 'double') AS story_points
FROM   bronze.raw_issues
WHERE  _seq = (SELECT max(_seq) FROM bronze.raw_issues)
LIMIT  20;
```

---

## 11. Changing things

**Add a column to `issues`** — add one entry to `ISSUE_COLS` in `10_issues.py`,
deploy, full-refresh `issues`. It rebuilds from `raw_issues`; no Jira calls.

**Add a reference table** — one `FullSpec` in `specs.py`. `00_raw.py` and
`30_reference.py` both iterate the registry, so the raw streaming table and the
curated MV appear on the next deploy.

**Add a per-issue child** — emit it in `extract/incremental.py`'s `_emit_issue`, then add
a `CHILDREN` entry in `20_issue_children.py`. It inherits snapshot child deletes
and cascade deletes automatically.

**Get SCD2 history on issues** — it is already there twice, both with the same
configurable tracked-column set ([silver.md §4](silver.md)). `silver_issue_scd2`
is built from `raw_issues`, so history is reconstructed retroactively for
everything already landed — a nice property of keeping the raw layer — but only
at the granularity the extractor ran at. `silver_issue_scd2_changelog` replays
`raw_issue_changelog` into the same shape and does not have that gap, at the cost
of publishing only the columns Jira keeps history for. Bronze stays SCD1
deliberately: `issues` is what every child table semi-joins for cascade deletes
and what the audit sweep resolves issue keys against, and neither wants a table
with two rows per key.

**Change a child's delete semantics** — that is a pattern change, not a column
change. Re-read §5 first; the pattern encodes an assumption about how the
extractor fetches that entity, and changing one without the other breaks deletes
quietly.
