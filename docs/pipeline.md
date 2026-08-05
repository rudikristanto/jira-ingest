# How the transformation pipeline works

Everything under `pipelines/transformations/`. This is the half of the system that
turns files in a Volume into the tables people query. It never talks to Jira.

The silver dimension layer (`pipelines/silver/`) is a second pipeline with its own
document — [silver.md](silver.md). It reads `bronze.raw_*` directly rather than
the curated tables described here, and §5 explains why that is the right edge.

If you only read one thing: there are **three curated table patterns**, and which
one an entity uses is decided entirely by *how Jira tells us that something was
deleted*. That single question explains every other design choice here.

---

## 1. What the pipeline is and is not responsible for

| | Extractor (`src/jira_bronze/`) | Pipeline (`pipelines/transformations/`) |
|---|---|---|
| Talks to Jira | yes | never |
| Holds a watermark | yes (`jira_sync_state`) | no |
| Knows about rate limits | yes | no |
| Decides what a delete means | yes (`reconcile.py`) | no |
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
        bronze.raw_<entity>          29 append-only streaming tables
        ┌──────────────────────┐     every payload ever landed, VARIANT
        │ _key _op _seq payload│     this is the replay buffer
        └──────────┬───────────┘
                   │
      ┌────────────┼─────────────────────┬──────────────────────┐
      │            │                     │                      │
      ▼            ▼                     ▼                      ▼
 10_issues.py   20_issue_children.py   20_… (worklogs)     30_reference.py
 AUTO CDC SCD1  latest snapshot        AUTO CDC SCD1       latest run
      │          per parent + semi      + semi join            │
      ▼          join                        │                 ▼
 bronze.issues        │                      ▼          bronze.projects
   (the spine)        ▼               bronze.issue_worklogs    boards
              bronze.issue_comments                            status …
                     issue_changelog                           (22 tables)
                     issue_links
                     issue_watchers
                     issue_field_values
```

Curated child tables read `bronze.issues`, which creates a dependency edge — the
engine refreshes `issues` first, then the children. You get that ordering for
free; there is no scheduling to write.

---

## 4. Layer 1 — `raw_*` (`00_raw.py`)

One streaming table per entity, append-only, 29 of them, all with the identical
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
   `raw_issues` — the only record that a deletion happened. Pair it with
   `bronze.jira_delete_quarantine` to see what is *pending* deletion.
3. **Debugging.** When a column is null, you can see the payload it came from.

---

## 5. Layer 2 — the three patterns

### The decision rule

> **How does Jira tell us this thing was deleted?**
>
> - *It has a delete feed, or we synthesise tombstones* → **Pattern A: AUTO CDC**
> - *We re-fetch the parent's whole collection each time* → **Pattern B: latest snapshot per parent**
> - *We re-read the entire entity every run* → **Pattern C: latest run**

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

Used where a real delete signal exists: issues (tombstones from `reconcile.py`)
and worklogs (`/worklog/deleted`). AUTO CDC keeps the row with the highest
sequence per key, and `apply_as_deletes` turns a tombstone into an actual row
removal rather than a soft-delete flag.

Three consequences worth internalising:

- **Out-of-order arrival is fine.** The outcome is "highest sequence wins", so
  replaying the whole raw history in any order converges to the same state.
- **A false-positive tombstone self-heals.** The next incremental run re-lands the
  issue with a higher sequence and it reappears. No manual repair.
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
return raw.join(newest, ["_seq"], "inner").selectExpr(*REFERENCE_COLS)
```

Reference entities are re-read in full every run, so "current" means "the newest
run's rows". A project, component, sprint or group that stops coming back is
absent from the newest snapshot — deletes handled, again for free.

The projection is deliberately generic (`id`, `name`, `description`, the fan-out
foreign keys, `payload`). Twenty-two bespoke column lists would be a lot of
maintenance for lookup tables nobody joins on more than a column or two. Reach into
`payload` for the rest:

```sql
SELECT id, payload:lead.displayName::string AS project_lead FROM bronze.projects;
```

Being generic has two consequences worth knowing before you build anything on
these tables. Neither loses data — `payload` always has the full object — but
both will mislead you if you assume the flat columns tell the whole story.

#### Caveat 1 — `name` is NULL on the three person-shaped tables

`REFERENCE_COLS` reads `$.name`. Jira's GDPR migration removed `name` and
`username` from user objects and replaced them with `accountId` + `displayName`,
so any entity whose rows are *people* has no `name` field at all and the column
comes back NULL for every row:

| Table | Endpoint | Why `name` is NULL | Use instead |
|---|---|---|---|
| `users` | `/rest/api/3/users/search` | user object: `accountId`, `displayName`, `active` | `payload:displayName::string` |
| `user_group` | `/rest/api/3/group/member` | same user object, per group member | `payload:displayName::string` — and `group_name` is already a real column, stamped from the parent |
| `project_role_actor` | `/rest/api/3/project/{id}/role/{roleId}` | `RoleActor` has a deprecated `name`, GDPR-stripped for user actors | `payload:displayName::string` |

`project_role_actor` is the softest of the three: the `RoleActor` schema does
still carry `name`, so *group* actors may populate it while *user* actors do not.
Treat it as unreliable rather than reliably empty, and read `displayName`.

Everything else is unaffected — `projects`, `boards`, `sprints`,
`project_roles`, `status`, `priority` and the rest all have a genuine `name`.

The gap is cosmetic, but the flat column is what people reach for first, and a
silently-NULL column is worse than an absent one. Two ways out:

```sql
-- Per-query: read the VARIANT directly.
SELECT id, payload:displayName::string AS display_name, active
FROM   bronze.users;
```

```python
# Or fix it once for all 22 tables, in REFERENCE_COLS (30_reference.py):
"coalesce(try_variant_get(payload, '$.name', 'string'),"
"         try_variant_get(payload, '$.displayName', 'string')) AS name",
```

The `coalesce` is safe for every entity: nothing that has a real `name` also has
a conflicting `displayName` at the top level, so the fallback only ever fires
where the column is NULL today.

#### Caveat 2 — `sprints` is one row per *(sprint, board)*, not per sprint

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
`SELECT count(*) FROM bronze.sprints` over-counts, and any join on `id` alone
fans out.

`originBoardId` is the discriminator — it holds the board the sprint was actually
created on:

```sql
-- One row per sprint, attributed to its origin board.
SELECT *
FROM   bronze.sprints
WHERE  board_id = payload:originBoardId::string;

-- Or, robust to an origin board the token cannot see:
SELECT * FROM bronze.sprints
QUALIFY row_number() OVER (PARTITION BY id ORDER BY board_id) = 1;
```

Prefer the `QUALIFY` form for anything load-bearing. Filtering on
`originBoardId` looks cleaner but silently drops sprints whose origin board has
been deleted or is invisible to the ingestion token, and those sprints are
exactly the ones you are least likely to notice missing.

Check which situation you are in before assuming:

```sql
SELECT id, name, count(*) AS boards, collect_set(board_id) AS on_boards
FROM   bronze.sprints
GROUP  BY id, name
HAVING count(*) > 1;
```

An empty result means your boards do not overlap and you can treat `id` as
unique — but re-check it after anyone copies a board.

#### Both caveats are fixed in silver, not here

`silver.dim_users`, `dim_user_group` and `dim_project_role_actor` project
`displayName` as a real column, and `silver.dim_sprints` is one row per sprint
with the discarded board associations kept in `board_count` / `board_ids`. That
is the division of labour: bronze stays generic and lossless, silver is where the
projections get opinionated. Fixing them in `REFERENCE_COLS` instead would change
22 tables to serve two of them. See [silver.md](silver.md).

### `issue_worklogs`: A and B together

Worklogs are the one entity that needs both. Jira reports worklog deletions
(`/worklog/deleted`) but does *not* report the worklogs destroyed when an issue is
deleted. So:

```
raw_issue_worklogs → AUTO CDC SCD1 → issue_worklogs_scd → MV semi-join issues → issue_worklogs
                     (real deletes)                        (cascade deletes)
```

`issue_worklogs_scd` is internal plumbing; query `issue_worklogs`.

### Which entity uses what

| Pattern | Tables | Delete mechanism |
|---|---|---|
| A — AUTO CDC SCD1 | `issues` | tombstones from the per-project reconcile sweep |
| A + B | `issue_worklogs` | `/worklog/deleted` + cascade |
| B — snapshot per parent | `issue_comments`, `issue_links`, `issue_watchers`, `issue_field_values`, `issue_changelog` | absence from newest parent snapshot + cascade |
| C — latest run | the other 22 | absence from newest full refresh |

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

And if the **issue** is deleted: the daily reconcile confirms it is missing from
its project's sweep on two consecutive runs, then writes
`{_entity: issues, _key: "10042", _op: "D"}`. AUTO CDC removes it from
`bronze.issues`, and at step 5 every one of its children fails the semi-join.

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
`jira_bronze.specs`. That is why adding a reference entity is one dict entry.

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
fails silently — 29 tables, all containing the same data.

> **The sharp edge:** the pipeline drops tables it no longer defines. Remove an
> entity from `ALL_ENTITIES` and its table disappears from the schema on the next
> update, along with its data. Retire tables deliberately, and check that nothing
> in silver depends on them first — `pipelines/silver/10_dimensions.py` raises on
> a projection whose `raw_*` table no longer exists, which is the check firing.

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
`resources/jira_bronze.pipeline.yml`) so nobody has to wonder what a bronze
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

**Add a per-issue child** — emit it in `extract_incremental._emit_issue`, then add
a `CHILDREN` entry in `20_issue_children.py`. It inherits snapshot child deletes
and cascade deletes automatically.

**Switch issues to SCD2** — `stored_as_scd_type=2`, full-refresh `issues`. History
is reconstructed from raw, so you get retroactive SCD2 for everything already
landed, which is a nice property of keeping the raw layer.

**Change a child's delete semantics** — that is a pattern change, not a column
change. Re-read §5 first; the pattern encodes an assumption about how the
extractor fetches that entity, and changing one without the other breaks deletes
quietly.
