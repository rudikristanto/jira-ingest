# How the transformation pipeline works

Everything under `src/jira_lakehouse/pipelines/`. This is the half of the system
that turns files in a Volume into the tables people query. It never talks to
Jira.

Two layers, and the boundary between them is the whole design:

* **bronze** is the landing layer — one streaming table per entity, append-only,
  every payload the extractor ever wrote, kept whole in a `VARIANT` column. It
  makes no attempt to say what is *current*.
* **silver** is everything else. It decides what current means, and does so four
  different ways.

If you only read one thing: which of those **four patterns** an entity uses is
decided entirely by *how Jira tells us that something was deleted*. That single
question explains every other design choice here — including the fourth pattern,
which is what you get when the answer is "it never is".

> The silver layer also standardises custom fields and reshapes the issue family,
> which is a separate concern with its own document — [silver.md](silver.md).
> This one is about where the rows come from and what "current" means; that one
> is about what the columns are.

---

## 1. What the pipeline is and is not responsible for

| | Extractor (`jira_lakehouse.extract`) | Pipeline (`jira_lakehouse/pipelines/`) |
|---|---|---|
| Talks to Jira | yes | never |
| Holds a watermark | yes (`jira_sync_state`) | no |
| Knows about rate limits | yes | no |
| Decides what a delete means | yes (`audit.py`) | no |
| Owns table schemas | no | yes |
| Reruns are safe | yes (idempotent) | yes (deterministic from bronze) |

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
| `_key` | natural primary key of the published row |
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
                     │  bronze/00_landing.py — Auto Loader, text + parse_json
                     ▼
        bronze_<entity>              30 append-only streaming tables
        ┌──────────────────────┐     every payload ever landed, VARIANT
        │ _key _op _seq payload│     this is the replay buffer
        └──────────┬───────────┘
                   │
      ┌────────────┼──────────────┬─────────────────┬──────────────────┐
      │            │              │                 │                  │
      ▼            ▼              ▼                 ▼                  ▼
 silver/10_    silver/25_     silver/20_      silver/30_         silver/40_
 issue_tables  issue_children issue_facts     dimensions         audit
 AUTO CDC      latest         latest snapshot latest run         newest per
 SCD1 + SCD2   snapshot       + AUTO CDC           │             record id
      │        per parent     for worklogs         ▼                  │
      ▼             │               │        silver_projects          ▼
 silver_issue_      ▼               ▼          silver_boards    silver_audit_
   current      silver_issue_ silver_issue_    silver_status …      records
   (the spine)    comment       change         (22 dimensions)
   silver_issue_   watcher       link
     scd2          field_value   worklog

 silver/15_issue_scd2_changelog → silver_issue_scd2_changelog (MV, replayed)
```

`silver_issue_current` is the spine. Every other silver dataset that carries
issue-level information joins it, which is what gives cascade deletes for free,
and it is the first thing to look at when a downstream table is empty.

One arrow points back into the extractor, and it comes off **bronze**, not
silver: the audit sweep reads the landed issue payloads to turn the issue *key*
an `ISSUE_DELETE` record names into the numeric id everything is keyed on. It is
the one table whose *name* the extractor depends on — see §5.5.

Silver reads bronze, which creates the dependency edges — the engine refreshes
`bronze_issues` first, then `silver_issue_current`, then everything that joins
it. You get that ordering for free; there is no scheduling to write.

---

## 4. Layer 1 — `bronze_*` (`bronze/00_landing.py`)

One streaming table per entity, append-only, 30 of them, all with the identical
schema. This is the entire bronze layer: one file, one pattern, no projections
and no opinions.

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
SELECT payload:fields.summary::string                        FROM bronze_issues;
SELECT try_variant_get(payload, '$.fields.summary','string')  FROM bronze_issues;
```

### The other options, and why

| Option | Reason |
|---|---|
| `pathGlobFilter=*.jsonl.gz` | the writer stages files elsewhere and moves them in, so a partial file is never visible — this is the second line of defence |
| `includeExistingFiles=true` | a newly added entity picks up history already sitting in the Volume |
| `useIncrementalListing=auto` | directory listing rather than file notification; the writer makes few large files, and notification mode would need SNS/SQS wiring on AWS |
| `cluster_by=["_parent_key","_key"]` | the silver patterns group and join on exactly these |

### Expectations

```python
@dp.expect_or_drop("has_key", "_key IS NOT NULL")
@dp.expect_or_drop("has_sequence", "_seq IS NOT NULL")
```

These should never fire. They are not validating Jira — they are validating
`landing.py`. A non-zero drop count in the event log means the envelope is
malformed, which is a bug in our own writer, not bad source data. Treat it as a
P1, not as noise to tune away.

### Why bronze holds history rather than current state

Three things depend on it:

1. **Replay.** Change a projection, full-refresh the silver table, and it
   rebuilds from bronze with zero Jira calls.
2. **Delete audit.** Tombstones are removed from `silver_issue_current` but live
   forever in `bronze_issues` — the record that our side of a deletion happened.
   Pair it with `silver_audit_records WHERE is_issue_delete` for Jira's side: who
   deleted it, when, and from which address.
3. **Retroactive history.** `silver_issue_scd2` reconstructs state history from
   payloads that were landed long before anybody asked for a history table. A
   bronze layer that had been maintaining "current" instead could not have.

---

## 5. Layer 2 — the four patterns

Silver decides what current means, and the rules live in one importable module,
`jira_lakehouse/silver/sources.py`, rather than in the pipeline files. They used
to be copied per module and they drifted — two history tables carried the same
twelve lines of deletion logic with a comment on one explaining that it had to
stay byte for byte identical to the other.

### The decision rule

> **How does Jira tell us this thing was deleted?**
>
> - *It has a delete feed, or we synthesise tombstones* → **Pattern A: AUTO CDC**
> - *We re-fetch the parent's whole collection each time* → **Pattern B: latest snapshot per parent**
> - *We re-read the entire entity every run* → **Pattern C: latest run**
> - *It is never deleted at all* → **Pattern D: newest row per key**

Everything else follows.

### Pattern A — AUTO CDC SCD1 (`silver_issue_current`, `silver_issue_worklog_scd`)

```python
dp.create_streaming_table(name=ISSUE_CURRENT, cluster_by=["project_key", "issue_id"])

dp.create_auto_cdc_flow(
    target=ISSUE_CURRENT,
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

Four consequences worth internalising:

- **Out-of-order arrival is fine.** The outcome is "highest sequence wins", so
  replaying the whole bronze history in any order converges to the same state.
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

The source view standardises before the merge, so one set of column definitions
serves all three issue tables. A tombstone therefore arrives with every business
column NULL and `_op` set, which is exactly what `apply_as_deletes` wants.

That has one consequence for the expectations, which sit on the view: an
unguarded `issue_key IS NOT NULL` there would report a violation for every
correctly applied delete. They are written `_op = 'D' OR issue_key IS NOT NULL`,
which exempts tombstones and makes the assertion the more useful one — *every
payload Jira sent us resolves an issue*, checked on arrival.
`tests/test_table_naming.py` pins the guard, because an expectation that fires on
every delete gets deleted rather than fixed.

> **The price of Pattern A on a standardised table.** A change to
> `conf/<env>.yml` needs a **full refresh of both issue tables**. A new canonical
> column arrives NULL on every row already merged; only rows streaming through
> afterwards get it filled in. The rest of silver is materialized views, where the
> same change is picked up on the next update for free.
>
> On `silver_issue_scd2` it is worse than a NULL column, because the mapping feeds
> `state_hash` and `state_hash` decides where one version ends and the next
> begins: a stale mapping there makes the **row set** wrong. Same for any edit to
> `issue_scd2.tracked_columns`. See Pattern A′ below.

### Pattern A′ — AUTO CDC SCD2 (`silver_issue_scd2`)

```python
dp.create_auto_cdc_flow(
    target=ISSUE_SCD2_STATES,
    source="issue_states",              # the same stream, plus state_hash
    keys=["issue_id"],
    sequence_by=SEQUENCE,               # struct(business time, _seq, _row_seq)
    apply_as_deletes=expr("_op = 'D'"), # closes the interval, keeps the history
    except_column_list=["_op"],
    stored_as_scd_type=2,
    track_history_column_list=["state_hash"],
)
```

The same pattern with the type changed and two additions, both load-bearing.

**`track_history_column_list=["state_hash"]`** is how `issue_scd2.tracked_columns`
survives the move. The digest already means "a distinct state", so tracking
history on it alone opens a version exactly when a tracked column moves. A payload
that changes only untracked columns updates the open row **in place** — which is
also why an untracked column on a *closed* interval shows its value as the state
ended rather than as it began.

**`sequence_by` is a struct** because it does two jobs at once: it orders the merge
*and* becomes `__START_AT` / `__END_AT`. Landing order has to win the ordering —
Jira's search index is eventually consistent, so a payload's own `updated` cannot
say which of two we saw last — but landing order dates an interval in
extractor-run coordinates, which answers no point-in-time question. So the struct
carries `coalesce(updated_at, _extracted_at)` first and `(_seq, _row_seq)` behind
it as the tiebreak.

That makes `__START_AT` a struct, which is why the flow's target
(`silver_issue_scd2_states`) is internal and `silver_issue_scd2` is a projection
over it unwrapping `__START_AT.at` into `valid_from_at`. The projection is
row-local — no window, no join — which is the whole reason the windowed columns
`version_number`, `is_deleted`, `is_extrapolated_start` and `state_observed_at`
were dropped rather than rebuilt there. [silver.md §4](silver.md) says what to use
instead of each.

### Pattern B — latest snapshot per parent (the per-issue children)

```python
children = (
    spark.read.table(bronze_table)
    .selectExpr("*", "max(_seq) OVER (PARTITION BY _parent_key) AS _latest_seq")
    .where("_seq = _latest_seq")            # newest snapshot
)
live = spark.read.table(ISSUE_CURRENT).selectExpr("issue_id AS _parent_key")
return children.join(live, ["_parent_key"], "leftsemi")   # cascade delete
```

Used for `silver_issue_comment`, `silver_issue_watcher`,
`silver_issue_field_value`, and — with the cascade argument set to `None`, for
reasons below — the changelog and the links.

The trick: every time the extractor touches an issue it re-lands that issue's
**entire** child collection, stamped with the run's `_seq`. So "the current state
of issue X's comments" is exactly "the rows carrying the highest `_seq` we hold for
issue X". A comment deleted in Jira is simply absent from the newest snapshot, so
it is absent from the table. **No delete feed, no extra API calls, no
reconciliation.**

Two joins, two jobs:

- the **`max(_seq)` filter** collapses history to the current snapshot → handles
  child deletes;
- the **`leftsemi` against `silver_issue_current`** drops children of issues that
  no longer exist → handles cascade deletes.

The second one is why a deleted issue takes its comments, watchers and field
values with it, with no cleanup job anywhere.

Note the rank is on `_seq` alone, not on `(_seq, _row_seq)`. A child collection
lands as many rows inside one run, so `_row_seq` differs across the rows we want
to *keep* — ranking on the pair would return one comment per issue instead of all
of them.

#### Two callers pass `None` for the cascade, and one of them is load-bearing

`silver_issue_change` and `silver_issue_link` pass `None` because they then
`inner`-join the issue spine themselves, which restricts to live issues anyway;
cascading first would be the same semi-join done twice.

`silver_issue_scd2_changelog` passes `None` for a different and much more
important reason: **it is about deleted issues too.** A deleted issue is not in
`silver_issue_current`, so a cascade would drop its every changelog item, the
replay would fall back to the anchor payload alone, and the table would show one
version per deleted issue claiming it looked that way from creation. Reading
uncascaded is what makes its delete semantics identical to `silver_issue_scd2`'s:
the tombstone closes the last interval and sets `is_deleted`, and the history in
front of it survives.

### Pattern C — latest run (the 22 dimension views)

```python
rows = spark.read.table(bronze_table)
return rows.join(rows.selectExpr("max(_seq) AS _seq"), ["_seq"], "inner")   # whole-table max
```

Reference entities are re-read in full every run, so "current" means "the newest
run's rows". A project, component, sprint or group that stops coming back is
absent from the newest snapshot — deletes handled, again for free.

A whole-table maximum, not a per-key one, and the difference is the point: per key
would keep the last row of an entity that has since been deleted, because its
newest row is still its newest row.

#### One projection per entity

`REFERENCE` in `jira_lakehouse/silver/reference.py` is a dict of entity → column
list. Each entity names the fields that endpoint actually returns: `projects` gets
`project_type_key` and `is_archived`, `issue_fields` gets `field_type` and
`custom_field_number`, `application_roles` gets the licence seat counts.

It lives in the wheel rather than beside the pipeline sources so it can be
unit-tested without a Spark — `tests/test_reference_projection.py` is a plain
import.

`payload` is still on every dimension and is still the answer for anything not
projected:

```sql
SELECT project_key, payload:insight.totalIssueCount::bigint FROM silver_projects;
```

There used to be *one* generic list for all 22 tables — `id`, `name`,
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
`tests/test_reference_projection.py` enforces both directions: a projection may
only read a stamp its `FullSpec` actually writes, and a stamp the extractor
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

Two conventions in the lists:

- **Ids stay STRING.** The issue tables carry `project_id`, `status_id` and the
  rest as strings, and seven of the 22 reference keys are not numbers at all, so
  a uniform BIGINT rule is impossible and a partial one puts a cast on every join.
  It is only the *keys* that are left alone. Cast in gold, once, where the fact
  tables can be cast to match.
- **The grain is what Jira returned** — in particular the `sprints` projection is
  one row per *(sprint, board)*. See below.

#### `sprints` is landed one row per *(sprint, board)*, and the view fixes it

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
are not identical — each carries its own `_boardId` stamp — so `bronze_sprints`
holds *N* rows for that sprint, differing only in `board_id`.

`silver_sprints` is therefore the one dimension that is **not** a straight
projection: it collapses to one row per sprint, keeps every board that surfaced
it in a `board_ids` array, and counts them in `board_count`. Nothing is lost, and
a join on `sprint_id` does not fan out.

It prefers the row from the board the sprint was created on (`origin_board_id`)
and falls back to any other board rather than filtering. `WHERE board_id =
origin_board_id` reads cleaner but silently drops every sprint whose origin board
has been deleted or is invisible to the ingestion token — exactly the sprints you
are least likely to notice missing.

To see the underlying spread:

```sql
SELECT sprint_id, sprint_name, board_count, board_ids
FROM   silver_sprints
WHERE  board_count > 1;
```

An empty result means your boards do not overlap — but re-check it after anyone
copies a board.

### `silver_issue_worklog`: A and B together

Worklogs are the one entity that needs both. Jira reports worklog deletions
(`/worklog/deleted`) but does *not* report the worklogs destroyed when an issue is
deleted. So:

```
bronze_issue_worklogs → AUTO CDC SCD1 → silver_issue_worklog_scd → ⋈ spine → silver_issue_worklog
                        (real deletes)                              (cascade deletes)
```

`silver_issue_worklog_scd` is internal plumbing — it exists because a Lakeflow
AUTO CDC target has to be a real streaming table. Query `silver_issue_worklog`,
which carries the issue's dimensions as well.

### Pattern D — newest row per key (`silver_audit_records`)

```python
return (
    spark.read.table(bronze_audit_records)
    .selectExpr("*", "row_number() OVER (PARTITION BY _key "
                     "ORDER BY _seq DESC, _row_seq DESC) AS _rn")
    .where("_rn = 1")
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
| A — AUTO CDC SCD1 | `silver_issue_current` | tombstones from `ISSUE_DELETE` audit records |
| A′ — AUTO CDC SCD2 | `silver_issue_scd2` (via `silver_issue_scd2_states`) | the same tombstones, closing the interval instead of removing the row |
| A + B | `silver_issue_worklog` | `/worklog/deleted` + cascade |
| B — snapshot per parent | `silver_issue_comment`, `silver_issue_watcher`, `silver_issue_field_value`, `silver_issue_change`, `silver_issue_link` | absence from newest parent snapshot + cascade |
| C — latest run | the 22 dimension views | absence from newest full refresh |
| D — newest per key | `silver_audit_records` | none; the records are immutable |

`silver_issue_scd2_changelog` is not in this table. It is the one history table
still built as a materialized view, reading bronze's whole history on purpose and
getting its deletes from `sources.deletion_state` rather than from a flow. See
[silver.md §4](silver.md).

---

## 5.5 Renaming tables

Every table the pipeline defines is named `{prefix}_<entity>_{suffix}` by the
same rule, from **two independent pairs** of bundle variables:

| Layer | Variables | Defaults | Covers |
|---|---|---|---|
| Bronze | `bronze_table_prefix` / `bronze_table_suffix` | `bronze` / `` | the 30 landing streaming tables |
| Silver | `silver_table_prefix` / `silver_table_suffix` | `silver` / `` | the 14 facts (including internal `issue_worklog_scd` and `issue_scd2_states`) and the 22 dimension views |

Empty parts drop out with their separator. **There is no hardcoded `bronze_` or
`silver_` anywhere** — the landing tables are called `bronze_issues` purely
because their prefix defaults to `bronze`, and changing it changes the whole name:

| bronze | silver | Result |
|---|---|---|
| `bronze` / `` | `silver` / `` — the defaults | `bronze_issues`, `bronze_projects`, `silver_issue_current`, `silver_projects` |
| `landing` / `` | `silver` / `` | `landing_issues`, `landing_projects`, `silver_projects` |
| `` / `` | `silver` / `` | `issues`, `projects`, `silver_projects` |
| `landing` / `hist` | `slv` / `v3` | `landing_issues_hist`, `slv_issue_current_v3` |

> **Colliding pairs are refused.** Both layers live in one schema and share 23
> entity names: the silver dimension views reuse all 22 reference names verbatim,
> and both layers carry an `audit_records`. If the two pairs normalise to the
> *same* prefix and suffix, every shared entity produces two datasets with one
> name. Clearing **both** prefixes, or setting them to the same value, are the two
> ways to reach that by accident — clearing just one is fine, because the other
> layer is still carrying a prefix that tells them apart.
> `naming.assert_distinct` raises at graph-build time naming the setting, rather
> than letting the pipeline fail later on a duplicate dataset.

### Why two pairs and not one

Because the renames cost wildly different amounts, and you almost always want
only the cheap one.

**Silver is cheap.** Materialized views that rebuild from the landing layer with
no Jira calls. The three AUTO CDC targets are streaming tables and will re-merge
bronze's history from the beginning, which is work but not *new* work.

**Bronze is not.** These are streaming tables reading a Volume. A rename **drops
the old table and creates a new one with a fresh Auto Loader checkpoint**, so it
re-reads every file in the Volume — and the `AUTO CDC` flows that consume the
issues and worklog tables by stream reset with it. It is correct, and it assumes
the Volume is still the full archive rather than something that has been pruned
(§7). One shared knob would have made "namespace the tables people query" quietly
drag all of that along behind it.

Two things stay out of both pairs:

- **The temporary views** `issue_changes` and `worklog_changes` are not tables in
  the schema, so there is nothing to rename — and they stay the `source` of their
  `AUTO CDC` flows while the `target` follows.
- **`jira_sync_state`** belongs to the extractor, not the pipeline. Renaming it
  would orphan every watermark.

### The one place a rename leaves the pipeline

The audit sweep in `extract/audit.py` reads `bronze_issues`. An `ISSUE_DELETE`
audit record names the issue by **key**, and everything here is keyed on the
numeric **id**, so that table is where the two are joined up. It is a job task,
not a pipeline flow, so it cannot see `jira.bronze_table_prefix`; it takes
`--bronze-table-prefix` / `--bronze-table-suffix` instead, and
`resources/jira_lakehouse.job.yml` feeds both from the **same bundle variables**
the pipeline uses:

```yaml
- --bronze-table-prefix=${var.bronze_table_prefix}
- --bronze-table-suffix=${var.bronze_table_suffix}
```

So on a bundle deploy the two cannot drift. A hand-rolled job definition can
still get it wrong, and it would be a silent failure — every delete becoming an
unresolvable key, logged one line at a time, while the run reports success.

What the sweep does about a table it cannot read depends on *why*, and the two
cases are genuinely different:

- **The table does not exist.** Expected, and not a misconfiguration at all on a
  first deployment or after a `bronze_table_prefix`/`_suffix` rename: this table
  is created by the pipeline, and the pipeline is the `publish` task, which runs
  *after* `extract`. Failing here would skip the very update that creates it, and
  since `publish` depends on `extract`, every later run would fail in the same
  place — the job could not heal itself. So the deletes are **deferred**: counted
  in the run's `deferred` stat, the audit watermark is held behind them, the sweep
  stops, and the same window is read again next run. Nothing is guessed and
  nothing is dropped.
- **The table exists and the read failed anyway.** Nothing a later run will fix,
  so `BronzeIssuesUnreadable` is raised and the run fails.

```
audit: main.bronze.xx_bronze_issues does not exist yet, so no ISSUE_DELETE in this
run can be resolved to an issue id … run the pipeline once and the next run
resolves them … Deletes are deferred, not dropped: the audit watermark stays where
it is until they can be looked up.
```

The deferral is safe indefinitely on paper and not in practice — audit retention
is 1, 3 or 6 months, and records that expire before the sweep reads them are gone.
A `deferred` count that is still climbing a day later means `publish` is not
running, and that is the thing to alert on.

Bronze rather than silver, deliberately: the extractor's one Spark read then
depends only on the layer it feeds itself, not on the custom-field mapping or on
any silver dataset being healthy. Bronze is append-only, so the sweep applies
newest-payload-wins to it (`_BY_KEY_COLUMNS` in `audit.py`) — the same rule
`silver_issue_current` is merged with, so a key renamed by a project move resolves
to the name it has now, and a tombstoned issue is not offered at all.

> **This is a migration, not a setting.** Changing any of the four renames a whole
> layer at once, and §8 applies: the pipeline **drops tables it no longer
> defines**, so the old names disappear from the schema on the next update along
> with their data, and anything pointing at them breaks. Schedule it, don't flip
> it.

### The failure mode this can cause

The table *definitions* are not the hard part. The **reads between them** are:
every silver dataset reads a bronze table, the children semi-join
`silver_issue_current` for cascade deletes, and silver reads *itself* in a dozen
places — every fact joins the spine, `silver_issue_change` joins
`silver_field_mapping` to resolve field names, and the changelog replay joins
`silver_status` and `silver_issue_types`. A rename that lands on the definitions
but not on those reads builds perfectly cleanly and returns **empty tables** — a
join against a name that no longer exists.

Two more ways to get it wrong: reaching for the *silver* namer to build a bronze
name (`silver_issues` when the table is `landing_issues_hist`), and hardcoding
`f"bronze_{entity}"` in a read so it ignores the prefix entirely.

So every module takes its names from one place, and says which layer it means:

```python
from jira_lakehouse.naming import bronze_namer, silver_namer

bronze_name = bronze_namer(spark)   # jira.bronze_table_{prefix,suffix}
silver_name = silver_namer(spark)   # jira.silver_table_{prefix,suffix}

BRONZE_ISSUES = bronze_name("issues")           # -> landing_issues_hist
CURRENT       = silver_name("issue_current")    # -> slv_issue_current_v3
```

`tests/test_table_naming.py` executes every transformation module against a
stubbed `spark`, *calls every flow body* (module-level execution alone never
reaches the reads), and across a table of configurations asserts that each knob
moves only its own layer, that the defaults still produce today's names, that
colliding namespaces are refused, and that **no read points at a table nobody
defines**. That last check is the one that matters — it catches all of the failure
modes above, across all 65 datasets.

---

## 6. Worked example: one comment, end to end

Someone edits comment `555` on issue `10042` at 09:15.

1. **10:17** the extractor's window covers 09:15, so issue `10042` comes back from
   `/search/jql`. Its `comment` node is re-read whole.
2. It lands `{_entity: issue_comments, _key: "555", _parent_key: "10042", _seq: 1785…, _payload: {...}}`
   into `/Volumes/.../issue_comments/`, alongside every other comment on that issue.
3. **Auto Loader** picks up the file, `parse_json` makes `payload` a VARIANT, and a
   row is appended to `bronze_issue_comments`. The previous version of comment
   `555` is still there, with a lower `_seq`.
4. **The MV** computes `max(_seq)` for `_parent_key = "10042"`, which is now this
   run, and keeps only rows from it. The old version drops out.
5. The `leftsemi` confirms `10042` is still in `silver_issue_current`.
6. `silver_issue_comment` shows the new body.

Now suppose someone **deletes** comment `554` instead. Nothing signals that. But
step 2 re-lands the collection *without* `554`, so at step 4 it is not in the
newest snapshot and vanishes from the published table. The deletion propagated
with zero API support.

And if the **issue** is deleted: the next run's audit sweep reads an
`ISSUE_DELETE` record naming `ABC-7`, resolves that key to `10042` against
`bronze_issues`, and writes `{_entity: issues, _key: "10042", _op: "D"}` — after
the issue extraction in the same run, so nothing can outrank it. AUTO CDC removes
it from `silver_issue_current`, and at step 5 every one of its children fails the
semi-join.

---

## 7. Refresh semantics — read this before clicking anything

| Action | What happens | Jira calls |
|---|---|---|
| **Validate** | builds the graph, moves no data | none |
| **Update** (normal run) | Auto Loader reads new files; MVs recompute or update incrementally | none |
| **Full refresh** on a `bronze_*` table | resets the Auto Loader checkpoint, re-reads **every file in the Volume** | none |
| **Full refresh** on a `silver_*` table | truncates and rebuilds from `bronze_*` | none |
| **Full refresh all** | both of the above | none |

**No pipeline action ever calls Jira.** That is the point of the landing zone —
you can rebuild the entire silver layer from files, at any time, without touching
the source or your rate-limit budget. Change a projection, full-refresh, done.

A full refresh of `silver_issue_current` replays every `U` and `D` in
`bronze_issues` in sequence order and converges to the identical final state,
tombstones included. It is also one of the two you have to remember: it is a
streaming target, so a **custom-field mapping change is not picked up without it**
(§5, Pattern A).

`silver_issue_scd2_states` is the other, and it is the one that bites. Full
refresh replays the same rows through the SCD2 flow and converges the same way —
but a mapping change moves `state_hash`, which is what decides where one version
ends and the next begins, so skipping the refresh leaves the **row set** wrong
rather than one column NULL. Editing `issue_scd2.tracked_columns` does the same.
Refresh the states table, not the projection over it: `silver_issue_scd2` is a
materialized view and follows on the next update by itself.

### The pruning trap

Because full refresh rebuilds from `bronze_*`, **the bronze tables are
load-bearing, not just archival.** Deleting rows from them by age is a data-loss
bug:

```sql
-- WRONG. An issue not touched in 30 days has no snapshot left,
-- so its comments disappear entirely on the next refresh.
DELETE FROM bronze_issue_comments WHERE _extracted_at < current_timestamp() - INTERVAL 30 DAYS;
```

If you must prune, delete **superseded snapshots**, never a time range:

```sql
-- Safe: keeps exactly the newest snapshot per issue.
DELETE FROM bronze_issue_field_values AS r
WHERE _seq < (SELECT max(_seq) FROM bronze_issue_field_values x
              WHERE x._parent_key = r._parent_key);
```

And note **which bronze tables you may prune at all**:

- Pattern B, C and D sources are read with `spark.read` (batch) → deletes are
  fine, with one exception below.
- `bronze_issues` and `bronze_issue_worklogs` are read with `spark.readStream` →
  deleting from them **breaks the stream** with a "detected a data update in the
  source table" failure. You would have to add
  `.option("skipChangeCommits", "true")` to the reader, and then you have
  permanently given up the ability to full-refresh `silver_issue_current`
  correctly. Don't prune these.
- `bronze_issues` is doubly off-limits: `silver_issue_scd2` reconstructs state
  history out of exactly the superseded snapshots that the "safe" prune above
  deletes. Pruning it does not lose current state; it silently truncates history.

The Volume files are the real archive; the bronze tables are the replay mechanism.
They are not the same thing.

---

## 8. The loop pattern, and its one sharp edge

`bronze/00_landing.py`, `silver/25_issue_children.py` and
`silver/30_dimensions.py` define tables in a `for` loop, driven by
`jira_lakehouse.specs`. That is why adding a reference entity is still one dict
entry: an entity with no `REFERENCE` projection yet falls back to a generic
`id`/`name`/`description` shape and says so in its table comment, so it is never
silently missing while you write the real column list.

The factory function is not stylistic:

```python
def define_bronze_table(entity: str) -> None:
    @dp.table(name=bronze_name(entity))
    def _landed(source_entity: str = entity):     # bound at definition time
        ...

for _entity in ALL_ENTITIES:
    define_bronze_table(_entity)
```

Decorating inside a bare loop closes over the loop variable, so every table ends up
reading whichever entity happened to be last. The factory plus the default-argument
binding gives each closure its own value. This is a documented LDP footgun and it
fails silently — 30 tables, all containing the same data.

> **The sharp edge:** the pipeline drops tables it no longer defines. Remove an
> entity from `ALL_ENTITIES` and its bronze table disappears from the schema on
> the next update, along with its data — *and* its silver dimension view. Retire
> tables deliberately, and check what in silver reads them first.

---

## 9. Timestamps

Jira returns `2026-07-30T09:15:22.123+0800` — an offset-local string, not UTC and
not `Z`. Every timestamp column goes through:

```python
JIRA_TS = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"
to_timestamp(try_variant_get(payload, '$.fields.updated', 'string'), JIRA_TS)
```

The `Z` pattern consumes `+0800` and produces a true instant. Cast naively and
every timestamp is silently wrong by the token owner's UTC offset — and because it
is *consistently* wrong, nothing looks broken.

The changelog is the exception: `/changelog/bulkfetch` dates a history with epoch
**milliseconds**, so `changed_at` goes through `variant.ts_epoch_or_iso` instead,
which handles both. Parsed the wrong way it is NULL on every row, and a NULL
`changed_at` reads as a transition with no date rather than as a parse failure —
`tests/test_child_projection.py` pins it for that reason.

The pipeline also pins `spark.sql.session.timeZone = UTC` (in
`resources/jira_lakehouse.pipeline.yml`) so nobody has to wonder what a timestamp
is expressed in. The original string is always still in `payload`.

---

## 10. Debugging

| Symptom | Likely cause | First check |
|---|---|---|
| Table empty, extractor green | files not landing where the pipeline looks | `LIST '/Volumes/<cat>/bronze/jira_raw/issues/'` |
| A column is all null | wrong VARIANT path | run the `try_variant_get` against `bronze_*` in a SQL editor |
| A *canonical* column is all null | the mapping, not the pipeline | `silver_field_mapping_error` — see [silver.md §10](silver.md) |
| A new canonical column is null on old rows only | `silver_issue_current` is an AUTO CDC target | full-refresh it (§5, Pattern A) |
| SCD2 version boundaries look wrong after a mapping edit | `state_hash` moved but `silver_issue_scd2_states` was not refreshed | full-refresh the states table (§7) |
| Rows dropped by expectations | malformed envelope — our bug | event log `data_quality`, then `landing.py` |
| Child table missing rows for one issue | that issue is not in `silver_issue_current` | the semi-join is doing its job; is it tombstoned? |
| Child rows are stale | a newer snapshot exists but the MV has not refreshed | `SELECT max(_seq) FROM bronze_… WHERE _parent_key = …` vs the published row |
| Everything stale after a deploy | pipeline failed on graph build | **Validate**, not Start |
| MV refresh very slow | full recompute over a large bronze table | `docs/scaling.md` |

Work from bronze outward. `bronze_*` holds the truth about what the extractor
actually produced, and 90% of pipeline bugs are a VARIANT path typo that a
30-second query against `bronze_issues` will settle:

```sql
SELECT _key,
       try_variant_get(payload, '$.fields.customfield_10020', 'double') AS story_points
FROM   bronze_issues
WHERE  _seq = (SELECT max(_seq) FROM bronze_issues)
LIMIT  20;
```

---

## 11. Changing things

**Add a system column to the issue tables** — one entry in `SYSTEM_COLUMNS` in
`jira_lakehouse/silver/schema.py`, plus a line in one of the changelog provenance
tuples so the module knows whether Jira keeps history for it (it raises at import
if you forget). Deploy, then full-refresh the three issue tables. They rebuild
from `bronze_issues`; no Jira calls.

**Add a custom field** — one entry in all three `conf/*.yml`, then
`python tests/test_fieldmap.py`. See [silver.md](silver.md).

**Add a reference table** — one `FullSpec` in `specs.py`. `00_landing.py` and
`30_dimensions.py` both iterate the registry, so the bronze streaming table and
the silver dimension appear on the next deploy. Give it real columns with a
`REFERENCE` entry in `jira_lakehouse/silver/reference.py`.

**Add a per-issue child** — emit it in `extract/incremental.py`'s `_emit_issue`,
add the entity to `specs.INCREMENTAL_ENTITIES`, then add a `CHILDREN` entry in
`silver/25_issue_children.py`. It inherits snapshot child deletes and cascade
deletes automatically.

**Get SCD2 history on issues** — it is already there twice, each with its own
configurable tracked-column set ([silver.md §4](silver.md)). `silver_issue_scd2`
is built from `bronze_issues`, so history is reconstructed retroactively for
everything already landed — a nice property of keeping bronze append-only — but
only at the granularity the extractor ran at. `silver_issue_scd2_changelog`
replays `bronze_issue_changelog` into the same shape and does not have that gap,
at the cost of publishing only the columns Jira keeps history for.
`silver_issue_current` stays SCD1 deliberately: it is what every child table
semi-joins for cascade deletes, and that does not want a table with two rows per
key.

**Change a child's delete semantics** — that is a pattern change, not a column
change. Re-read §5 first; the pattern encodes an assumption about how the
extractor fetches that entity, and changing one without the other breaks deletes
quietly.
