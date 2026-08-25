# How `silver_issue_scd2` dates a version

Every interval this table publishes has width. That sentence is short and the
reason it is true is not, because the thing that used to break it is the same
pair of features that make the history trustworthy in the first place —
`effective_from` / `effective_until` in `conf/<env>.yml`, and the same two keys in
`restatement/<env>.yml`.

This page is the worked example. Read [silver.md §2.6](silver.md) first if you
have not met a time-scoped mapping rule, and [§4](silver.md) for what the table
is; the code is `SilverConfig.state_dated_at_sql` in
`src/jira_lakehouse/silver/schema.py`, and every timeline below is asserted in
`tests/test_scd2_intervals.py`.

---

## 1. The problem, in one issue

`silver_issue_scd2` publishes a validity interval in **business time** — Jira's
own `updated`, not our extraction clock — so that "what did this issue look like
on 15 August" is a question about the issue rather than about our schedule.

```
valid_from_at = coalesce(updated_at, _extracted_at)
```

That works for every version a *human* opens, because a human editing an issue
moves `updated`. It does not work for a version **we** open.

Consider `conf/dev.yml`, which ships the worked cutover. A Jira admin
consolidated mobile story points onto the site-wide field, so the file bounds the
old rule rather than deleting it — deleting it would read the new field id out of
payloads that never carried it and NULL the whole back-catalogue:

```yaml
canonical_fields:
  - name: story_points
    type: double
    sources:
      - projects: ["*"]
        field_id: customfield_11016
      - projects: ["IOS", "AND"]
        field_id: customfield_11230
        effective_until: "2026-08-20T00:00:00Z"
```

Now take `IOS-77`. A human last edited it on **12 July**. Nobody has touched it
since, so `updated` is 12 July and stays 12 July. Two payloads reach bronze:

| landed | rule in force | reads | `updated` |
|---|---|---|---|
| 20 Jul 02:00 | `customfield_11230` | `5.0` | 12 Jul 09:00 |
| 5 Sep 02:00 | `customfield_11016` | `8.0` | 12 Jul 09:00 |

The values differ, so the digest moves, so a version opens. And both payloads
carry the same business timestamp, so both versions are dated from the same
instant:

```
BEFORE
  5.0   [12 Jul 09:00 -> 12 Jul 09:00)     <- zero width
  8.0   [12 Jul 09:00 -> open        )
```

The `5.0` version was valid at no point in time. The `as of` predicate the whole
table exists for —

```sql
WHERE valid_from_at <= '2026-08-15' AND (valid_to_at > '2026-08-15' OR valid_to_at IS NULL)
```

— can never return it, for any date. It is invisible to every query anybody
writes and visible to everybody who counts versions, and nothing about the row
explains why it is there.

**The reason it happens is not a bug in the dating. It is that the payload which
crossed the boundary is a *re-observation*, not an edit.** Jira did not change on
5 September; our reading of Jira did. Business time has nothing to say about that
event, because no business event occurred.

---

## 2. The rule

A state is dated from business time **while business time falls inside the epoch
that produced it**, and from `_extracted_at` when it does not.

An *epoch* is a stretch between two configuration boundaries. Every
`effective_from` and every `effective_until` in either file contributes one
instant, scoped to the projects or issues the rule actually claims, and the
*floor* for a payload is the latest such instant at or before its
`_extracted_at`:

```sql
CASE WHEN coalesce(coalesce(updated_at, _extracted_at) >= floor, true)
     THEN coalesce(updated_at, _extracted_at)
     ELSE _extracted_at END
```

where `floor` is a `greatest()` over one folded literal per boundary. It is
row-local — no window, no join, no shuffle — so standardisation stays a
projection, which is the constraint the whole SCD2 shape is built around.

Applied to `IOS-77`: the 5 September payload sits in the epoch that opened on 20
August, its `updated` of 12 July is *before* that, so it dates from the run that
read it.

```
AFTER
  5.0   [12 Jul 09:00 ->  5 Sep 02:00)
  8.0   [ 5 Sep 02:00 -> open        )
```

Two properties make this work, and both are worth stating outright.

**The interval can no longer be empty at a boundary.** A payload in the epoch
*before* the boundary was observed before it, and Jira cannot report an `updated`
later than the instant we read it — so the closing version's start is strictly
below the boundary, and the version the crossing payload opens is dated at or
after it. Strictly greater, always.

**Business time comes straight back.** The floor is a comparison, not a
replacement. Add a real edit on 10 September:

```
  5.0   [12 Jul 09:00 ->  5 Sep 02:00)
  8.0   [ 5 Sep 02:00 -> 10 Sep 11:30)
 13.0   [10 Sep 11:30 -> open        )    <- Jira's `updated`, not the 14:00 we read it at
```

The moment the issue moves past the boundary the floor stops applying, and every
version after it is Jira's own stamp again.

### Why "when we saw it" and not "at the boundary"

`5 Sep` and not `20 Aug` — the day the file names — is a deliberate choice, and
it is the one place this design says something about what the table *is*.

```
"as of 15 Aug, what were IOS-77's story points?"

  dated at the boundary  ->  8.0     (we had not re-read the issue yet)
  dated when we saw it   ->  5.0     (what we would have answered on 15 Aug)
```

`silver_issue_scd2` is **observed** history. It already refuses to backdate
version 1 to `created_at` for exactly this reason: version 1 starts when we first
saw the issue, not when Jira made it. Dating a cutover version from the config
boundary would be filling in a value on a date we had not yet read it — the same
kind of claim, reintroduced.

The cost is real and worth knowing: after a cutover, dormant issues change value
in this table on the day each one was next extracted, not on one clean line. If
you want the clean line, a full **re-extract** (`extract/full.py`) gives every
issue a post-migration payload at once — a silver refresh cannot, because it
replays the same payloads.

### Which rows a boundary reaches

As narrowly as the rule that made it.

| a boundary from | is scoped by |
|---|---|
| `sources:` with `projects: ["IOS", "AND"]` | `project_key IN ('AND', 'IOS')` |
| `sources:` with `projects: ["*"]` | everything |
| a `restatements:` entry | the `issues:` and `projects:` it names |

An ADF issue is untouched by the mobile cutover and keeps pure business time
through it. A restatement naming `PROJ-1234` does not re-date `PROJ-999`.

Two narrowings are deliberate:

- **Only tracked columns count.** A boundary on a column outside
  `issue_scd2.tracked_columns` cannot open a version — the digest never reads
  that column — so counting it would re-date versions opened for unrelated
  reasons.
- **A restatement's `match:` guard is *not* part of the scope.** Whether a row
  matched depends on the value, and the value is what the boundary changes; a
  guard on either side of it would be answering a different question in each
  epoch. So an entry's window floors every row of the issues it names, which
  reaches slightly further than it strictly must and never reaches a row the
  entry could not have touched.

---

## 3. The same thing, for a correction

`restatement/<env>.yml` takes the same two keys over the same `_extracted_at`, so
it gets the same treatment. The interesting case is the one where the date is
wrong.

```yaml
restatements:
  - id: rst-1234-team-name
    column: assignee_display_name
    reason: "PROJ-1234 was created with the name misspelled."
    issues: ["10234"]
    match: "Platfrom"
    value: "Platform"
    effective_until: "2026-08-24T00:00:00Z"
```

The admin actually fixed Jira on the **25th**, one run later than the file says.
`PROJ-1234` was last edited on 1 July and is dormant, so `updated` never moves:

| landed | inside the window? | Jira says | published |
|---|---|---|---|
| 22 Aug 02:00 | yes | `Platfrom` | `Platform` (corrected) |
| 23 Aug 02:00 | yes | `Platfrom` | `Platform` (corrected) |
| 24 Aug 02:00 | **no** | `Platfrom` | `Platfrom` |
| 25 Aug 02:00 | no | `Platform` | `Platform` |

```
BEFORE
  Platform   [ 1 Jul 08:00 ->  1 Jul 08:00)    <- zero width
  Platfrom   [ 1 Jul 08:00 ->  1 Jul 08:00)    <- zero width
  Platform   [ 1 Jul 08:00 -> open        )

AFTER
  Platform   [ 1 Jul 08:00 -> 24 Aug 02:00)
  Platfrom   [24 Aug 02:00 -> 25 Aug 02:00)
  Platform   [25 Aug 02:00 -> open        )
```

This is the argument for dating the version rather than deleting it. A bound set
one run early now leaves **a visible day of `Platfrom` in the history** — a trace
somebody reviewing the correction can find, and an obvious prompt to move the
date. Two empty intervals left nothing to find.

### The healthy case is untouched

When the bound *does* match the day Jira was fixed, the corrected payloads and
the post-fix one produce the same `state_hash`,
`track_history_column_list=["state_hash"]` opens nothing at the boundary, and the
two intervals merge into one keeping the earliest `valid_from_at`:

```
  Platform   [ 1 Jul 08:00 -> open        )
```

That merge is the whole point of the restatement feature, and nothing here can
undo it: a merge never opens a version, so there is no `__START_AT` for a
boundary to re-date. Dating only ever touches versions that exist.

---

## 4. The case nothing row-local can see

Jira sometimes moves a tracked field without moving `updated` — a board tool, a
bulk script, one of the field types that does not bump the stamp.

```
ADF-88, updated = 3 Mar 09:00, and it stays 3 Mar 09:00.

  run at 10:00 -> status "In Progress"
  run at 11:00 -> status "Done"

  To Do         [ 1 Mar 09:00 ->  3 Mar 09:00)
  In Progress   [ 3 Mar 09:00 ->  3 Mar 09:00)    <- zero width
  Done          [ 3 Mar 09:00 -> open        )
```

No expression can date around this one. Seeing it takes two payloads and the flow
reads one at a time, so `silver_issue_scd2` **drops** it:

```sql
WHERE valid_to_at IS NULL OR valid_to_at <> valid_from_at
```

Dropping is safe precisely *because* the interval is empty. The version before an
empty one ends exactly where the version after it begins — both are the same
instant — so the timeline is as contiguous with it gone as with it there:

```
  To Do         [ 1 Mar 09:00 ->  3 Mar 09:00)
  Done          [ 3 Mar 09:00 -> open        )
```

Nothing observable is lost: no `as of` query could ever have returned the dropped
row. What *is* lost is a version count, and `bronze_issues` still holds both
payloads if you need to prove the field moved.

### What the filter does not touch

A **negative** interval is a different animal and still reaches the expectation.
It comes from the tombstone heal: a stale search hit landing behind a newer
payload closes a version with an `updated` from before it began.

```
  In Progress   [ 5 Mar 09:00 ->  2 Mar 14:00)    <- interval_is_ordered fires
  To Do         [ 2 Mar 14:00 -> open        )
```

The filter tests equality, not order, so this goes past it and into:

```python
@dp.expect("interval_is_ordered", "valid_to_at IS NULL OR valid_to_at > valid_from_at")
```

which is now strictly greater rather than `>=`, because the equal case is
removed upstream. A violation there means one thing rather than two: a payload
landed with an `updated` older than the state it replaces.

---

## 5. What changed, and what did not

| | |
|---|---|
| `silver_issue_scd2` publishes an empty interval | no longer possible |
| `valid_from_at` on a version a **human** opened | unchanged — Jira's `updated` |
| `valid_from_at` on a version a **boundary** opened | now the run that read it, was the stale `updated` |
| a restatement merging two versions | unchanged |
| the tombstone heal, and the overlap it can leave | unchanged |
| `silver_issue_current` | unchanged — SCD1 publishes no interval |
| an environment with no `effective_*` and no restatement | unchanged, **and identical**: `state_dated_at_sql` is the same string it always was, so the query plan does not move |
| `interval_is_ordered` | `>=` became `>` |

**It needs a full refresh**, like every other change that moves `state_hash` or
the interval — see [silver.md §9](silver.md). Only a replay re-dates versions
already merged.

### Checking it after a cutover

```sql
-- Should return nothing.
SELECT issue_id, valid_from_at, valid_to_at
FROM   main.bronze.silver_issue_scd2
WHERE  valid_to_at = valid_from_at;

-- What a boundary actually opened, and how wide. A run of versions all starting
-- on extraction-run timestamps is the cutover working; check they line up with
-- the runs after the boundary rather than with the boundary itself.
SELECT issue_id, valid_from_at, valid_to_at, story_points
FROM   main.bronze.silver_issue_scd2
WHERE  project_key IN ('IOS', 'AND')
  AND  valid_from_at >= '2026-08-20'
ORDER  BY valid_from_at
LIMIT  50;
```

And the one that catches a restatement whose date is a run out — the day of
uncorrected value the boundary now makes visible:

```sql
SELECT s.issue_id, s.valid_from_at, s.valid_to_at, s.assignee_display_name
FROM   main.bronze.silver_issue_scd2 s
WHERE  s.issue_id IN ('10234')
ORDER  BY s.valid_from_at;
```

If a short version sits between two identical ones, the bound in
`restatement/<env>.yml` is on the wrong side of the run that fixed it. Move the
date and full-refresh; the two versions either side will merge as they were
meant to.
