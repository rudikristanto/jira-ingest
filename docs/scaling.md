# Scaling notes

Sized for the mid-size case: roughly 100k–1M issues, hourly refresh. Here is what
to change, and in what order, as you move away from that.

## Where the time goes

An hourly run costs, approximately:

| Work | Requests |
|---|---|
| Changed issues (`/search/jql`, 100 per page, `*all` fields) | `changed / 100` |
| Watchers (only issues with `watchCount > 0`) | **1 per such issue** |
| Audit log (`/auditing/record`, one window, bisected if it fills) | `1 +` a split per busy window |
| Reference data (22 entities, fan-out over projects/boards/groups) | `~50 + 3×projects + 2×boards + groups` |

The reference block is a fixed cost paid every hour, and on a quiet site it is
most of the run.

## First things to tune

**1. Stop refreshing reference data hourly.** It is the biggest fixed cost and it
changes daily at most. Add `--full-refresh-reference=false` to the hourly job's
parameters and create a third job that runs `jira-extract` with
`--full-refresh-reference=true` once a day. (`extract/incremental.py` and
`extract/full.py` are already independent.)

**2. Drop watchers.** One request per watched issue is the worst ratio in the whole
extractor and watchers are rarely analysed. Remove `issue_watcher` from
`silver/20_issue_children.py`, `issue_watchers` from `specs.INCREMENTAL_ENTITIES`,
and the `_emit_watchers(...)` call in `extract/incremental.py`'s `_emit_issue`.

**3. Trim the fields you request.** `*all` is convenient and expensive. If you know
which custom fields matter, replace `ISSUE_FIELDS` with an explicit list — payload
size drops a lot and so does the per-request cost.

**4. Raise `requests_per_second` carefully.** Default 8 is conservative. Burst
limits are per tenant *and shared with every other integration on your site*, so
going up is a negotiation with your Jira admin, not just a config change. Watch for
`RateLimit-Reason: jira-burst-based` in the task logs.

## The first backfill

The first run is the only one that looks nothing like steady state, and it is
designed to **not** finish in one go.

### How it works

The extractor plans the span from its start date to now as a series of
`backfill_chunk_days` windows (30 by default) and **check-points the watermark
after each one**. A run works through every window it planned — there is no
wall-clock budget that stops it early — so on a small site the whole backfill may
finish in one go. On a large one the job's `timeout_seconds` will cut it short
instead, and the next scheduled run resumes from the last completed window. A
three-year history is ~37 windows; at an hour apart, a backfill that gets through
five windows per run completes overnight without anyone touching it.

That is the whole reason the watermark advances per window rather than per run.
Check-pointing only at the end would mean a run killed by `timeout_seconds` loses
everything it did, and a large instance would restart from the beginning forever.

The check-point is ordered behind a flush of the landing writer, so it can only
ever claim rows already written to the Volume. That ordering is what makes being
killed safe rather than merely survivable — without it the watermark would move
past issues still sitting in an in-memory buffer.

### Where it starts

With `initial_load_from` empty, the first run asks Jira for its single oldest
issue (`ORDER BY created ASC`, `fields: ["created"]`, one row) and anchors the
backfill a day before that. Nothing can be updated before it was created, so this
is a sound lower bound — and it matters: anchoring at the hard floor of 1990
would plan ~440 mostly-empty windows for a site created in 2023, versus ~38 real
ones. The probe happens once, only when the watermark is NULL.

Set `initial_load_from` when you want *less* than all history:

```yaml
variables:
  initial_load_from:
    default: "2023-01-01"
```

It is a floor, not a slice — the window still runs to now. It only takes effect
when there is no watermark yet, so changing it later does nothing until you clear
the state row.

### Watching it

```sql
SELECT entity, watermark_utc, rows_landed, notes
FROM   main.bronze.jira_sync_state WHERE entity = 'issues';
```

`notes` carries `window=<from>..<to> (7/37)`. If `watermark_utc` climbs every run,
it is converging; work out the ETA from the step size.

### Tuning it

| Symptom | Change |
|---|---|
| Backfill too slow | raise the job's `timeout_seconds` so each run covers more windows, raise `backfill_chunk_days` |
| Run killed mid-window | expected on a large backfill — the completed windows are check-pointed. Only act if it happens on the *same* window every run |
| One window too big to finish | lower `backfill_chunk_days` to 7 or 1 for dense periods |
| Sustained 429s during backfill | lower `requests_per_second` to 4; a multi-hour scan at a high steady rate is what burst limits exist to stop |

Windows are wall-clock, not row-count, so a busy recent month and a quiet 2019
month are the same size. Recent windows are the slow ones.

### Re-running a backfill

```sql
DELETE FROM main.bronze.jira_sync_state WHERE entity = 'issues';
```

Then run the job. Origin discovery kicks in again. Nothing is lost — the raw
tables and the Volume still hold everything, and re-landed rows upsert on the
same keys.

## When the child materialized views get expensive

`silver_issue_link` and `silver_issue_watcher` are materialized views defined as
"latest snapshot per issue", which can mean a recompute over the whole `bronze_*`
history on refresh. Neither grows fast on its own — links are sparse and watchers
are only fetched where the count is non-zero — but the *scan* is over every
snapshot ever landed, so it grows with ingestion history.

Two options, in increasing order of effort:

**a. Prune superseded snapshots — carefully.** The snapshot logic only needs the
*newest* `_seq` per issue, so older raw rows are replay insurance rather than
correctness. But prune by supersession, never by age:

```sql
-- Safe: keeps exactly the newest snapshot per issue.
DELETE FROM main.bronze.bronze_issue_links AS r
WHERE _seq < (SELECT max(_seq) FROM main.bronze.bronze_issue_links x
              WHERE x._parent_key = r._parent_key);
```

```sql
-- WRONG. An issue not touched in 30 days has no snapshot left, so its links
-- vanish entirely the next time the view is rebuilt.
DELETE FROM main.bronze.bronze_issue_links
WHERE _extracted_at < current_timestamp() - INTERVAL 30 DAYS;
```

The age-based form looks equivalent and is a data-loss bug: the silver child tables
are defined as "the newest snapshot per parent", so deleting a parent's only
snapshot deletes its children.

Also mind **which** bronze tables can be pruned at all. The child tables are read
in batch (`spark.read`), so deletes are fine. `bronze_issues` is read with
`spark.readStream` by both issue flows, and deleting from it breaks them outright —
see [pipeline.md §7](pipeline.md#7-refresh-semantics--read-this-before-clicking-anything).
It is doubly off-limits: a full refresh of `silver_issue_scd2_states` rebuilds
history out of exactly the superseded snapshots the "safe" prune above deletes, so
pruning it turns the next refresh into silent history loss rather than a loss of
current state. Don't prune it; the Volume files are the archive.

How far back that archive reaches is also what decides when a bounded mapping
rule can go. A `sources:` entry carrying an `effective_until` is load-bearing for
exactly as long as a replay can still reach a payload observed inside its window:
delete it sooner and the next full refresh reads today's field id out of
pre-migration payloads and blanks that stretch of history —
[silver.md §2.6](silver.md). Since nothing prunes `bronze_issues`, that date does
not arrive on its own: a silver refresh replays the table, not the Volume, so the
payloads stay reachable for as long as the table does and the rule stays
load-bearing with them. It is dead weight only once bronze itself has been
rebuilt off a Volume no longer holding a file from inside the window.

**b. Switch to streaming + AUTO CDC.** Trade correct child-delete detection for
incremental processing: a `create_streaming_table` + `create_auto_cdc_flow` keyed
on the child id, the same shape the two issue tables use. Deleted children then
linger until you clean them up, which for links is a real loss — unlinking two
issues would leave the link behind — so this is the option to reach for only when
the recompute genuinely hurts.

## When silver gets expensive

Both issue tables are incremental, so per-update compute is no longer the thing
to watch here — storage and full-refresh cost are.

**`silver_issue_current`** and **`silver_issue_scd2`** are both AUTO CDC targets
fed from the same `readStream` over `bronze_issues`. Standardisation is a two-pass
`selectExpr` over the payload with no join and no shuffle, applied to the rows
arriving in this update rather than to everything ever landed, and AUTO CDC merges
them on the key. Carrying `payload` through adds storage, not compute — and since
VARIANT is shredded columnar, a query that touches no payload path does not read
it.

What they cost is operational rather than per-update: both are streaming targets,
so a change to `conf/<env>.yml` needs a full refresh of each, and that full
refresh re-merges the whole of `bronze_issues`. Budget for it before editing the
mapping on a large site — and note that on the SCD2 table skipping it is a
correctness bug rather than a cosmetic one, because the mapping feeds
`state_hash`.

`silver_issue_scd2` is still the bigger of the two on disk: it keeps one `payload`
per distinct state, so it grows with ingestion history rather than with the issue
count, ending up about the size of a deduplicated `bronze_issues`. That is the
price of reconstructing a whole issue as it stood on a given date rather than only
the columns somebody thought to standardise. Three levers, in order:

1. **Narrow `issue_scd2.tracked_columns`.** With the default `"*"` an aggregate
   rollup like `aggregate_time_spent_seconds` ticking on a busy parent creates a
   version nobody wanted. Naming the ten columns you actually reason about cuts
   the rows and therefore the table. It now also widens the set of columns that
   show their *end-of-interval* value on a closed row, since an untracked change
   updates the open row in place — see [silver.md §4](silver.md). Changing it needs
   a full refresh of `silver_issue_scd2_states`.
2. **Accept the SCD1 table alone.** If nobody asks point-in-time questions,
   deleting the SCD2 flow and its projection from `10_issue_tables.py` removes the
   larger half of the layer outright. Nothing else in silver reads it.
3. **Prune `bronze_issues`.** Do not. It is read with `spark.readStream` by two
   flows, so deleting from it breaks both, per the section above.

Everything else in silver is small: the two child views are proportional to the
links and watchers you already pay for, and the 22 dimension views are thin
projections over tables that are themselves the newest run's rows.

## Beyond ~2M issues or sub-hourly freshness

At that point the honest answer is that polling stops being the right shape:

- **Webhooks** (`jira:issue_updated`, `jira:issue_deleted`) turn the incremental
  scan into an event stream, and would replace the audit-log sweep with a delete
  signal that arrives in seconds and carries the issue **id** rather than a key to
  look up. That was ruled out here for lack of an HTTPS receiver; if that changes,
  the landing-zone contract in `landing.py` is exactly what a Lambda would write,
  so the pipeline side needs no changes at all — a webhook receiver writing the
  same envelope drops straight in.
- **Parallelise by project.** Run the extractor per project group with separate
  watermark rows. `state.py` is already keyed by entity name, so
  `issues:PROJ-GROUP-A` works with no schema change. Mind the shared burst bucket:
  parallelism does not raise your rate limit, it just spends it faster.
- **Reconsider Lakeflow Connect.** If none of the reasons you avoided the managed
  connector still apply, it does the operational work for you — and the entity set
  here is a subset of what it lands, so nothing would be lost by the swap.
