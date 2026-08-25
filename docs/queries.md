# Querying and monitoring

Two halves: how to get data out of the `VARIANT` columns, and the handful of
queries you actually want when something looks wrong.

> Part 1 applies to silver as much as to bronze. The silver layer resolves the
> custom field numbers into named columns — `story_points`, `sprint_ids`,
> `due_date` — so the common questions need no VARIANT paths; but it carries
> bronze's `payload` through unchanged, so everything below works against
> `silver_issue_current` too, and that is where you reach for the ADF
> `description`, the attachment list, or a custom field nobody has standardised
> yet. See [silver.md](silver.md).

---

## Part 1 — Querying `VARIANT`

Every table carries a `payload` column holding the verbatim Jira object. The
silver's typed columns are conveniences; `payload` is the source of truth.

**Colon path + cast.** `:` walks the document, `::` casts out of `VARIANT`:

```sql
SELECT issue_key,
       payload:fields.customfield_10014::string AS epic_link,
       payload:fields.customfield_10020::double AS story_points
FROM   main.bronze.silver_issue_current
WHERE  project_key = 'ABC';
```

**Find the custom field id first.** Nobody remembers `customfield_10014`:

```sql
SELECT field_id, field_name, field_type, is_custom
FROM   main.bronze.silver_issue_fields
WHERE  lower(field_name) LIKE '%story point%';
```

**And which id was in force when.** A canonical column need not have one id
behind it: a Jira field migration bounds the old rule rather than deleting it, so
payloads landed before the cutover keep resolving through the field they actually
carry. `silver_field_mapping` has a row per window, which is the whole timeline:

```sql
SELECT project_key, field_id, effective_from, effective_until, is_current_rule
FROM   main.bronze.silver_field_mapping
WHERE  canonical_name = 'story_points'
ORDER  BY project_key, effective_from NULLS FIRST;
```

Add `AND is_current_rule` for the single row that describes what Jira holds now —
without it, a project whose field migrated returns one row per side of the
cutover. The bounds are over the payload's `_extracted_at`, not `updated_at`;
[silver.md §2.6](silver.md) says why.

**Arrays.** Explode straight out of the VARIANT:

```sql
SELECT i.issue_key, c.value:name::string AS component
FROM   main.bronze.silver_issue_current i,
       LATERAL variant_explode(i.payload:fields.components) AS c;
```

**Atlassian Document Format.** Descriptions and other rich-text fields are nested
documents, not strings — `::string` gives you JSON text, not prose. Pull the leaf
text nodes:

```sql
SELECT issue_key,
       concat_ws(' ', collect_list(n.value:text::string)) AS description_text
FROM   main.bronze.silver_issue_current i,
       LATERAL variant_explode(i.payload:fields.description:content) AS blk,
       LATERAL variant_explode(blk.value:content)  AS n
WHERE  n.value:type::string = 'text'
GROUP  BY issue_key;
```

That handles one nesting level. Bullet lists and tables nest deeper, so for a
field you read often, map it as a canonical column with
`extract: "adf_text($)"` instead — it walks the whole document, keeps the text in
order, and picks up mentions and emoji as well.
[extract-syntax.md §1.3](extract-syntax.md) has the details.

**People have `display_name`, not `name`.** Jira's GDPR migration removed
`name`/`username` from user objects, so `users`, `user_group` and
`project_role_actor` project `display_name`. There is no `name` column on them to
be disappointed by:

```sql
SELECT account_id, display_name, account_type, is_active
FROM   main.bronze.silver_users
WHERE  is_active;
```

On `user_group` the *group* name is `group_name` (stamped from the fan-out
parent) and the member's own is `display_name`; on `project_role_actor` the actor
is `actor_display_name`, populated for both user and group actors. Background:
[pipeline.md §5, Pattern C](pipeline.md).

**Field values, long form.** The issue payload holds every field Jira returned as
one object, so the pivot-friendly shape is an explode away — and unlike a typed
column, it tells you what Jira sent for a field nobody has mapped:

```sql
SELECT i.issue_id, f.field_name, v.key AS field_id, CAST(v.value AS STRING) AS value_json
FROM   main.bronze.silver_issue_current i,
       LATERAL variant_explode(i.payload:fields) AS v
LEFT   JOIN main.bronze.silver_issue_fields f ON f.field_id = v.key
WHERE  i.issue_id = '10042' AND NOT is_variant_null(v.value);
```

### The payoff query: time in status

`silver_issue_scd2` carries one row per distinct tracked state with a validity
interval, so time in each status is a `sum` over the intervals rather than a
window over transitions:

```sql
SELECT issue_id,
       issue_key,
       status_name,
       round(sum(timestampdiff(SECOND, valid_from_at,
                               coalesce(valid_to_at, current_timestamp())))
             / 86400.0, 2) AS days_in_status
FROM   main.bronze.silver_issue_scd2
GROUP  BY issue_id, issue_key, status_name;
```

That is *observed* history, at extraction granularity: a status touched twice
between two runs shows once. Narrow `issue_scd2.tracked_columns` to `[status_id,
status_name]` and the table becomes one row per observed status change and
nothing else. Other things it answers cheaply: reopen counts (versions whose
`status_category_key` went back from `done`), assignee churn, and estimate
revisions. See [silver.md §4](silver.md).

---

## Part 2 — Monitoring

### Is it fresh?

```sql
SELECT entity,
       watermark_utc,
       last_success_at,
       timestampdiff(MINUTE, watermark_utc, current_timestamp()) AS watermark_lag_min,
       rows_landed,
       notes
FROM   main.bronze.jira_sync_state
ORDER  BY entity;
```

Healthy hourly run: `watermark_lag_min` under ~120 (one interval plus the
lookback). Persistently climbing means the extract task is failing or timing out —
check the job run, not the pipeline.

### Did anything actually land?

```sql
SELECT _entity,
       count(*)          AS records,
       max(_extracted_at) AS newest,
       count(DISTINCT _run_id) AS runs
FROM   main.bronze.bronze_issues
WHERE  _extracted_at > current_timestamp() - INTERVAL 24 HOURS
GROUP  BY _entity;
```

Zero rows with a healthy watermark is normal on a quiet hour. Zero rows for a day
is not.

Landing zone directly, when you suspect the writer rather than Auto Loader:

```sql
LIST '/Volumes/main/bronze/jira_raw/issues/';
```

Files are staged then moved and Auto Loader only matches `*.jsonl.gz`, so you
should never see a partial file. A non-empty `_staging/` directory means a run
died mid-flush — safe to delete.

### Refused requests

Reference specs carry `tolerate` so one inaccessible project or a kanban board
with no sprints cannot fail the run. The extractor reports what that hid, per
entity, in the extract task log:

```
WARNING security_schemes: landed 0 rows and 1 request(s) were refused {403: 1}.
        403 with an admin token means a permission regression, not an empty site
INFO    sprints: 1 request(s) refused {400: 1} - rows landed anyway, so this entity is partial
```

The INFO line is routine — most fan-out specs 400/404 on kanban boards and
team-managed projects by design. **The WARNING is not.** Zero rows does not empty
the table: Pattern C takes a whole-table `max(_seq)`, so an entity that lands
nothing keeps the previous run's snapshot. The table goes on looking healthy and
quietly stops being updated, which is why this is a log line and not something
you can spot in the data.

```sql
-- Corroborate from the raw layer: has this entity landed at all recently?
SELECT max(_extracted_at) AS last_landed, count(DISTINCT _run_id) AS runs
FROM   main.bronze.bronze_security_schemes
WHERE  _extracted_at > current_timestamp() - INTERVAL 7 DAYS;
```

### Day-one sanity checks

Two things about the reference tables depend on *your* Jira, not on the code, so
they are worth confirming once after the first successful pipeline run rather
than assuming. Both are explained in
[pipeline.md §5, Pattern C](pipeline.md).

**Is `sprints` one row per sprint, or one per (sprint, board)?** A sprint
surfaced by two boards lands twice. Empty result means your boards do not overlap
and you can treat `sprint_id` as unique — recheck after anyone copies a board:

```sql
SELECT sprint_id, sprint_name, count(*) AS boards, collect_set(board_id) AS on_boards
FROM   main.bronze.silver_sprints
GROUP  BY sprint_id, sprint_name
HAVING count(*) > 1;
```

**Did the projections actually find anything?** Each reference table names the
fields its own endpoint returns, and a path that does not match your site's
payloads comes back NULL rather than failing. Spot-check the columns that vary by
plan and permission — `insight_*` needs a plan that reports it, the seat counts
need an admin token, and `status_category_key` should never be NULL:

```sql
SELECT 'projects' AS tbl, count(*) AS rows,
       round(100 * count(project_type_key) / nullif(count(*), 0), 1) AS pct_type,
       round(100 * count(insight_issue_count) / nullif(count(*), 0), 1) AS pct_insight
FROM   main.bronze.silver_projects
UNION ALL SELECT 'status', count(*),
       round(100 * count(status_category_key) / nullif(count(*), 0), 1),
       round(100 * count(status_name) / nullif(count(*), 0), 1)
FROM   main.bronze.silver_status
UNION ALL SELECT 'application_roles', count(*),
       round(100 * count(number_of_seats) / nullif(count(*), 0), 1),
       round(100 * count(user_count) / nullif(count(*), 0), 1)
FROM   main.bronze.silver_application_roles;
```

A column at 0% is either a payload shape this code did not anticipate or a
permission you do not have. `payload` still holds the whole object either way, so
settle it there:

```sql
SELECT payload FROM main.bronze.silver_projects LIMIT 1;
```

### Delete audit

Every tombstone is a permanent record in the raw layer, so deletions are fully
auditable even though the silver row is gone:

```sql
SELECT _key AS issue_id, _extracted_at AS tombstoned_at, _run_id
FROM   main.bronze.bronze_issues
WHERE  _op = 'D'
ORDER  BY _extracted_at DESC;
```

And Jira's own side of it — who deleted what, when, from where:

```sql
SELECT created_at, object_item_name AS issue_key, author_account_id, remote_address
FROM   main.bronze.silver_audit_records
WHERE  is_issue_delete
ORDER  BY created_at DESC;
```

Join the two to find deletes Jira reported that we did not apply. Most are
legitimate — an issue created and deleted between two runs was never ingested, so
there is nothing to delete — but this is where a systematic problem would show:

```sql
SELECT a.created_at, a.object_item_name AS issue_key
FROM   main.bronze.silver_audit_records a
LEFT   JOIN main.bronze.silver_issue_current i ON i.issue_key = a.object_item_name
WHERE  a.is_issue_delete AND i.issue_id IS NULL
  AND  NOT EXISTS (
         SELECT 1 FROM main.bronze.bronze_issues r
         WHERE  r._op = 'D' AND r._extracted_at > a.created_at
       )
ORDER  BY a.created_at DESC;
```

Audit sweep outcomes, run by run:

```sql
SELECT last_success_at, rows_landed AS audit_records_landed, notes
FROM   main.bronze.jira_sync_state
WHERE  entity = 'audit_records';
```

`notes` carries the window and the delete count; the full stat block is in the run
log. The fields to watch:

| Field | Meaning if non-zero |
|---|---|
| `tombstoned` | deletes applied this run |
| `unresolved` | `ISSUE_DELETE` records whose issue key is not in bronze — normally issues that were never ingested |
| `ambiguous` | a key mapping to two issue ids; nothing was deleted for these |
| `windows_split` | windows that exceeded the endpoint's 1000-record ceiling and were bisected |

`unresolved` climbing steadily while `tombstoned` stays at zero is the signature of
a broken key lookup — check that the extract task is resolving the right `issues`
table name (see [pipeline.md §5.5](pipeline.md)).

Discarded payloads — an issue Jira still gives us that neither issue table
publishes. This replaces the old "resurrections" query, which counted `D` → `U`
transitions in bronze. Those transitions still happen, and under business-time
sequencing they are now *healthy*: a stale search hit lands after a tombstone, is
discarded, and the issue correctly stays deleted. Counting them reports the guard
working. What is worth reporting is the opposite — Jira going on telling us an
issue exists while we publish nothing for it:

```sql
SELECT issue_id, issue_key, last_landed_at, last_run_id
FROM   main.silver.silver_issue_discarded
ORDER  BY last_landed_at DESC;
```

Empty in normal operation. A row means a tombstone was written against the wrong
issue id — `extract/audit.py` resolves an `ISSUE_DELETE` by issue **key**, since
Jira Cloud does not populate `objectItem.id` for that event, and a key vacated by
a project move and taken by another issue names two of them.

It does not self-correct. The live issue's `updated` does not move, so every later
payload sorts behind the tombstone too, and no watermark reset or full refresh
changes that. Recover by editing the issue in Jira so `updated` moves past the
tombstone. See README §9.

The two guards in front of it, from the extract task's audit stats:

| stat | what a non-zero value means |
| --- | --- |
| `ambiguous` | a key with two claimants and no way to tell which died — no tombstone written |
| `stale_candidate` | a claimant we have seen alive since the delete was recorded, past the lookback that would explain it as a stale read — dropped from the candidate set |

Both climbing is the system refusing to guess, which is the intended behaviour.
`unresolved` climbing with them means deletes are being dropped rather than
deferred, and is worth looking at.

### Rate limits and API cost

The client logs every retry with its `RateLimit-Reason`. In the job run output,
look for `retryable 429 ... reason=jira-burst-based` and the
`jira api requests this run: N` line at the end of each task. If N is climbing
run over run without the changed-issue count climbing, something is fanning out
more than you think — usually the per-issue watcher list.

### Pipeline health

```sql
SELECT timestamp, event_type, message
FROM   event_log(TABLE(main.bronze.silver_issue_current))
WHERE  event_type IN ('flow_progress', 'update_progress')
  AND  timestamp > current_timestamp() - INTERVAL 6 HOURS
ORDER  BY timestamp DESC LIMIT 50;
```

Expectation failures (rows dropped for a null key or sequence) surface in the same
log under `flow_progress` → `data_quality`. Any non-zero count there means the
landing envelope is malformed, which should be impossible — treat it as a bug in
`landing.py`, not as bad source data.

### A crude but useful cross-check

Compare bronze against Jira's own count for a project. `approximate-count` is
cheap and close enough to spot a systematic gap:

```bash
curl -s -u "$JIRA_EMAIL:$JIRA_TOKEN" \
  -X POST "https://acme.atlassian.net/rest/api/3/search/approximate-count" \
  -H 'Content-Type: application/json' \
  -d '{"jql":"project = ABC"}'
```

```sql
SELECT count(*) FROM main.bronze.silver_issue_current WHERE project_key = 'ABC';
```

Bronze slightly lower right after an hourly run is expected (index lag). Bronze
*higher* means tombstones are not being applied. Check, in order: is the audit
sweep running at all (`jira_sync_state` for `audit_records`); is it resolving keys
(`unresolved` in the run log); and was the project *deleted* rather than its
issues, which is the one case nothing tombstones — see
[README §9](../README.md#9-runbook).
