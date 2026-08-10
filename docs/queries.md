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
curated columns are conveniences; `payload` is the source of truth.

**Colon path + cast.** `:` walks the document, `::` casts out of `VARIANT`:

```sql
SELECT issue_key,
       payload:fields.customfield_10014::string AS epic_link,
       payload:fields.customfield_10020::double AS story_points
FROM   main.bronze.issues
WHERE  project_key = 'ABC';
```

**Find the custom field id first.** Nobody remembers `customfield_10014`:

```sql
SELECT field_id, field_name, field_type, is_custom
FROM   main.bronze.issue_fields
WHERE  lower(field_name) LIKE '%story point%';
```

**Arrays.** Explode straight out of the VARIANT:

```sql
SELECT i.issue_key, c.value:name::string AS component
FROM   main.bronze.issues i,
       LATERAL variant_explode(i.payload:fields.components) AS c;
```

**Atlassian Document Format.** Descriptions and comment bodies are nested
documents, not strings — `::string` gives you JSON text, not prose. Pull the leaf
text nodes:

```sql
SELECT comment_id, issue_id,
       concat_ws(' ', collect_list(n.value:text::string)) AS body_text
FROM   main.bronze.issue_comments c,
       LATERAL variant_explode(c.body_adf:content) AS blk,
       LATERAL variant_explode(blk.value:content)  AS n
WHERE  n.value:type::string = 'text'
GROUP  BY comment_id, issue_id;
```

That handles one nesting level. Bullet lists and tables nest deeper — worth a
recursive UDF in silver rather than repeating this everywhere.

**People have `display_name`, not `name`.** Jira's GDPR migration removed
`name`/`username` from user objects, so `users`, `user_group` and
`project_role_actor` project `display_name`. There is no `name` column on them to
be disappointed by:

```sql
SELECT account_id, display_name, account_type, is_active
FROM   main.bronze.users
WHERE  is_active;
```

On `user_group` the *group* name is `group_name` (stamped from the fan-out
parent) and the member's own is `display_name`; on `project_role_actor` the actor
is `actor_display_name`, populated for both user and group actors. Background:
[pipeline.md §5, Pattern C](pipeline.md).

**Field values, long form.** `issue_field_values` is the pivot-friendly shape:

```sql
SELECT v.issue_id, f.field_name, v.value_string, v.value_json
FROM   main.bronze.issue_field_values v
JOIN   main.bronze.issue_fields f ON f.field_id = v.field_id
WHERE  v.issue_id = '10042';
```

### The payoff query: cycle time from the changelog

This is the thing the managed connector cannot give you — time spent in each
status, derived from `issue_changelog`:

```sql
WITH transitions AS (
  SELECT issue_id,
         changed_at,
         to_value   AS status,
         lead(changed_at) OVER (PARTITION BY issue_id ORDER BY changed_at) AS next_change
  FROM   main.bronze.issue_changelog
  WHERE  field_name = 'status'
)
SELECT t.issue_id,
       i.issue_key,
       t.status,
       round(sum(timestampdiff(SECOND, t.changed_at,
                               coalesce(t.next_change, current_timestamp())))
             / 86400.0, 2) AS days_in_status
FROM   transitions t
JOIN   main.bronze.issues i ON i.issue_id = t.issue_id
GROUP  BY t.issue_id, i.issue_key, t.status;
```

Other things the changelog unlocks cheaply: reopen counts
(`field_name = 'status' AND to_value = 'Reopened'`), assignee churn, sprint
scope-change (`field_name = 'Sprint'`), and estimate revisions.

### `raw_audit_log`: the one table with no curated version

Jira's own audit log — who changed a scheme, a permission, a user — is landed
incrementally and published no further than the landing layer, so querying it means
reading the envelope as well as the payload. Two things follow from that. **Take the
newest row per `_key`**: every run re-reads a lookback overlap, so the same record id
lands more than once, and the highest `_seq` is current. And **de-nest what you
need** rather than expecting columns:

```sql
WITH current_records AS (
  SELECT *, row_number() OVER (PARTITION BY _key ORDER BY _seq DESC) AS rn
  FROM   main.bronze.raw_audit_log
)
SELECT payload:created::timestamp      AS created_at,
       payload:category::string        AS category,
       payload:summary::string         AS summary,
       payload:authorAccountId::string AS author_account_id,
       payload:objectItem.typeName::string AS object_type,
       payload:objectItem.name::string     AS object_name,
       payload:changedValues           AS changed_values   -- array, explode it
FROM   current_records
WHERE  rn = 1
  AND  created_at > current_timestamp() - INTERVAL 30 DAYS
ORDER  BY created_at DESC;
```

Empty is a legitimate answer: the endpoint needs the *Administer Jira* global
permission, and a token without it is refused, logged and skipped rather than
failing the run — see [Refused requests](#refused-requests) below and
[jira-api-pitfalls.md §23](jira-api-pitfalls.md). Jira also discards audit records
after a plan-dependent retention period, so this is a rolling window, not a history
of the site.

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
FROM   main.bronze.raw_issues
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
FROM   main.bronze.raw_security_schemes
WHERE  _extracted_at > current_timestamp() - INTERVAL 7 DAYS;
```

The audit log reports refusals the same way, and it is the one most likely to:

```
WARNING audit log: 403 from /rest/api/3/auditing/record - this token cannot read it …
```

There the WARNING is expected rather than alarming — the endpoint needs *Administer
Jira*, which nothing else in the extractor does. The watermark is the corroboration,
because a refusal never advances it while an empty window does:

```sql
SELECT watermark_utc, rows_landed, notes FROM main.bronze.jira_sync_state
WHERE  entity = 'audit_log';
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
FROM   main.bronze.sprints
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
FROM   main.bronze.projects
UNION ALL SELECT 'status', count(*),
       round(100 * count(status_category_key) / nullif(count(*), 0), 1),
       round(100 * count(status_name) / nullif(count(*), 0), 1)
FROM   main.bronze.status
UNION ALL SELECT 'application_roles', count(*),
       round(100 * count(number_of_seats) / nullif(count(*), 0), 1),
       round(100 * count(user_count) / nullif(count(*), 0), 1)
FROM   main.bronze.application_roles;
```

A column at 0% is either a payload shape this code did not anticipate or a
permission you do not have. `payload` still holds the whole object either way, so
settle it there:

```sql
SELECT payload FROM main.bronze.projects LIMIT 1;
```

### Delete audit

Every tombstone is a permanent record in the raw layer, so deletions are fully
auditable even though the curated row is gone:

```sql
SELECT _key AS issue_id, _extracted_at AS tombstoned_at, _run_id
FROM   main.bronze.raw_issues
WHERE  _op = 'D'
ORDER  BY _extracted_at DESC;
```

Reconcile outcomes, run by run:

```sql
SELECT last_success_at, rows_landed AS confirmed_deletes, notes
FROM   main.bronze.jira_sync_state
WHERE  entity = 'issues_reconcile';
```

`notes` carries the full stat block. The fields to watch:

| Field | Meaning if non-zero |
|---|---|
| `projects_skipped_invisible` | the token lost sight of a whole project — nothing deleted for it |
| `projects_skipped_ratio` | a project's live count collapsed; permission or scheme change |
| `projects_skipped_sweep_failed` | transient API failure; that project was left alone |
| `moved` | issues that changed project rather than being deleted |
| `quarantined` | missing this run, not yet confirmed |
| `tombstoned` | missing long enough to be treated as deleted |

A `quarantined` count that stays high while `tombstoned` stays at zero means
something is hiding issues from the token one at a time — usually an issue
security scheme — not that people are deleting things.

What is currently pending deletion:

```sql
SELECT issue_id, project_key, consecutive_misses, first_missing_at
FROM   main.bronze.jira_delete_quarantine
ORDER  BY consecutive_misses DESC, first_missing_at;
```

Resurrections — a false positive that self-healed:

```sql
WITH ops AS (
  SELECT _key, _op, _seq,
         lag(_op) OVER (PARTITION BY _key ORDER BY _seq) AS prev_op
  FROM   main.bronze.raw_issues
)
SELECT _key AS issue_id, count(*) AS resurrections
FROM   ops WHERE prev_op = 'D' AND _op = 'U'
GROUP  BY _key ORDER BY resurrections DESC;
```

A handful is the mechanism working as designed. Many, repeatedly, means
`lookback_minutes` is too short for your instance's index lag.

### Rate limits and API cost

The client logs every retry with its `RateLimit-Reason`. In the job run output,
look for `retryable 429 ... reason=jira-burst-based` and the
`jira api requests this run: N` line at the end of each task. If N is climbing
run over run without the changed-issue count climbing, something is fanning out
more than you think — usually watchers or comment top-ups.

### Pipeline health

```sql
SELECT timestamp, event_type, message
FROM   event_log(TABLE(main.bronze.issues))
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
SELECT count(*) FROM main.bronze.issues WHERE project_key = 'ABC';
```

Bronze slightly lower right after an hourly run is expected (index lag). Bronze
*higher* means tombstones are not being applied — check that the reconcile job is
running and not aborting on the ratio guard.
