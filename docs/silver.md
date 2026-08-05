# The silver dimension layer

`pipelines/silver/10_dimensions.py`, published by the `jira-silver` pipeline into
`<catalog>.silver`. One typed dimension per full-refresh entity — 22 of them,
driven by the same `jira_bronze.specs` registry the bronze layer uses.

---

## 1. Why it reads `bronze.raw_*` and not `bronze.<entity>`

This is the decision worth understanding before anything else, because it looks
like a layering violation and is not.

`30_reference.py` publishes `bronze.projects`, `bronze.status`, and 20 others.
Silver ignores all of them and goes back to `bronze.raw_projects`,
`bronze.raw_status`, and so on.

The bronze reference views are **deliberately generic**: `id`, `name`,
`description`, the fan-out foreign keys, and the whole object as `VARIANT`. That
is the right shape for a replay-and-lookup layer — 22 bespoke column lists would
be a lot of maintenance for tables nobody joins on more than a column or two.
It is the wrong shape for a dimension, in three specific ways:

| | `bronze.<entity>` | `silver.dim_<entity>` |
|---|---|---|
| Types | everything `STRING`, or inside `VARIANT` | `BIGINT` ids, real `TIMESTAMP`, real `BOOLEAN` |
| Coverage | `id`, `name`, `description`, FKs | every field an analyst actually filters on |
| Grain | whatever the extractor landed | fixed — see `sprints` below |

Reading `raw_*` costs nothing extra: it is the same `max(_seq)` scan the bronze
view does. And it keeps the two layers independent — changing `REFERENCE_COLS`
in `30_reference.py` cannot silently change a dimension's contents.

The one thing bronze keeps that silver drops is the full `VARIANT` payload. When
you need a field silver does not project, go to bronze; when you need it *often*,
add it to `DIMENSIONS`.

---

## 2. Snapshot semantics, and the failed-vs-empty guard

Every dimension is `latest_snapshot(entity)` plus a projection:

```python
raw    = spark.read.table(f"{BRONZE}.raw_{entity}")
newest = raw.groupBy().agg(sql_max("_seq").alias("_seq"))
return raw.join(newest, ["_seq"], "inner")
```

The full-refresh extractor re-reads each of these endpoints in its entirety every
run and stamps every row of that run with the same `_seq`. So "current" is
exactly "the rows carrying the highest `_seq` we hold", and a project, component
or group that stops coming back is simply absent from the newest snapshot.
**Absent means deleted** — safe here, and only here, because the snapshot is
complete and authoritative rather than a filtered query. That is the same reason
issue deletion needs the sweep-and-probe machinery in `reconcile.py` and
dimensions do not.

The guard that remains is that a *failed* snapshot must not be read as an empty
one. Here it is structural rather than a filter: **a run that produced no rows
for an entity contributes no `_seq`, so `max(_seq)` cannot select it.** The
dimension stays on its last good snapshot. There is no code path where a 403 on
`/issuesecurityschemes` empties `dim_security_schemes`.

That is protective, and it is also the failure mode to know about: a table that
has quietly stopped updating looks exactly like a table that has not changed.
The extractor logs the difference (`extract_full._report_refusals`) and the
snapshot columns expose it:

```sql
-- Any dimension whose snapshot is older than the rest has stopped updating.
SELECT 'projects' AS dimension, max(snapshot_date) AS as_of FROM silver.dim_projects
UNION ALL SELECT 'security_schemes', max(snapshot_date) FROM silver.dim_security_schemes
UNION ALL SELECT 'users',            max(snapshot_date) FROM silver.dim_users;
```

Every dimension carries `snapshot_date`, `snapshot_extracted_at`,
`snapshot_run_id` and `snapshot_seq` for exactly this.

### Why not `.collect()` the max

The obvious spelling — collect `max(ingest_date)` into a Python value and filter
on it — does two unwanted things in a declarative pipeline: it runs a query while
the graph is being *built* rather than when the flow runs, and it returns `None`
on an empty table, which filters everything away instead of producing an empty
result. The join has neither problem.

---

## 3. Table naming

```
{prefix}_<entity>_{suffix}
```

Both parts are bundle variables, and an empty part drops out **with its
separator**:

| `silver_table_prefix` | `silver_table_suffix` | Table |
|---|---|---|
| `dim` (default) | `` (default) | `dim_projects` |
| `` | `` | `projects` |
| `dim` | `v2` | `dim_projects_v2` |
| `` | `current` | `projects_current` |

Set them in `databricks.yml`. The rule lives in `jira_bronze.naming.compose` so
it is unit-tested rather than inlined in the pipeline; stray underscores and
whitespace in the configured values are trimmed, so `dim` and `dim_` mean the
same thing.

> Changing the prefix or suffix **renames every table**. LDP drops tables it no
> longer defines, so the old names disappear on the next update along with their
> data. It rebuilds from `raw_*` with no Jira calls, but anything pointing at the
> old names breaks. Treat it as a migration, not a setting.

---

## 4. The projections

`DIMENSIONS` is a dict, one entry per entity: a `comment`, a list of `selectExpr`
strings, and an optional `cluster_by`. Same shape as `CHILDREN` in
`20_issue_children.py`.

Three things in it are not mechanical.

### `sprints` — a grain fix

`bronze.sprints` is one row per **(sprint, board)**, not per sprint: the
extractor calls `/board/{boardId}/sprint` once per board, and a sprint that two
boards surface — a copied board, or overlapping JQL filters — lands twice. A
dimension keyed on `sprint_id` has to pick one.

`_one_row_per_sprint` prefers the row whose board *is* the origin board and falls
back to the lowest board id. Filtering on `board_id = origin_board_id` instead
would be tidier and wrong: it silently drops sprints whose origin board was
deleted or is invisible to the ingestion token, which are exactly the sprints
nobody notices are missing. The discarded associations are kept, not lost:

```sql
-- Sprints that more than one board surfaces.
SELECT sprint_id, sprint_name, board_count, board_ids
FROM   silver.dim_sprints
WHERE  board_count > 1;
```

### `status` — two vocabularies for one concept

`/rest/api/3/statuses/search` reports the status category as `TODO`,
`IN_PROGRESS`, `DONE`. `/rest/api/3/statuscategory` — the table you would join to
— keys the very same categories as `new`, `indeterminate`, `done`. The raw value
joins to nothing.

`dim_status.status_category_key` is normalised onto the `statuscategory`
vocabulary so `dim_status ⋈ dim_status_category` works;
`status_category_source` keeps what the endpoint actually said.

The endpoint is also inconsistent about the *shape*: `statusCategory` is a bare
string on the search endpoint and an object elsewhere. The object path is probed
first, because casting a `VARIANT` object to string yields its JSON text rather
than `NULL` — put the string form first in the `coalesce` and it always wins.

### Timestamps

The issue endpoints spell offsets `+0800`, which is what `JIRA_TS` matches. The
Agile and reference endpoints do not: sprint dates come back as `+10:00` or `Z`
depending on the field and the site, and those parse to `NULL` under `JIRA_TS` —
indistinguishable from "this sprint has no end date". Every timestamp here goes
through `ts()`, which tries `JIRA_TS` and falls back to ISO-8601.

Version `startDate` / `releaseDate` are plain `yyyy-MM-dd` dates with no time
component and are typed `DATE`, not `TIMESTAMP`.

---

## 5. Joining silver to bronze

Silver ids are `BIGINT`. `bronze.issues` ids are `STRING` — the bronze
projections are uniformly stringly-typed. Cast on the join:

```sql
SELECT i.issue_key, p.project_name, s.status_category_key, u.display_name
FROM   main.bronze.issues            i
JOIN   main.silver.dim_projects      p ON CAST(i.project_id AS BIGINT) = p.project_id
JOIN   main.silver.dim_status        s ON CAST(i.status_id  AS BIGINT) = s.status_id
LEFT   JOIN main.silver.dim_users    u ON i.assignee_account_id        = u.account_id;
```

String keys — `account_id`, `field_id`, `permission_key`,
`application_role_key` — need no cast.

When a silver *fact* layer arrives it should cast the same way, at which point
the casts disappear from analyst queries.

---

## 6. Deployment

`jira-silver` is a **separate pipeline** from `jira-bronze`, not another file in
it. Two reasons: a pipeline has one default schema and the layers publish to
different ones, and silver can be full-refreshed, redeployed or paused without
touching the Auto Loader checkpoints in bronze, which are the expensive thing to
rebuild.

The cost is that the dependency edge is not automatic. It is a task edge in
`resources/jira_bronze.job.yml`:

```
extract  →  publish (bronze)  →  publish_silver
```

`setup.sql` creates `main.silver` and grants the job identity `SELECT` on bronze
plus `CREATE TABLE` on silver. Run it before the first deploy.

---

## 7. Adding to it

**A field to an existing dimension** — one entry in that entity's `cols`, then
full-refresh the table. It rebuilds from `raw_*`; no Jira calls. Get the
expression right in a SQL editor first:

```sql
SELECT try_variant_get(payload, '$.projectTypeKey', 'string')
FROM   main.bronze.raw_projects
WHERE  _seq = (SELECT max(_seq) FROM main.bronze.raw_projects)
LIMIT  10;
```

**A whole new entity** — add the `FullSpec` to `specs.py` as usual. The silver
pipeline picks it up on the next deploy with a generic `id`/`name`/`description`
projection and a comment saying so, so nothing is silently missing while you
write the real column list. Add a `DIMENSIONS` entry to replace it.

**Retiring an entity** — remove the `FullSpec` *and* the `DIMENSIONS` entry. The
module raises on a projection whose `raw_*` table no longer exists, which is a
clearer failure than a graph build error.

`tests/test_silver_dimensions.py` runs the module against a stubbed `spark` and
checks all of this — registry coverage, alias uniqueness, balanced parens, the
naming rule — with no Databricks and no network:

```bash
python tests/test_silver_dimensions.py
```

It does **not** check that the VARIANT paths match Jira's payloads. Only a query
against `raw_*` can settle that.
