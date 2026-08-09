# Fanout — How It Works

## What is fanout?

Some Jira API endpoints are **per-resource** — they require you to call them once
per project, once per board, once per role, etc. The `fanout` field on a `FullSpec`
declares that dependency declaratively, without writing any loop code.

> **`fanout` means: "call this endpoint once for every row of the named entity."**

The extractor (`extract/full.py`) walks `SPECS` top-to-bottom. Any spec that has
`collect=True` keeps its rows in an in-memory context dictionary (`ctx`). When the
extractor later encounters a spec with `fanout="<entity>"`, it looks up those rows
and issues one HTTP request per row, stitching all results together.

---

## The four fanout fields on `FullSpec`

| Field | Type | Purpose |
|---|---|---|
| `fanout` | `str \| None` | Name of the driver entity whose rows trigger the loop. |
| `fanout_path_args` | `Callable[[row], dict[str,str]]` | Extracts template variables to fill placeholders in `path`. |
| `fanout_params` | `Callable[[row], dict[str,Any]]` | Extracts extra query parameters to append to the request. |
| `fanout_stamp` | `Callable[[row], dict[str,Any]]` | Columns to inject into **every child row** so the child can be joined back to its parent. |

A parent entity must also declare `collect=True` so its rows are held in memory.

---

## Execution flow

```
SPECS (ordered list)
│
├─ projects        collect=True  ───────────────────────────────────┐
│                                                                    │ ctx["projects"]
├─ boards          collect=True  ───────────────────────┐           │
│                                                        │ ctx["boards"]
├─ project_components  fanout="projects"                 │          │
│     for each project row: GET /rest/api/3/project/{id}/component  │
│                                                        │          │
├─ sprints         fanout="boards"  ─────────────────────┘          │
│     for each board row: GET /rest/agile/1.0/board/{id}/sprint     │
│                                                                    │
├─ _project_roles  fanout="projects"  collect=True  ────────────────┘
│     for each project row: GET /rest/api/3/project/{id}/role       ┐
│                                                    ctx["_project_roles"]
└─ project_role_actor  fanout="_project_roles"  ────────────────────┘
      for each real (project, role) pair: GET /rest/api/3/project/{p}/role/{r}
```

Note the chain in the last two entries: a spec can be both a **child** (it fans
out over `projects`) and a **parent** (it sets `collect=True` so a later spec can
fan out over it). That is how a two-key endpoint is reached without a
cross-product — see below.

---

## Simple fanout — one parent

### Definition (`specs.py`)

```python
# Parent — must appear first in SPECS and have collect=True
FullSpec(
    entity="projects",
    path="/rest/api/3/project/search",
    collect=True,          # <── rows are stored in ctx["projects"]
    ...
)

# Child
FullSpec(
    entity="project_components",
    path="/rest/api/3/project/{projectIdOrKey}/component",
    fanout="projects",                                           # driver entity
    fanout_path_args=lambda p: {"projectIdOrKey": str(p["id"])},# fills {projectIdOrKey}
    fanout_stamp=lambda p: {"_projectId": str(p["id"])},        # injected into every row
    tolerate=(400, 403, 404),
)
```

### What happens at runtime

Suppose `ctx["projects"]` contains:
```json
[{"id": "10001", "key": "ALPHA"}, {"id": "10002", "key": "BETA"}]
```

The extractor issues:
```
GET /rest/api/3/project/10001/component
GET /rest/api/3/project/10002/component
```

Each component row gets `_projectId` stamped on it so you can join later:
```json
{"id": "20001", "name": "Backend", "_projectId": "10001"}
{"id": "20002", "name": "Frontend", "_projectId": "10001"}
{"id": "20003", "name": "API",      "_projectId": "10002"}
```

All rows land in the **same** `project_components` table.

---

## Query-param fanout — `fanout_params` instead of path args

Some endpoints receive the parent ID as a **query parameter**, not in the URL path.

```python
# Parent
FullSpec(
    entity="_groups",
    path="/rest/api/3/group/bulk",
    collect=True,
    key=lambda r: str(r.get("groupId")),
    comment="internal: only used to fan out group membership",
)

# Child
FullSpec(
    entity="user_group",
    path="/rest/api/3/group/member",         # path is fixed — no placeholders
    fanout="_groups",
    fanout_params=lambda g: {"groupId": str(g["groupId"])},  # parent id → query param
    fanout_stamp=lambda g: {"_groupId": str(g["groupId"]), "_groupName": g.get("name")},
    params={"includeInactiveUsers": "true"},  # static params merged with fanout_params
    key=lambda r: f"{r.get('_groupId')}:{r.get('accountId')}",
)
```

Result: for each group the extractor calls
`GET /rest/api/3/group/member?groupId=<id>&includeInactiveUsers=true`.

---

## Two-key endpoints — chain, don't cross-product

Some endpoints need **two** parent IDs. `project_role_actor` needs both a project
and a role: `GET /rest/api/3/project/{projectIdOrKey}/role/{roleId}`.

The obvious move is a Cartesian product of `projects` and `project_roles`. Don't.
`GET /rest/api/3/role` is not a short site-wide list — it also contains the private
roles that **every team-managed project** defines (Administrator / Member / Viewer),
and those come back without a usable `scope` field
([JRACLOUD-76117](https://jira.atlassian.com/browse/JRACLOUD-76117)), so you cannot
filter them out. The role count therefore grows with the project count, and the
cross-product is quadratic: 300 projects, half of them team-managed, is roughly
**138,000 requests**, ~98% of which are 404s that `tolerate` throws away. Against
the client's token bucket that is hours of wall clock.

Instead, ask Jira which pairs exist. `GET /project/{id}/role` returns a
`{roleName: selfUrl}` map of exactly the roles that apply to that project, so an
internal spec turns one request per project into the real pair list:

```python
# Intermediate — child of `projects`, parent of `project_role_actor`
FullSpec(
    entity="_project_roles",
    path="/rest/api/3/project/{projectIdOrKey}/role",
    pagination="none",
    fanout="projects",
    fanout_path_args=lambda p: {"projectIdOrKey": str(p["id"])},
    fanout_stamp=lambda p: {"_projectId": str(p["id"])},   # applied *after* explode
    explode=lambda r: (
        [{"_roleId": url.rsplit("/", 1)[-1]} for url in r.values()]
        if isinstance(r, dict) else []
    ),
    collect=True,
    tolerate=(400, 403, 404),
)

# Child — one request per real (project, role) pair
FullSpec(
    entity="project_role_actor",
    path="/rest/api/3/project/{projectIdOrKey}/role/{roleId}",
    fanout="_project_roles",
    fanout_path_args=lambda pr: {"projectIdOrKey": pr["_projectId"], "roleId": pr["_roleId"]},
    fanout_stamp=lambda pr: {"_projectId": pr["_projectId"], "_roleId": pr["_roleId"]},
    explode=lambda r: (r.get("actors") or []) if isinstance(r, dict) else [],
    key=lambda r: f"{r.get('_projectId')}:{r.get('_roleId')}:{r.get('id')}",
    tolerate=(400, 403, 404),
)
```

Cost drops from `P × R` to `P + Σ Rp` — the 138,000-request site above becomes about
**2,500**. On a site with no team-managed projects, where every role really does apply
to every project, this costs `P` extra requests instead of saving any; that is the
trade, and it is worth it.

The stamped columns are unchanged, so the `project_role_actor` output schema is
identical to the cross-product version. `project_roles` is still published from
`/rest/api/3/role` — it is just no longer a fan-out driver.

> **Ordering:** `_project_roles` must sit after `projects` and before
> `project_role_actor`. The registry test in `tests/test_registry_and_landing.py`
> enforces that every `fanout` parent is collected earlier in `SPECS`.

---

## Internal-only driver entities

Entities prefixed with `_` (e.g. `_groups`, `_project_roles`) are **never published** to a bronze
table. They exist purely to drive a fanout and are silently dropped after use.
The check is in `extract/full.py`:

```python
if spec.entity.startswith("_"):
    log.info("collected %s internal rows for %s", len(rows_for_spec), spec.entity)
    continue          # skip writer.write — do not land these rows
```

---

## `tolerate` — graceful degradation

Not every endpoint succeeds for every parent. Kanban boards have no sprints;
some projects are inaccessible. Declare expected error codes in `tolerate` and
those requests are silently skipped:

```python
tolerate=(400, 403, 404)
```

---

## Adding a new fanout entity — checklist

1. Make sure the **parent** spec appears earlier in `SPECS` and has `collect=True`.
2. Add the child spec with:
   - `fanout="<parent_entity>"` (for a two-key endpoint, add an internal `_`-prefixed
     intermediate that resolves the real pairs — see the section above)
   - `fanout_path_args` if the path has `{...}` placeholders
   - `fanout_params` if the parent id goes into the query string
   - `fanout_stamp` with any `_<column>` you need for joining
   - `tolerate` for expected HTTP errors
3. Run the extractor; the new entity appears automatically in the output.

---

## Quick reference: all fanout relationships in `SPECS`

| Child entity | Driver entity | Mechanism | Stamp columns |
|---|---|---|---|
| `project_components` | `projects` | path arg `{projectIdOrKey}` | `_projectId` |
| `version` | `projects` | path arg `{projectIdOrKey}` | `_projectId` |
| `sprints` | `boards` | path arg `{boardId}` | `_boardId` |
| `project_board` | `boards` | path arg `{boardId}` | `_boardId`, `_projectId`, `_projectKey` |
| `_project_roles` (internal) | `projects` | path arg `{projectIdOrKey}` | `_projectId` |
| `project_role_actor` | `_project_roles` (internal) | path args `{projectIdOrKey}` + `{roleId}` | `_projectId`, `_roleId` |
| `security_level` | `security_schemes` | path arg `{schemeId}` | `_schemeId` |
| `user_group` | `_groups` (internal) | query param `groupId` | `_groupId`, `_groupName` |
