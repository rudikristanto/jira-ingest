# Fanout — How It Works

## What is fanout?

Some Jira API endpoints are **per-resource** — they require you to call them once
per project, once per board, once per role, etc. The `fanout` field on a `FullSpec`
declares that dependency declaratively, without writing any loop code.

> **`fanout` means: "call this endpoint once for every row of the named entity."**

The extractor (`extract_full.py`) walks `SPECS` top-to-bottom. Any spec that has
`collect=True` keeps its rows in an in-memory context dictionary (`ctx`). When the
extractor later encounters a spec with `fanout="<entity>"`, it looks up those rows
and issues one HTTP request per row, stitching all results together.

---

## The four fanout fields on `FullSpec`

| Field | Type | Purpose |
|---|---|---|
| `fanout` | `str \| None` | Name of the driver entity whose rows trigger the loop. Use `"A*B"` for a cross-product. |
| `fanout_path_args` | `Callable[[row], dict[str,str]]` | Extracts template variables to fill placeholders in `path`. |
| `fanout_params` | `Callable[[row], dict[str,Any]]` | Extracts extra query parameters to append to the request. |
| `fanout_stamp` | `Callable[[row], dict[str,Any]]` | Columns to inject into **every child row** so the child can be joined back to its parent. |

A parent entity must also declare `collect=True` so its rows are held in memory.

---

## Execution flow

```
SPECS (ordered list)
│
├─ projects        collect=True  ──────────────────────────────────┐
│                                                                   │ ctx["projects"]
├─ boards          collect=True  ──────────────────────┐           │
│                                                       │ ctx["boards"]
├─ project_roles   collect=True  ────────────┐         │           │
│                                            │          │           │
├─ project_components  fanout="projects"     │          │           │
│     for each project row: GET /rest/api/3/project/{id}/component │
│                                                       │           │
├─ sprints         fanout="boards"           │          │           │
│     for each board row: GET /rest/agile/1.0/board/{id}/sprint    │
│                                                       │           │
└─ project_role_actor  fanout="projects*project_roles" ─┘───────────┘
      for each (project × role) pair: GET /rest/api/3/project/{p}/role/{r}
```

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

## Cross-product fanout — `"A*B"`

When a child endpoint requires **two** parent IDs, use `"A*B"` as the fanout value.
The extractor computes the Cartesian product of the two collected entity lists.

```python
FullSpec(
    entity="project_role_actor",
    path="/rest/api/3/project/{projectIdOrKey}/role/{roleId}",
    fanout="projects*project_roles",   # cross-product
    fanout_path_args=lambda pr: {
        "projectIdOrKey": str(pr["projects"]["id"]),     # pr is {"projects": {...}, "project_roles": {...}}
        "roleId":         str(pr["project_roles"]["id"]),
    },
    fanout_stamp=lambda pr: {
        "_projectId": str(pr["projects"]["id"]),
        "_roleId":    str(pr["project_roles"]["id"]),
    },
    explode=lambda r: (r.get("actors") or []) if isinstance(r, dict) else [],
    key=lambda r: f"{r.get('_projectId')}:{r.get('_roleId')}:{r.get('id')}",
    tolerate=(400, 403, 404),
)
```

If you have 50 projects and 10 roles the extractor issues up to **500 requests**
(skipping 403/404 responses). The `driver` row passed to `fanout_path_args` and
`fanout_stamp` is a dict keyed by entity name:
```python
{"projects": <project_row>, "project_roles": <role_row>}
```

---

## Internal-only driver entities

Entities prefixed with `_` (e.g. `_groups`) are **never published** to a bronze
table. They exist purely to drive a fanout and are silently dropped after use.
The check is in `extract_full.py`:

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
   - `fanout="<parent_entity>"` (or `"A*B"` for cross-product)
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
| `project_role_actor` | `projects × project_roles` | path args `{projectIdOrKey}` + `{roleId}` | `_projectId`, `_roleId` |
| `security_level` | `security_schemes` | path arg `{schemeId}` | `_schemeId` |
| `user_group` | `_groups` (internal) | query param `groupId` | `_groupId`, `_groupName` |
