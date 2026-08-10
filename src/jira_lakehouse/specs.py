"""Declarative registry for the full-refresh ("reference data") entities.

Everything in the Lakeflow Connect Jira reference that is marked *Full refresh
only* lives here as data, not code. Adding a table is one dict entry.

`fanout` means "call this endpoint once per row of the named entity". The
extractor walks SPECS top to bottom, so a fan-out parent must appear first.

The entity names mirror the Lakeflow Connect Jira reference exactly so the
bronze tables are drop-in comparable with the managed connector.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any, Literal


@dataclass(frozen=True)
class FullSpec:
    entity: str
    path: str
    #   none        -> single request, response used as-is
    #   offset      -> startAt/maxResults, rows under `values_key`
    #   offset_list -> startAt/maxResults, response is a bare JSON array
    pagination: Literal["none", "offset", "offset_list"] = "offset"
    values_key: str = "values"
    params: dict[str, Any] = field(default_factory=dict)
    page_size: int = 100
    # Pull the natural primary key out of a row.
    key: Callable[[dict[str, Any]], str] = lambda r: str(r.get("id"))
    # For pagination="none": turn the raw response into rows.
    explode: Callable[[Any], Iterable[dict[str, Any]]] | None = None
    # Fan out over a previously collected entity.
    fanout: str | None = None
    fanout_path_args: Callable[[dict[str, Any]], dict[str, str]] | None = None
    fanout_params: Callable[[dict[str, Any]], dict[str, Any]] | None = None
    # Extra columns stamped onto each row so the child can be joined back.
    fanout_stamp: Callable[[dict[str, Any]], dict[str, Any]] | None = None
    # Status codes to swallow (some boards have no sprints, some projects no roles).
    tolerate: tuple[int, ...] = ()
    # Keep rows in memory for later fan-out.
    collect: bool = False
    comment: str = ""


def _rows_from_mapping(response: Any, container: str) -> Iterable[dict[str, Any]]:
    """/permissions returns {"permissions": {"BROWSE_PROJECTS": {...}}}."""
    if not isinstance(response, dict):
        return []
    node = response.get(container) or {}
    if isinstance(node, list):
        return node
    return [{"key": k, **(v if isinstance(v, dict) else {"value": v})} for k, v in node.items()]


SPECS: list[FullSpec] = [
    # ---------------------------------------------------- fan-out parents first
    FullSpec(
        entity="projects",
        path="/rest/api/3/project/search",
        params={
            "expand": "description,lead,issueTypes,url,projectKeys,insight",
            "status": "live,archived",
        },
        page_size=50,
        collect=True,
        comment="status=live,archived so archiving a project is not read as a delete",
    ),
    FullSpec(
        entity="boards",
        path="/rest/agile/1.0/board",
        page_size=50,
        collect=True,
    ),
    FullSpec(
        entity="security_schemes",
        path="/rest/api/3/issuesecurityschemes",
        pagination="none",
        explode=lambda r: _rows_from_mapping(r, "issueSecuritySchemes"),
        collect=True,
        tolerate=(403,),
    ),
    FullSpec(
        entity="_groups",
        path="/rest/api/3/group/bulk",
        page_size=50,
        key=lambda r: str(r.get("groupId")),
        collect=True,
        comment="internal: only used to fan out group membership",
    ),
    # ------------------------------------------------------------ flat lookups
    FullSpec(
        entity="application_roles",
        path="/rest/api/3/applicationrole",
        pagination="none",
        explode=lambda r: r if isinstance(r, list) else [],
        key=lambda r: str(r.get("key")),
        tolerate=(403,),
    ),
    FullSpec(
        entity="issue_fields",
        path="/rest/api/3/field",
        pagination="none",
        explode=lambda r: r if isinstance(r, list) else [],
        key=lambda r: str(r.get("id")),
    ),
    FullSpec(
        entity="issue_types",
        path="/rest/api/3/issuetype",
        pagination="none",
        explode=lambda r: r if isinstance(r, list) else [],
    ),
    FullSpec(entity="priority", path="/rest/api/3/priority/search", page_size=50),
    FullSpec(entity="resolutions", path="/rest/api/3/resolution/search", page_size=50),
    FullSpec(entity="status", path="/rest/api/3/statuses/search", page_size=50),
    FullSpec(
        entity="status_category",
        path="/rest/api/3/statuscategory",
        pagination="none",
        explode=lambda r: r if isinstance(r, list) else [],
    ),
    FullSpec(
        entity="project_categories",
        path="/rest/api/3/projectCategory",
        pagination="none",
        explode=lambda r: r if isinstance(r, list) else [],
    ),
    FullSpec(
        entity="project_roles",
        path="/rest/api/3/role",
        pagination="none",
        explode=lambda r: r if isinstance(r, list) else [],
        comment="site-wide role catalogue, including the per-project roles that "
        "every team-managed project defines; not a fan-out driver, see _project_roles",
    ),
    FullSpec(
        entity="project_permissions",
        path="/rest/api/3/permissions",
        pagination="none",
        explode=lambda r: _rows_from_mapping(r, "permissions"),
        key=lambda r: str(r.get("key")),
    ),
    FullSpec(
        entity="permission_schemes",
        path="/rest/api/3/permissionscheme",
        pagination="none",
        params={"expand": "all"},
        explode=lambda r: _rows_from_mapping(r, "permissionSchemes"),
        tolerate=(403,),
    ),
    FullSpec(
        entity="users",
        path="/rest/api/3/users/search",
        pagination="offset_list",
        page_size=200,
        key=lambda r: str(r.get("accountId")),
    ),
    # ------------------------------------------------------------- fan-out set
    FullSpec(
        entity="project_components",
        path="/rest/api/3/project/{projectIdOrKey}/component",
        fanout="projects",
        fanout_path_args=lambda p: {"projectIdOrKey": str(p["id"])},
        fanout_stamp=lambda p: {"_projectId": str(p["id"])},
        page_size=50,
        tolerate=(400, 403, 404),
    ),
    FullSpec(
        entity="version",
        path="/rest/api/3/project/{projectIdOrKey}/version",
        fanout="projects",
        fanout_path_args=lambda p: {"projectIdOrKey": str(p["id"])},
        fanout_stamp=lambda p: {"_projectId": str(p["id"])},
        page_size=50,
        tolerate=(400, 403, 404),
    ),
    FullSpec(
        entity="sprints",
        path="/rest/agile/1.0/board/{boardId}/sprint",
        fanout="boards",
        fanout_path_args=lambda b: {"boardId": str(b["id"])},
        fanout_stamp=lambda b: {"_boardId": str(b["id"])},
        page_size=50,
        tolerate=(400, 403, 404),
        comment="Grain is (sprint, board), not sprint: a sprint surfaced by two boards "
        "- copied boards, or overlapping JQL filters - lands once per board, so `id` is "
        "not unique. Deduplicate on `payload:originBoardId`. Boards that do not support "
        "sprints (most kanban) answer 400/404 and contribute nothing. See docs/pipeline.md.",
    ),
    FullSpec(
        entity="project_board",
        path="/rest/agile/1.0/board/{boardId}/configuration",
        pagination="none",
        fanout="boards",
        fanout_path_args=lambda b: {"boardId": str(b["id"])},
        fanout_stamp=lambda b: {
            "_boardId": str(b["id"]),
            "_projectId": str((b.get("location") or {}).get("projectId")),
            "_projectKey": (b.get("location") or {}).get("projectKey"),
        },
        explode=lambda r: [r] if isinstance(r, dict) else [],
        key=lambda r: f"{r.get('_projectId')}:{r.get('_boardId')}",
        tolerate=(400, 403, 404),
    ),
    FullSpec(
        entity="_project_roles",
        path="/rest/api/3/project/{projectIdOrKey}/role",
        pagination="none",
        fanout="projects",
        fanout_path_args=lambda p: {"projectIdOrKey": str(p["id"])},
        fanout_stamp=lambda p: {"_projectId": str(p["id"])},
        explode=lambda r: (
            [{"_roleId": url.rsplit("/", 1)[-1]} for url in r.values()]
            if isinstance(r, dict)
            else []
        ),
        collect=True,
        tolerate=(400, 403, 404),
        comment="internal: the (project, role) pairs that actually exist. Response is a "
        "{roleName: selfUrl} map, so the role id comes off the tail of the URL",
    ),
    FullSpec(
        entity="project_role_actor",
        path="/rest/api/3/project/{projectIdOrKey}/role/{roleId}",
        pagination="none",
        fanout="_project_roles",
        fanout_path_args=lambda pr: {
            "projectIdOrKey": pr["_projectId"],
            "roleId": pr["_roleId"],
        },
        fanout_stamp=lambda pr: {
            "_projectId": pr["_projectId"],
            "_roleId": pr["_roleId"],
        },
        explode=lambda r: (r.get("actors") or []) if isinstance(r, dict) else [],
        key=lambda r: f"{r.get('_projectId')}:{r.get('_roleId')}:{r.get('id')}",
        tolerate=(400, 403, 404),
    ),
    FullSpec(
        entity="security_level",
        path="/rest/api/3/issuesecurityschemes/{schemeId}",
        pagination="none",
        fanout="security_schemes",
        fanout_path_args=lambda s: {"schemeId": str(s["id"])},
        fanout_stamp=lambda s: {"_schemeId": str(s["id"])},
        explode=lambda r: (r.get("levels") or []) if isinstance(r, dict) else [],
        tolerate=(400, 403, 404),
    ),
    FullSpec(
        entity="user_group",
        path="/rest/api/3/group/member",
        fanout="_groups",
        fanout_params=lambda g: {"groupId": str(g["groupId"])},
        fanout_stamp=lambda g: {"_groupId": str(g["groupId"]), "_groupName": g.get("name")},
        params={"includeInactiveUsers": "true"},
        page_size=50,
        key=lambda r: f"{r.get('_groupId')}:{r.get('accountId')}",
        tolerate=(400, 403, 404),
        comment="one row per (group, member); groupId is injected as a query param",
    ),
]

#: entities whose rows are only needed for fan-out and are not published
INTERNAL_ENTITIES = {"_groups", "_project_roles"}

#: entities produced by the incremental extractor
INCREMENTAL_ENTITIES = (
    "issues",
    "issue_field_values",
    "issue_changelog",
    "issue_comments",
    "issue_links",
    "issue_watchers",
    "issue_worklogs",
)

#: entities the extractor lands but that are deliberately published no further
#: than the landing layer: a `raw_*` streaming table and nothing else - no
#: curated bronze table, no silver view.
#:
#: `audit_log` is here for three reasons. It needs a permission the rest of the
#: extractor does not (*Administer Jira*), so it is best-effort and frequently
#: empty - see `extract/audit.py`. Nothing joins to it: audit records are about
#: configuration and people, not issues, so it is not part of the issue spine
#: and not a dimension of it. And the questions people bring to it - "who
#: changed this permission scheme, and when" - are queries against the payload
#: rather than a projection worth freezing into columns.
#:
#: `00_raw.py` iterates ALL_ENTITIES, so a name listed here still gets its
#: landing table; `30_reference.py` and silver's `30_dimensions.py` iterate
#: SPECS and FULL_REFRESH_ENTITIES, so neither of them ever sees it.
RAW_ONLY_ENTITIES = ("audit_log",)

FULL_REFRESH_ENTITIES = tuple(s.entity for s in SPECS if s.entity not in INTERNAL_ENTITIES)

ALL_ENTITIES = INCREMENTAL_ENTITIES + FULL_REFRESH_ENTITIES + RAW_ONLY_ENTITIES
