"""One projection per reference entity: the 22 dimension views' column lists.

Everything in `jira_lakehouse.specs` that is re-read in full every run lands in
bronze as a VARIANT payload and surfaces in silver as `silver_<entity>` - a
dimension with real columns. This module is what those columns are.

One projection per entity, not one shared projection
----------------------------------------------------
There used to be a single generic column list for all 22 tables - `id`, `name`,
`description`, the five fan-out foreign keys, and the whole object as VARIANT. It
was cheap to maintain and wrong in a way that got worse the more people used it:

* **The fan-out keys only mean something on four tables.** `_projectId`,
  `_boardId`, `_roleId`, `_groupId` and `_schemeId` are stamps the extractor
  writes onto rows fetched from a per-parent endpoint, because the response body
  frequently does not say which parent it came from - a `/group/member` row is a
  plain user object with no group field anywhere on it. They are load-bearing on
  `user_group`, `project_role_actor`, `sprints` and `project_board`, and NULL on
  the other eighteen tables, which all carried five empty columns.
* **`name` was NULL on the person-shaped tables.** Jira's GDPR migration removed
  `name`/`username` from user objects, so `users`, `user_group` and
  `project_role_actor` had a silently-empty column where the answer was
  `displayName` all along.
* **Everything else was stringly-typed or hidden.** `projectTypeKey`,
  `hierarchyLevel`, `statusCategory`, `schema.type` and the licence seat counts
  are none of `id`/`name`/`description`, so none of them survived.

So each entity names its own columns. `payload` is still on every table, and is
still the answer for anything not projected::

    SELECT project_key, payload:insight.totalIssueCount::bigint
    FROM   silver_projects

Two conventions worth knowing before you read the lists:

* **Ids stay STRING; everything else is typed.** Booleans, timestamps, dates and
  counts are cast properly. It is only the keys that are deliberately left alone.
  Three reasons, below.
* **The grain is what Jira returned.** In particular the `sprints` projection is
  one row per *(sprint, board)*; `30_dimensions.py` is where that gets collapsed
  to one row per sprint, and `board_id` / `origin_board_id` being real columns is
  what the de-duplication there needs.

Why the keys are not BIGINT
---------------------------
**1. It is what the source says.** Jira returns most ids as JSON *strings*
(`"id": "10000"`), and `_key` is the extractor's `str(...)` of that. STRING is
the faithful representation.

**2. A uniform BIGINT rule is impossible here anyway.** Seven of the 22 keys are
not numbers and never will be. Four are natural string ids::

    issue_fields.field_id                    'customfield_10014', 'summary'
    application_roles.application_role_key    'jira-software'
    project_permissions.permission_key       'BROWSE_PROJECTS'
    users.account_id                         '5b10a2844c20165700ede21g'

and three are composites the specs build out of the fan-out stamps, because the
row has no single natural key::

    project_board_key       '{projectId}:{boardId}'
    project_role_actor_key  '{projectId}:{roleId}:{actorId}'
    user_group_key          '{groupId}:{accountId}'

So "ids are BIGINT" would really mean "ids are BIGINT except the seven that are
not", which is worse than one rule that holds everywhere.

**3. `silver_issue_current` is already STRING, and it is what you join to.** Every
foreign key on the issue spine comes out of `schema.SYSTEM_COLUMNS` as a string,
because `_v()` defaults to `'string'`::

    try_variant_get(payload, '$.fields.project.id', 'string')  AS project_id
    try_variant_get(payload, '$.fields.status.id',  'string')  AS status_id

Same for `issue_type_id`, `priority_id`, `resolution_id`, `security_level_id`,
and `issue_id` itself (off `_key`). Matching that keeps the joins plain::

    -- as it is today
    SELECT i.issue_key, p.project_name, s.status_category_key, r.resolution_name
    FROM   silver_issue_current i
    JOIN   silver_projects      p ON i.project_id    = p.project_id
    JOIN   silver_status        s ON i.status_id     = s.status_id
    LEFT   JOIN silver_resolutions r ON i.resolution_id = r.resolution_id;

    -- if the reference keys were BIGINT and the issue tables stayed STRING
    JOIN   silver_projects p ON CAST(i.project_id AS BIGINT) = p.project_id

The second form is not just uglier. A cast on the left of a join predicate is
easy to get wrong in the direction that silently returns nothing: `CAST` on a
non-numeric id yields NULL, and NULL never matches, so a typo'd or genuinely
non-numeric key drops rows instead of erroring. Casting the *other* way -
`CAST(p.project_id AS STRING) = i.project_id` - has the same problem in reverse,
because `'0010' <> '10'` even though `0010 = 10`.

The cost, and it is real: string ids sort lexicographically, so
`ORDER BY project_id` puts `'10000'` before `'9'`. Sort on a name, or cast in the
`ORDER BY` where you actually need numeric order::

    SELECT project_id, project_name FROM silver_projects
    ORDER BY CAST(project_id AS BIGINT);

Do the conversion once, in gold, where the fact tables can be cast to match and
the whole layer is internally consistent - not here, where it would put a cast in
every query that joins a dimension to the issue spine.
"""

from __future__ import annotations

from ..specs import SPECS
from ..variant import JIRA_TS, v, vv
from .schema import SNAPSHOT_TAIL


def ts(path: str) -> str:
    """Parse a Jira timestamp, tolerating both offset spellings.

    The issue endpoints are consistent about `+0800`, which is what JIRA_TS
    matches. The Agile and reference endpoints are not: sprint dates come back as
    `+10:00` or `Z` depending on the field and the site, and neither matches
    JIRA_TS - they would parse to NULL, which reads as "this sprint has no end
    date" rather than as a parse failure. The ISO-8601 fallback covers both.
    """
    s = v(path)
    return f'coalesce(try_to_timestamp({s}, "{JIRA_TS}"), try_to_timestamp({s}))'


def dt(path: str) -> str:
    """A plain `yyyy-MM-dd` field with no time component (version dates)."""
    return f"try_to_date({v(path)})"


def has(path: str) -> str:
    return f"({v(path)}) IS NOT NULL"


# `payload` is kept on every table: it is what makes a projection change a
# refresh rather than a re-extraction, and what you read when a column is NULL
# and you need to know whether Jira sent anything at all. The same tail the
# per-issue children and the audit log end with - `schema.SNAPSHOT_TAIL` - so the
# whole snapshot half of silver ends the same way.
TAIL = list(SNAPSHOT_TAIL)

# `statusCategory` has two shapes across the reference endpoints, and the object
# form has to be probed first: casting a VARIANT *object* to string yields its
# JSON text rather than NULL, so the string form must be the fallback, never the
# first branch of the coalesce.
STATUS_CATEGORY_SOURCE = f"coalesce({v('statusCategory.key')}, {v('statusCategory')})"

# /rest/api/3/statuses/search reports the category as TODO / IN_PROGRESS / DONE.
# /rest/api/3/statuscategory - the table you would join to - keys the very same
# four categories as new / indeterminate / done. Two vocabularies for one
# concept, so the raw value joins to nothing. Normalise onto the statuscategory
# vocabulary and keep the source value next to it.
STATUS_CATEGORY_KEY = f"""CASE upper({STATUS_CATEGORY_SOURCE})
        WHEN 'TODO'          THEN 'new'
        WHEN 'NEW'           THEN 'new'
        WHEN 'IN_PROGRESS'   THEN 'indeterminate'
        WHEN 'INDETERMINATE' THEN 'indeterminate'
        WHEN 'DONE'          THEN 'done'
        WHEN 'UNDEFINED'     THEN 'undefined'
        ELSE NULL
    END"""


REFERENCE: dict[str, list[str]] = {
    # ------------------------------------------------------------- structure
    "projects": [
        "_key                                         AS project_id",
        f"{v('key')}                                  AS project_key",
        f"{v('name')}                                 AS project_name",
        f"{v('description')}                          AS project_description",
        f"{v('projectTypeKey')}                       AS project_type_key",
        # classic vs next-gen; decides whether schemes and roles are shared.
        f"{v('style')}                                AS project_style",
        f"{v('simplified', 'boolean')}                AS is_simplified",
        f"{v('isPrivate', 'boolean')}                 AS is_private",
        # The extractor passes status=live,archived, so archived projects are
        # present rather than looking deleted. This is how you tell them apart.
        f"{v('archived', 'boolean')}                  AS is_archived",
        f"{v('archivedBy.accountId')}                 AS archived_by_account_id",
        f"{v('projectCategory.id')}                   AS project_category_id",
        f"{v('projectCategory.name')}                 AS project_category_name",
        f"{v('lead.accountId')}                       AS lead_account_id",
        f"{v('lead.displayName')}                     AS lead_display_name",
        f"{v('lead.active', 'boolean')}               AS lead_is_active",
        f"{v('assigneeType')}                         AS default_assignee_type",
        f"{v('url')}                                  AS project_url",
        f"{v('uuid')}                                 AS project_uuid",
        # expand=insight; absent on some plans, so nullable by design.
        f"{v('insight.totalIssueCount', 'bigint')}    AS insight_issue_count",
        f"{ts('insight.lastIssueUpdateTime')}         AS insight_last_issue_update_at",
        *TAIL,
    ],
    "boards": [
        "_key                                         AS board_id",
        f"{v('name')}                                 AS board_name",
        f"{v('type')}                                 AS board_type",
        # `location` is absent for boards backed by a saved filter rather than
        # scoped to a project, so all five columns are legitimately nullable.
        f"{v('location.projectId')}                   AS project_id",
        f"{v('location.projectKey')}                  AS project_key",
        f"{v('location.projectName')}                 AS project_name",
        f"{v('location.projectTypeKey')}              AS project_type_key",
        f"{v('location.type')}                        AS location_type",
        f"{v('self')}                                 AS board_url",
        *TAIL,
    ],
    "sprints": [
        "_key                                         AS sprint_id",
        f"{v('name')}                                 AS sprint_name",
        f"{v('state')}                                AS sprint_state",
        f"{v('goal')}                                 AS sprint_goal",
        # _boardId is the board that returned this row; originBoardId is the
        # board the sprint was created on. They differ exactly when a sprint
        # appears on several boards, which is why the grain landed here is
        # (sprint, board) - see 30_dimensions.py, which collapses it.
        f"{v('_boardId')}                             AS board_id",
        f"{v('originBoardId')}                        AS origin_board_id",
        f"{ts('startDate')}                           AS start_at",
        f"{ts('endDate')}                             AS end_at",
        f"{ts('completeDate')}                        AS complete_at",
        f"{ts('activatedDate')}                       AS activated_at",
        *TAIL,
    ],
    "project_board": [
        # Keyed {projectId}:{boardId} by the spec, both halves from stamps.
        "_key                                         AS project_board_key",
        f"{v('_boardId')}                             AS board_id",
        f"{v('_projectId')}                           AS project_id",
        f"{v('_projectKey')}                          AS project_key",
        f"{v('name')}                                 AS board_name",
        f"{v('type')}                                 AS board_type",
        f"{v('filter.id')}                            AS filter_id",
        f"{v('subQuery.query')}                       AS sub_query_jql",
        f"{v('columnConfig.constraintType')}          AS column_constraint_type",
        f"size({v('columnConfig.columns', 'array<variant>')}) AS column_count",
        # Column names and the statuses mapped into each: genuinely nested, and
        # the shape people want to explode rather than flatten.
        f"{vv('columnConfig.columns')}                AS board_columns",
        f"{v('estimation.type')}                      AS estimation_type",
        f"{v('estimation.field.fieldId')}             AS estimation_field_id",
        f"{v('estimation.field.displayName')}         AS estimation_field_name",
        f"{v('ranking.rankCustomFieldId')}            AS rank_custom_field_id",
        *TAIL,
    ],
    "project_components": [
        "_key                                         AS component_id",
        f"{v('name')}                                 AS component_name",
        f"{v('description')}                          AS component_description",
        f"{v('_projectId')}                           AS project_id",
        f"{v('project')}                              AS project_key",
        f"{v('lead.accountId')}                       AS lead_account_id",
        f"{v('lead.displayName')}                     AS lead_display_name",
        f"{v('assigneeType')}                         AS assignee_type",
        f"{v('assignee.accountId')}                   AS assignee_account_id",
        f"{v('realAssigneeType')}                     AS real_assignee_type",
        f"{v('realAssignee.accountId')}               AS real_assignee_account_id",
        f"{v('isAssigneeTypeValid', 'boolean')}       AS is_assignee_type_valid",
        *TAIL,
    ],
    "version": [
        "_key                                         AS version_id",
        f"{v('name')}                                 AS version_name",
        f"{v('description')}                          AS version_description",
        # projectId is on the payload, _projectId is the fan-out stamp; they
        # agree, and the stamp is the one we control.
        f"coalesce({v('projectId')}, {v('_projectId')}) AS project_id",
        f"{v('archived', 'boolean')}                  AS is_archived",
        f"{v('released', 'boolean')}                  AS is_released",
        f"{v('overdue', 'boolean')}                   AS is_overdue",
        # Dates, not instants: Jira stores these without a time component.
        f"{dt('startDate')}                           AS start_date",
        f"{dt('releaseDate')}                         AS release_date",
        *TAIL,
    ],
    # ------------------------------------------------------------ issue meta
    "issue_types": [
        "_key                                         AS issue_type_id",
        f"{v('name')}                                 AS issue_type_name",
        f"{v('description')}                          AS issue_type_description",
        f"{v('subtask', 'boolean')}                   AS is_subtask",
        # The reliable ordering: -1 sub-task, 0 standard, 1+ epic and above.
        f"{v('hierarchyLevel', 'int')}                AS hierarchy_level",
        f"{v('scope.type')}                           AS scope_type",
        f"{v('scope.project.id')}                     AS scope_project_id",
        f"{has('scope.project.id')}                   AS is_project_scoped",
        f"{v('entityId')}                             AS entity_id",
        *TAIL,
    ],
    "issue_fields": [
        # String key, not a number: system fields are named (`summary`).
        "_key                                         AS field_id",
        f"{v('key')}                                  AS field_key",
        f"{v('name')}                                 AS field_name",
        f"{v('custom', 'boolean')}                    AS is_custom",
        f"{v('orderable', 'boolean')}                 AS is_orderable",
        f"{v('navigable', 'boolean')}                 AS is_navigable",
        f"{v('searchable', 'boolean')}                AS is_searchable",
        f"{v('schema.type')}                          AS field_type",
        f"{v('schema.items')}                         AS field_item_type",
        f"{v('schema.system')}                        AS system_field_name",
        f"{v('schema.custom')}                        AS custom_field_type",
        f"{v('schema.customId', 'bigint')}            AS custom_field_number",
        f"{v('clauseNames', 'array<string>')}         AS jql_clause_names",
        f"{v('scope.type')}                           AS scope_type",
        f"{v('scope.project.id')}                     AS scope_project_id",
        *TAIL,
    ],
    "status": [
        "_key                                         AS status_id",
        f"{v('name')}                                 AS status_name",
        f"{v('description')}                          AS status_description",
        f"{STATUS_CATEGORY_KEY}                       AS status_category_key",
        f"{STATUS_CATEGORY_SOURCE}                    AS status_category_source",
        f"{v('statusCategory.name')}                  AS status_category_name",
        f"{v('scope.type')}                           AS scope_type",
        f"{v('scope.project.id')}                     AS scope_project_id",
        f"{has('scope.project.id')}                   AS is_project_scoped",
        *TAIL,
    ],
    "status_category": [
        "_key                                         AS status_category_id",
        f"{v('key')}                                  AS status_category_key",
        f"{v('name')}                                 AS status_category_name",
        f"{v('colorName')}                            AS color_name",
        *TAIL,
    ],
    "priority": [
        "_key                                         AS priority_id",
        f"{v('name')}                                 AS priority_name",
        f"{v('description')}                          AS priority_description",
        f"{v('isDefault', 'boolean')}                 AS is_default",
        f"{v('statusColor')}                          AS status_color",
        *TAIL,
    ],
    "resolutions": [
        # A NULL resolution on an issue means unresolved; there is no row here
        # for that, so join LEFT.
        "_key                                         AS resolution_id",
        f"{v('name')}                                 AS resolution_name",
        f"{v('description')}                          AS resolution_description",
        f"{v('isDefault', 'boolean')}                 AS is_default",
        *TAIL,
    ],
    "project_categories": [
        "_key                                         AS project_category_id",
        f"{v('name')}                                 AS project_category_name",
        f"{v('description')}                          AS project_category_description",
        *TAIL,
    ],
    # ------------------------------------------------------- people & access
    "users": [
        # accountId is the only stable user key. GDPR removed `name`/`username`
        # from the user object, displayName and emailAddress may be redacted by
        # privacy settings, and a deleted account returns a placeholder rather
        # than disappearing.
        "_key                                         AS account_id",
        f"{v('displayName')}                          AS display_name",
        f"{v('emailAddress')}                         AS email_address",
        f"{v('accountType')}                          AS account_type",
        f"{v('active', 'boolean')}                    AS is_active",
        f"{v('locale')}                               AS locale",
        f"{v('timeZone')}                             AS time_zone",
        *TAIL,
    ],
    "user_group": [
        # The group is knowable *only* from the stamps: a /group/member row is a
        # plain user object with no group field anywhere on it.
        "_key                                         AS user_group_key",
        f"{v('_groupId')}                             AS group_id",
        f"{v('_groupName')}                           AS group_name",
        f"{v('accountId')}                            AS account_id",
        f"{v('displayName')}                          AS display_name",
        f"{v('emailAddress')}                         AS email_address",
        f"{v('accountType')}                          AS account_type",
        # Inactive members are included (includeInactiveUsers=true), so filter
        # on this for current staff.
        f"{v('active', 'boolean')}                    AS is_active",
        *TAIL,
    ],
    "project_roles": [
        "_key                                         AS role_id",
        f"{v('name')}                                 AS role_name",
        f"{v('description')}                          AS role_description",
        f"{v('scope.type')}                           AS scope_type",
        f"{v('scope.project.id')}                     AS scope_project_id",
        f"{has('scope.project.id')}                   AS is_project_scoped",
        *TAIL,
    ],
    "project_role_actor": [
        # Keyed {projectId}:{roleId}:{actorId}. Like user_group, the row itself
        # is a bare actor object - project and role come from the stamps.
        "_key                                         AS project_role_actor_key",
        f"{v('_projectId')}                           AS project_id",
        f"{v('_roleId')}                              AS role_id",
        f"{v('id')}                                   AS actor_id",
        f"{v('type')}                                 AS actor_type",
        # RoleActor.name is deprecated and GDPR-stripped for user actors, so it
        # is populated for groups and empty for people. displayName is the only
        # field populated for both.
        f"{v('displayName')}                          AS actor_display_name",
        f"{v('actorUser.accountId')}                  AS account_id",
        f"{v('actorGroup.groupId')}                   AS group_id",
        f"coalesce({v('actorGroup.name')}, {v('actorGroup.displayName')}) AS group_name",
        f"{has('actorUser.accountId')}                AS is_user_actor",
        f"{has('actorGroup.groupId')}                 AS is_group_actor",
        *TAIL,
    ],
    "application_roles": [
        "_key                                         AS application_role_key",
        f"{v('name')}                                 AS application_role_name",
        f"{v('defined', 'boolean')}                   AS is_defined",
        # The licence-usage report, such as it is.
        f"{v('numberOfSeats', 'int')}                 AS number_of_seats",
        f"{v('remainingSeats', 'int')}                AS remaining_seats",
        f"{v('userCount', 'int')}                     AS user_count",
        f"{v('userCountDescription')}                 AS user_count_description",
        f"{v('hasUnlimitedSeats', 'boolean')}         AS has_unlimited_seats",
        f"{v('selectedByDefault', 'boolean')}         AS is_selected_by_default",
        f"{v('platform', 'boolean')}                  AS is_platform",
        f"{v('groups', 'array<string>')}              AS group_names",
        f"{v('defaultGroups', 'array<string>')}       AS default_group_names",
        *TAIL,
    ],
    "project_permissions": [
        # Keyed on the string key (BROWSE_PROJECTS), not a number.
        "_key                                         AS permission_key",
        f"{v('name')}                                 AS permission_name",
        f"{v('type')}                                 AS permission_type",
        f"{v('description')}                          AS permission_description",
        *TAIL,
    ],
    "permission_schemes": [
        "_key                                         AS permission_scheme_id",
        f"{v('name')}                                 AS permission_scheme_name",
        f"{v('description')}                          AS permission_scheme_description",
        # expand=all returns the grants inline. They are a child collection with
        # no landing table of their own, so they stay VARIANT and get exploded at
        # query time; the count is the flat summary.
        f"size({v('permissions', 'array<variant>')})  AS permission_grant_count",
        f"{vv('permissions')}                         AS permission_grants",
        *TAIL,
    ],
    "security_schemes": [
        "_key                                         AS security_scheme_id",
        f"{v('name')}                                 AS security_scheme_name",
        f"{v('description')}                          AS security_scheme_description",
        f"{v('defaultSecurityLevelId')}               AS default_security_level_id",
        *TAIL,
    ],
    "security_level": [
        # silver_issue_current.security_level_id joins here: this is what makes an
        # issue invisible to some users.
        "_key                                         AS security_level_id",
        f"{v('name')}                                 AS security_level_name",
        f"{v('description')}                          AS security_level_description",
        f"coalesce({v('issueSecuritySchemeId')}, {v('_schemeId')}) AS security_scheme_id",
        f"{v('isDefault', 'boolean')}                 AS is_default",
        *TAIL,
    ],
}


# A new FullSpec should still be one dict entry and nothing else. An entity with
# no projection yet falls back to the old generic shape rather than vanishing -
# a degraded table beats a table that quietly never appears - and says so in its
# comment.
GENERIC_COLS = [
    "_key                                             AS id",
    f"coalesce({v('name')}, {v('displayName')})       AS name",
    f"{v('description')}                              AS description",
    f"{v('_projectId')}                               AS project_id",
    f"{v('_projectKey')}                              AS project_key",
    f"{v('_boardId')}                                 AS board_id",
    f"{v('_roleId')}                                  AS role_id",
    f"{v('_groupId')}                                 AS group_id",
    f"{v('_groupName')}                               AS group_name",
    f"{v('_schemeId')}                                AS scheme_id",
    *TAIL,
]

GENERIC_NOTE = (
    "No entity-specific projection yet, so this is the generic id/name/description "
    "shape; read `payload` for anything else, and add a REFERENCE entry in "
    "jira_lakehouse/silver/reference.py to promote the fields you use."
)


def projection(entity: str) -> tuple[list[str], str]:
    """`(columns, note)` for one reference entity, generic shape if none is named."""
    columns = REFERENCE.get(entity)
    if columns is None:
        return GENERIC_COLS, GENERIC_NOTE
    return columns, ""


#: The published reference entities, in registry order. Internal fan-out helpers
#: (`_groups`, `_project_roles`) are collected for their parents' sake and never
#: reach a table, here or in bronze.
PUBLISHED_ENTITIES = tuple(s.entity for s in SPECS if not s.entity.startswith("_"))

#: `entity -> the comment the FullSpec carries`, for the dimension view's own.
SPEC_COMMENTS = {s.entity: s.comment for s in SPECS}

# The opposite mistake to a missing projection: a projection for an entity the
# extractor no longer produces. There is no bronze table behind it, so it would
# fail the whole graph on a name nobody recognises. Fail at import instead, where
# the message says what to delete. Same reasoning as the provenance check in
# `schema.py` - this is a mistake in the code, not in somebody's configuration,
# and there is no degraded mode better than saying so.
_ORPHANS = sorted(set(REFERENCE) - set(PUBLISHED_ENTITIES))
if _ORPHANS:
    raise ValueError(
        f"REFERENCE projects {_ORPHANS}, which jira_lakehouse.specs no longer extracts. "
        "Remove the entries, or restore the FullSpec."
    )


__all__ = [
    "GENERIC_COLS",
    "GENERIC_NOTE",
    "PUBLISHED_ENTITIES",
    "REFERENCE",
    "SPEC_COMMENTS",
    "STATUS_CATEGORY_KEY",
    "STATUS_CATEGORY_SOURCE",
    "TAIL",
    "dt",
    "has",
    "projection",
    "ts",
]
