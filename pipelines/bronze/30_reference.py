"""Reference / full-refresh entities.

Every run re-reads these endpoints in full, so "current" means "the rows from the
newest extractor run". That single rule makes deletes correct for all 22 tables:
a project, component, sprint or group that no longer comes back is simply absent
from the newest snapshot.

One projection per entity, not one shared projection
----------------------------------------------------
This file used to emit the same generic column list for all 22 tables - `id`,
`name`, `description`, the five fan-out foreign keys, and the whole object as
VARIANT. It was cheap to maintain and wrong in a way that got worse the more
people used it:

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

So each entity now names its own columns. `payload` is still on every table, and
is still the answer for anything not projected:

    SELECT project_key, payload:insight.totalIssueCount::bigint
    FROM   bronze.projects

Two conventions worth knowing before you read the lists:

* **Ids stay STRING; everything else is typed.** Booleans, timestamps, dates and
  counts are cast properly. It is only the keys that are deliberately left alone.
  Three reasons, below.
* **The grain is unchanged.** In particular `sprints` is still one row per
  *(sprint, board)*; see the caveat in docs/pipeline.md. `board_id` and
  `origin_board_id` are now real columns, which is what the de-duplication query
  there needs.

Why the keys are not BIGINT
---------------------------
**1. It is what the source says.** Jira returns most ids as JSON *strings*
(`"id": "10000"`), and `_key` is the extractor's `str(...)` of that. STRING is
the faithful representation; BIGINT is a conversion, and bronze is the layer that
does not convert.

**2. A uniform BIGINT rule is impossible here anyway.** Seven of the 22 keys are
not numbers and never will be. Four are natural string ids::

    issue_fields.field_id               'customfield_10014', 'summary'
    application_roles.application_role_key   'jira-software'
    project_permissions.permission_key  'BROWSE_PROJECTS'
    users.account_id                    '5b10a2844c20165700ede21g'

and three are composites the specs build out of the fan-out stamps, because the
row has no single natural key::

    project_board_key       '{projectId}:{boardId}'
    project_role_actor_key  '{projectId}:{roleId}:{actorId}'
    user_group_key          '{groupId}:{accountId}'

So "ids are BIGINT" would really mean "ids are BIGINT except the seven that are
not", which is worse than one rule that holds everywhere.

**3. `bronze.issues` is already STRING, and it is what you join to.** Every
foreign key on the spine comes out of `10_issues.py` as a string, because `v()`
defaults to `'string'`::

    try_variant_get(payload, '$.fields.project.id', 'string')  AS project_id
    try_variant_get(payload, '$.fields.status.id',  'string')  AS status_id

Same for `issue_type_id`, `priority_id`, `resolution_id`, `security_level_id`,
and `issue_id` itself (off `_key`). Matching that keeps the joins plain::

    -- as it is today
    SELECT i.issue_key, p.project_name, s.status_category_key, r.resolution_name
    FROM   bronze.issues      i
    JOIN   bronze.projects    p ON i.project_id    = p.project_id
    JOIN   bronze.status      s ON i.status_id     = s.status_id
    LEFT   JOIN bronze.resolutions r ON i.resolution_id = r.resolution_id;

    -- if the reference keys were BIGINT and issues stayed STRING
    SELECT i.issue_key, p.project_name, s.status_category_key, r.resolution_name
    FROM   bronze.issues      i
    JOIN   bronze.projects    p ON CAST(i.project_id    AS BIGINT) = p.project_id
    JOIN   bronze.status      s ON CAST(i.status_id     AS BIGINT) = s.status_id
    LEFT   JOIN bronze.resolutions r ON CAST(i.resolution_id AS BIGINT) = r.resolution_id;

The second form is not just uglier. A cast on the left of a join predicate is
easy to get wrong in the direction that silently returns nothing: `CAST` on a
non-numeric id yields NULL, and NULL never matches, so a typo'd or genuinely
non-numeric key drops rows instead of erroring. Casting the *other* way -
`p.project_id = CAST(i.project_id AS BIGINT)` inverted to
`CAST(p.project_id AS STRING) = i.project_id` - has the same problem in reverse,
because `'0010' <> '10'` even though `0010 = 10`.

The cost, and it is real: string ids sort lexicographically, so
`ORDER BY project_id` puts `'10000'` before `'9'`. Sort on a name, or cast in the
`ORDER BY` where you actually need numeric order::

    SELECT project_id, project_name FROM bronze.projects
    ORDER BY CAST(project_id AS BIGINT);

Do the conversion once, in silver, where the fact tables can be cast to match and
the whole layer is internally consistent - not here, where it would put a cast in
every downstream query against the spine.

Table naming
------------
Names are `{prefix}_<entity>_{suffix}` via `jira_lakehouse.naming.curated_namer`,
shared with `10_issues.py` and `20_issue_children.py` so the whole curated layer
renames together. The raw layer has its own, separate pair - see `naming.py` for
why they are not the same knob. All four parts are bundle variables and all four
are **empty by default**, so the published names are the bare entity names until
somebody changes that. Empty parts drop out along with their separator, so
`prefix=bronze` gives `bronze_projects`, not `bronze_projects_`.

The default is empty rather than something tidier for one reason: **changing
either curated knob renames every curated table at once, and LDP drops tables it
no longer defines.** The old names disappear from the schema on the next update
along with their data, and every dashboard and downstream query pointing at them
breaks. The tables themselves rebuild from `raw_*` with no Jira calls, so nothing
is unrecoverable, but treat it as a migration you schedule rather than a setting
you flip.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import max as sql_max

from jira_lakehouse.naming import curated_namer, raw_namer
from jira_lakehouse.specs import SPECS

# Two independent prefix/suffix pairs - curated and raw - all four empty by
# default, so out of the box the names are exactly the entity names. See the
# module docstring for what setting them costs.
table_name = curated_namer(spark)  # noqa: F821
raw_name = raw_namer(spark)  # noqa: F821

JIRA_TS = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"


def v(path: str, typ: str = "string") -> str:
    """VARIANT extraction. Shorthand equivalent: payload:projectTypeKey::string"""
    return f"try_variant_get(payload, '$.{path}', '{typ}')"


def vv(path: str) -> str:
    """Extract a sub-object and keep it as VARIANT (no lossy string cast)."""
    return f"try_variant_get(payload, '$.{path}')"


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
# full-refresh rather than a re-extraction, and what you read when a column is
# NULL and you need to know whether Jira sent anything at all.
TAIL = ["payload", "_extracted_at", "_seq", "_run_id"]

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
        # appears on several boards, which is why the grain here is
        # (sprint, board) - see docs/pipeline.md.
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
        # no raw table of their own, so they stay VARIANT and get exploded at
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
        # bronze.issues.security_level_id joins here: this is what makes an issue
        # invisible to some users.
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
    "30_reference.py to promote the fields you use."
)


def define_reference(entity: str, cols: list[str], note: str) -> None:
    """Factory so each closure captures its own entity (see LDP for-loop caveat)."""

    @dp.materialized_view(
        # The table may be renamed by the prefix/suffix; the comment always names
        # the Jira entity, which is the thing that does not move.
        name=table_name(entity),
        comment=f"Jira `{entity}` as of the latest extractor run. {note}".strip(),
    )
    def _ref(e: str = entity, c: list[str] = cols):
        raw = spark.read.table(raw_name(e))  # noqa: F821
        # Whole-table max: these entities are re-extracted in full every run.
        newest = raw.groupBy().agg(sql_max("_seq").alias("_seq"))
        return raw.join(newest, ["_seq"], "inner").selectExpr(*c)


for _spec in SPECS:
    if _spec.entity.startswith("_"):
        continue  # internal fan-out helper, not published
    _cols = REFERENCE.get(_spec.entity)
    define_reference(
        _spec.entity,
        _cols or GENERIC_COLS,
        _spec.comment if _cols else f"{GENERIC_NOTE} {_spec.comment}",
    )

# The opposite mistake: a projection for an entity the extractor no longer
# produces. There is no raw table behind it, so it would fail the whole graph on
# a name nobody recognises. Fail here instead, where the message says what to
# delete.
_published = {s.entity for s in SPECS if not s.entity.startswith("_")}
_orphans = sorted(set(REFERENCE) - _published)
if _orphans:
    raise ValueError(
        f"REFERENCE projects {_orphans}, which jira_lakehouse.specs no longer extracts. "
        "Remove the entries, or restore the FullSpec."
    )
