"""Silver dimensions from daily full snapshots.

This is the one place where "absent means deleted" is safe, and it is safe
precisely because the snapshot is complete and authoritative rather than a
filtered query. That distinction is why issue deletion needs the elaborate
sweep-and-probe machinery and dimensions do not.

The guard that remains: a *failed* snapshot must not be mistaken for an empty
one, so each flow only processes snapshots that produced rows. Here that guard
is structural rather than a filter - see `latest_snapshot`.

Reads `bronze.raw_*` directly, not `bronze.<entity>`
----------------------------------------------------
The bronze reference views (`30_reference.py`) are deliberately generic: `id`,
`name`, `description`, the fan-out foreign keys, and the whole object as
VARIANT. That is the right trade-off for a replay/lookup layer and the wrong one
for a dimension. Going back to `raw_*` costs nothing - it is the same
`max(_seq)` scan - and buys three things the bronze view cannot give us:

1. **Typed columns.** `bigint` ids, real `timestamp`s and `boolean`s, instead of
   everything stringly-typed or buried in VARIANT.
2. **Fields the generic projection drops.** `projectTypeKey`, `hierarchyLevel`,
   `statusCategory`, `schema.type`, seat counts - none of them are `name` or
   `description`, so none of them survive `REFERENCE_COLS`.
3. **Grain fixes.** `bronze.sprints` is one row per *(sprint, board)*; a
   dimension has to be one row per sprint. See `_one_row_per_sprint`.

It also keeps silver independent of bronze's projection choices: changing
`REFERENCE_COLS` cannot silently change a dimension.

Table naming
------------
Every table is named `{prefix}_<entity>_{suffix}`, both parts configurable
(`jira.silver_table_prefix` / `jira.silver_table_suffix`, defaults `dim` and
empty). Empty parts drop out along with their separator, so the defaults give
`dim_projects`, and clearing the prefix gives plain `projects`.
"""

from collections.abc import Callable

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import max as sql_max

from jira_bronze.naming import compose
from jira_bronze.specs import FULL_REFRESH_ENTITIES

CATALOG = spark.conf.get("jira.catalog")  # noqa: F821 - injected by the pipeline
BRONZE = f"{CATALOG}.{spark.conf.get('jira.bronze_schema')}"  # noqa: F821
PREFIX = spark.conf.get("jira.silver_table_prefix", "dim")  # noqa: F821
SUFFIX = spark.conf.get("jira.silver_table_suffix", "")  # noqa: F821


def table_name(entity: str) -> str:
    """`{prefix}_<entity>_{suffix}`; see jira_bronze.naming.compose."""
    return compose(PREFIX, entity, SUFFIX)


def latest_snapshot(entity: str) -> DataFrame:
    """Most recent complete snapshot for an entity.

    The full-refresh extractor re-reads these endpoints in their entirety every
    run and stamps every row of that run with the same `_seq`, so "the current
    state" is exactly "the rows carrying the highest `_seq` we hold".

    Two notes on why this is a join to `max(_seq)` and not a collected scalar:

    * A run that produced **no** rows for this entity contributes no `_seq` at
      all, so `max(_seq)` cannot select it. That is the failed-vs-empty guard,
      and it holds without a filter - the failure mode a filter would have to
      catch is unrepresentable. (The extractor logs a warning in that case; see
      `extract_full._report_refusals`.)
    * `.collect()` here would execute a query while the pipeline graph is being
      built rather than when the flow runs, and would hand back `None` on an
      empty table, silently filtering everything away.
    """
    raw = spark.read.table(f"{BRONZE}.raw_{entity}")  # noqa: F821
    # Whole-table max: these entities are re-extracted in full every run.
    newest = raw.groupBy().agg(sql_max("_seq").alias("_seq"))
    return raw.join(newest, ["_seq"], "inner")


# ---------------------------------------------------------------------------
# VARIANT extraction helpers. Same idiom as 10_issues.py / 20_issue_children.py.
# ---------------------------------------------------------------------------

# Jira renders timestamps in the API user's timezone with a +HHMM offset,
# e.g. 2026-07-30T09:15:22.123+0800.
JIRA_TS = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"


def v(path: str, typ: str = "string") -> str:
    """VARIANT extraction. Shorthand equivalent: payload:projectTypeKey::string"""
    return f"try_variant_get(payload, '$.{path}', '{typ}')"


def vv(path: str) -> str:
    """Extract a sub-object and keep it as VARIANT (no lossy string cast)."""
    return f"try_variant_get(payload, '$.{path}')"


def ts(path: str) -> str:
    """Parse a Jira timestamp, tolerating both offset spellings.

    The issue endpoints are consistent about `+0800`, which is what `JIRA_TS`
    matches. The Agile and reference endpoints are not: sprint dates come back
    as `+10:00` or `Z` depending on the field and the site, and those do not
    match `JIRA_TS` - they would parse to NULL, which looks exactly like "this
    sprint has no end date". The ISO-8601 fallback covers both.
    """
    s = v(path)
    return f"coalesce(try_to_timestamp({s}, \"{JIRA_TS}\"), try_to_timestamp({s}))"


def dt(path: str) -> str:
    """A plain `yyyy-MM-dd` date field (version start/release dates)."""
    return f"try_to_date({v(path)})"


def flag(expr: str) -> str:
    return f"({expr}) IS NOT NULL"


# Provenance, on every dimension. `snapshot_date` is the analytic column;
# `snapshot_run_id` is what you quote in a support ticket.
SNAPSHOT_COLS = [
    "to_date(_extracted_at)  AS snapshot_date",
    "_extracted_at           AS snapshot_extracted_at",
    "_run_id                 AS snapshot_run_id",
    "_seq                    AS snapshot_seq",
]

# `statusCategory` has two shapes across the reference endpoints, and the object
# form has to be probed first: casting a VARIANT *object* to string yields its
# JSON text rather than NULL, so the string form must be the fallback, never the
# first branch of the coalesce.
STATUS_CATEGORY_RAW = f"coalesce({v('statusCategory.key')}, {v('statusCategory')})"

# /rest/api/3/statuses/search reports the category as TODO / IN_PROGRESS / DONE.
# /rest/api/3/statuscategory - the table you would join to - keys the very same
# categories as new / indeterminate / done. Two vocabularies for one concept, so
# the raw value does not join to anything. Normalise onto the statuscategory
# vocabulary and keep the source value beside it.
STATUS_CATEGORY_KEY = f"""CASE upper({STATUS_CATEGORY_RAW})
        WHEN 'TODO'          THEN 'new'
        WHEN 'NEW'           THEN 'new'
        WHEN 'IN_PROGRESS'   THEN 'indeterminate'
        WHEN 'INDETERMINATE' THEN 'indeterminate'
        WHEN 'DONE'          THEN 'done'
        WHEN 'UNDEFINED'     THEN 'undefined'
        ELSE NULL
    END"""


# ---------------------------------------------------------------------------
# The registry. One entry per full-refresh entity in jira_bronze.specs.
# ---------------------------------------------------------------------------

DIMENSIONS: dict[str, dict] = {
    # ------------------------------------------------------------- structure
    "projects": {
        "comment": "One row per Jira project visible to the ingestion token, "
                   "including archived ones - the extractor passes "
                   "status=live,archived so archiving is never read as a delete.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS project_id",
            f"{v('key')}                                 AS project_key",
            f"{v('name')}                                AS project_name",
            f"{v('description')}                         AS project_description",
            f"{v('projectTypeKey')}                      AS project_type_key",
            # classic vs next-gen; drives whether roles and schemes are shared.
            f"{v('style')}                               AS project_style",
            f"{v('simplified', 'boolean')}               AS is_simplified",
            f"{v('isPrivate', 'boolean')}                AS is_private",
            f"{v('archived', 'boolean')}                 AS is_archived",
            f"{v('archivedBy.accountId')}                AS archived_by_account_id",
            f"CAST({v('projectCategory.id')} AS BIGINT)  AS project_category_id",
            f"{v('projectCategory.name')}                AS project_category_name",
            f"{v('lead.accountId')}                      AS lead_account_id",
            f"{v('lead.displayName')}                    AS lead_display_name",
            f"{v('lead.active', 'boolean')}              AS lead_is_active",
            f"{v('assigneeType')}                        AS default_assignee_type",
            f"{v('url')}                                 AS project_url",
            f"{v('uuid')}                                AS project_uuid",
            # expand=insight; absent on some plans, so nullable by design.
            f"{v('insight.totalIssueCount', 'bigint')}   AS insight_issue_count",
            f"{ts('insight.lastIssueUpdateTime')}        AS insight_last_issue_update_utc",
            *SNAPSHOT_COLS,
        ],
    },
    "boards": {
        "comment": "Agile boards. `location` is the project a board is scoped to; "
                   "it is absent for boards on a saved filter rather than a project.",
        "cols": [
            "CAST(_key AS BIGINT)                          AS board_id",
            f"{v('name')}                                  AS board_name",
            f"{v('type')}                                  AS board_type",
            f"CAST({v('location.projectId')} AS BIGINT)    AS project_id",
            f"{v('location.projectKey')}                   AS project_key",
            f"{v('location.projectName')}                  AS project_name",
            f"{v('location.projectTypeKey')}               AS project_type_key",
            f"{v('location.type')}                         AS location_type",
            f"{v('self')}                                  AS board_url",
            *SNAPSHOT_COLS,
        ],
    },
    "project_board": {
        "comment": "Board configuration, joined to the project it belongs to. One row "
                   "per (project, board): the column layout, the backing filter and "
                   "which custom field carries the estimate.",
        "cols": [
            "_key                                            AS project_board_key",
            f"CAST({v('_boardId')} AS BIGINT)                 AS board_id",
            f"CAST({v('_projectId')} AS BIGINT)               AS project_id",
            f"{v('_projectKey')}                              AS project_key",
            f"{v('name')}                                     AS board_name",
            f"{v('type')}                                     AS board_type",
            f"CAST({v('filter.id')} AS BIGINT)                AS filter_id",
            f"{v('subQuery.query')}                           AS sub_query_jql",
            f"{v('columnConfig.constraintType')}              AS column_constraint_type",
            f"size({v('columnConfig.columns', 'array<variant>')}) AS column_count",
            # Column names + their mapped statuses; genuinely nested, kept whole.
            f"{vv('columnConfig.columns')}                    AS columns_variant",
            f"{v('estimation.type')}                          AS estimation_type",
            f"{v('estimation.field.fieldId')}                 AS estimation_field_id",
            f"{v('estimation.field.displayName')}             AS estimation_field_name",
            f"{v('ranking.rankCustomFieldId', 'bigint')}      AS rank_custom_field_id",
            *SNAPSHOT_COLS,
        ],
    },
    "project_components": {
        "comment": "Components, one row per (project, component).",
        "cols": [
            "CAST(_key AS BIGINT)                        AS component_id",
            f"{v('name')}                                AS component_name",
            f"{v('description')}                         AS component_description",
            f"CAST({v('_projectId')} AS BIGINT)          AS project_id",
            f"{v('project')}                             AS project_key",
            f"{v('lead.accountId')}                      AS lead_account_id",
            f"{v('lead.displayName')}                    AS lead_display_name",
            f"{v('assigneeType')}                        AS assignee_type",
            f"{v('assignee.accountId')}                  AS assignee_account_id",
            f"{v('realAssigneeType')}                    AS real_assignee_type",
            f"{v('realAssignee.accountId')}              AS real_assignee_account_id",
            f"{v('isAssigneeTypeValid', 'boolean')}      AS is_assignee_type_valid",
            *SNAPSHOT_COLS,
        ],
    },
    "version": {
        "comment": "Fix versions / releases, one row per (project, version). "
                   "`start_date` and `release_date` are plain dates, not instants - "
                   "Jira stores them without a time component.",
        "cols": [
            "CAST(_key AS BIGINT)                                     AS version_id",
            f"{v('name')}                                             AS version_name",
            f"{v('description')}                                      AS version_description",
            # projectId is present on the payload; _projectId is the fan-out
            # stamp. They agree, but the stamp is the one we control.
            f"CAST(coalesce({v('projectId')}, {v('_projectId')}) AS BIGINT) AS project_id",
            f"{v('archived', 'boolean')}                              AS is_archived",
            f"{v('released', 'boolean')}                              AS is_released",
            f"{v('overdue', 'boolean')}                               AS is_overdue",
            f"{dt('startDate')}                                       AS start_date",
            f"{dt('releaseDate')}                                     AS release_date",
            *SNAPSHOT_COLS,
        ],
    },
    "sprints": {
        "comment": "One row per sprint. The extractor fans out over boards, so a "
                   "sprint surfaced by several boards lands several times; this "
                   "dimension collapses that to the origin board and records the "
                   "others in `board_ids`. See docs/silver.md.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS sprint_id",
            f"{v('name')}                                AS sprint_name",
            f"{v('state')}                               AS sprint_state",
            f"{v('goal')}                                AS sprint_goal",
            f"CAST({v('_boardId')} AS BIGINT)            AS board_id",
            f"{v('originBoardId', 'bigint')}             AS origin_board_id",
            f"{ts('startDate')}                          AS start_utc",
            f"{ts('endDate')}                            AS end_utc",
            f"{ts('completeDate')}                       AS complete_utc",
            f"{ts('activatedDate')}                      AS activated_utc",
            *SNAPSHOT_COLS,
        ],
    },
    # ------------------------------------------------------------ issue meta
    "issue_types": {
        "comment": "Issue types. `hierarchy_level` is the reliable ordering: -1 "
                   "sub-task, 0 standard, 1+ epic and above.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS issue_type_id",
            f"{v('name')}                                AS issue_type_name",
            f"{v('description')}                         AS issue_type_description",
            f"{v('subtask', 'boolean')}                  AS is_subtask",
            f"{v('hierarchyLevel', 'int')}               AS hierarchy_level",
            f"{v('scope.type')}                          AS scope_type",
            f"CAST({v('scope.project.id')} AS BIGINT)    AS scope_project_id",
            f"{flag(v('scope.project.id'))}              AS is_project_scoped",
            f"{v('entityId')}                            AS entity_id",
            *SNAPSHOT_COLS,
        ],
    },
    "issue_fields": {
        "comment": "Field catalog. Used to validate mappings and to name the "
                   "customfield_* ids in bronze.issue_field_values. `field_id` is a "
                   "string, not a number - system fields are named (`summary`).",
        "cols": [
            "_key                                        AS field_id",
            f"{v('key')}                                  AS field_key",
            f"{v('name')}                                AS field_name",
            f"{v('custom', 'boolean')}                   AS is_custom",
            f"{v('orderable', 'boolean')}                AS is_orderable",
            f"{v('navigable', 'boolean')}                AS is_navigable",
            f"{v('searchable', 'boolean')}               AS is_searchable",
            f"{v('schema.type')}                         AS field_type",
            f"{v('schema.items')}                        AS field_item_type",
            f"{v('schema.system')}                       AS system_field_name",
            f"{v('schema.custom')}                       AS custom_field_type",
            f"{v('schema.customId', 'bigint')}           AS custom_field_number",
            f"{v('clauseNames', 'array<string>')}        AS jql_clause_names",
            f"{v('scope.type')}                          AS scope_type",
            f"CAST({v('scope.project.id')} AS BIGINT)    AS scope_project_id",
            *SNAPSHOT_COLS,
        ],
    },
    "status": {
        "comment": "Workflow statuses. `status_category_key` is normalised onto the "
                   "statuscategory vocabulary so it joins; `status_category_source` "
                   "keeps what the endpoint actually said.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS status_id",
            f"{v('name')}                                AS status_name",
            f"{v('description')}                         AS status_description",
            f"{STATUS_CATEGORY_KEY}                      AS status_category_key",
            f"{STATUS_CATEGORY_RAW}                      AS status_category_source",
            f"{v('statusCategory.name')}                 AS status_category_name",
            f"{v('scope.type')}                          AS scope_type",
            f"CAST({v('scope.project.id')} AS BIGINT)    AS scope_project_id",
            f"{flag(v('scope.project.id'))}              AS is_project_scoped",
            *SNAPSHOT_COLS,
        ],
    },
    "status_category": {
        "comment": "The four workflow categories. `status_category_key` is the join "
                   "key used by dim status.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS status_category_id",
            f"{v('key')}                                 AS status_category_key",
            f"{v('name')}                                AS status_category_name",
            f"{v('colorName')}                           AS color_name",
            *SNAPSHOT_COLS,
        ],
    },
    "priority": {
        "comment": "Issue priorities.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS priority_id",
            f"{v('name')}                                AS priority_name",
            f"{v('description')}                         AS priority_description",
            f"{v('isDefault', 'boolean')}                AS is_default",
            f"{v('statusColor')}                         AS status_color",
            *SNAPSHOT_COLS,
        ],
    },
    "resolutions": {
        "comment": "Issue resolutions. A NULL resolution on an issue means unresolved; "
                   "there is no row here for that.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS resolution_id",
            f"{v('name')}                                AS resolution_name",
            f"{v('description')}                         AS resolution_description",
            f"{v('isDefault', 'boolean')}                AS is_default",
            *SNAPSHOT_COLS,
        ],
    },
    "project_categories": {
        "comment": "Project categories.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS project_category_id",
            f"{v('name')}                                AS project_category_name",
            f"{v('description')}                         AS project_category_description",
            *SNAPSHOT_COLS,
        ],
    },
    # ------------------------------------------------------- people & access
    "users": {
        "comment": "Site users. accountId is the only stable key: displayName and "
                   "emailAddress may be null or redacted by privacy settings, and a "
                   "deleted account returns a placeholder rather than disappearing.",
        "cols": [
            # GDPR removed `name`/`username` from the user object entirely, which
            # is why the generic bronze projection leaves `name` NULL here.
            "_key                                        AS account_id",
            f"{v('displayName')}                         AS display_name",
            f"{v('emailAddress')}                        AS email_address",
            f"{v('accountType')}                         AS account_type",
            f"{v('active', 'boolean')}                   AS is_active",
            f"{v('locale')}                              AS locale",
            f"{v('timeZone')}                            AS time_zone",
            *SNAPSHOT_COLS,
        ],
    },
    "user_group": {
        "comment": "Group membership: one row per (group, member). Inactive users are "
                   "included - the extractor passes includeInactiveUsers=true - so "
                   "filter on is_active if you want current staff only.",
        "cluster_by": ["group_id", "account_id"],
        "cols": [
            "_key                                        AS user_group_key",
            f"{v('_groupId')}                            AS group_id",
            f"{v('_groupName')}                          AS group_name",
            f"{v('accountId')}                           AS account_id",
            f"{v('displayName')}                         AS display_name",
            f"{v('emailAddress')}                        AS email_address",
            f"{v('accountType')}                         AS account_type",
            f"{v('active', 'boolean')}                   AS is_active",
            *SNAPSHOT_COLS,
        ],
    },
    "project_roles": {
        "comment": "Site-wide role catalogue, including the per-project roles every "
                   "team-managed project defines. Which roles a project actually uses "
                   "is in the role-actor dimension, not here.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS role_id",
            f"{v('name')}                                AS role_name",
            f"{v('description')}                         AS role_description",
            f"{v('scope.type')}                          AS scope_type",
            f"CAST({v('scope.project.id')} AS BIGINT)    AS scope_project_id",
            f"{flag(v('scope.project.id'))}              AS is_project_scoped",
            *SNAPSHOT_COLS,
        ],
    },
    "project_role_actor": {
        "comment": "Who holds which role on which project: one row per "
                   "(project, role, actor). An actor is either a user or a group, "
                   "never both - check actor_type.",
        "cluster_by": ["project_id", "role_id"],
        "cols": [
            "_key                                        AS project_role_actor_key",
            f"CAST({v('_projectId')} AS BIGINT)          AS project_id",
            f"CAST({v('_roleId')} AS BIGINT)             AS role_id",
            f"{v('id', 'bigint')}                        AS actor_id",
            f"{v('type')}                                AS actor_type",
            # RoleActor.name is deprecated and GDPR-stripped for user actors, so
            # it is populated for groups and empty for people. displayName is the
            # only field populated for both.
            f"{v('displayName')}                         AS actor_display_name",
            f"{v('actorUser.accountId')}                 AS account_id",
            f"{v('actorGroup.groupId')}                  AS group_id",
            f"coalesce({v('actorGroup.name')}, {v('actorGroup.displayName')}) AS group_name",
            f"{flag(v('actorUser.accountId'))}           AS is_user_actor",
            f"{flag(v('actorGroup.groupId'))}            AS is_group_actor",
            *SNAPSHOT_COLS,
        ],
    },
    "application_roles": {
        "comment": "Licensed applications (jira-software, jira-servicedesk, ...) and "
                   "their seat counts. The seat columns are the licence-usage report.",
        "cols": [
            "_key                                        AS application_role_key",
            f"{v('name')}                                AS application_role_name",
            f"{v('defined', 'boolean')}                  AS is_defined",
            f"{v('numberOfSeats', 'int')}                AS number_of_seats",
            f"{v('remainingSeats', 'int')}               AS remaining_seats",
            f"{v('userCount', 'int')}                    AS user_count",
            f"{v('userCountDescription')}                AS user_count_description",
            f"{v('hasUnlimitedSeats', 'boolean')}        AS has_unlimited_seats",
            f"{v('selectedByDefault', 'boolean')}        AS is_selected_by_default",
            f"{v('platform', 'boolean')}                 AS is_platform",
            f"{v('groups', 'array<string>')}             AS group_names",
            f"{v('defaultGroups', 'array<string>')}      AS default_group_names",
            *SNAPSHOT_COLS,
        ],
    },
    "project_permissions": {
        "comment": "The permission vocabulary: every permission key Jira knows about. "
                   "Keyed on the string key (BROWSE_PROJECTS), not a number.",
        "cols": [
            "_key                                        AS permission_key",
            f"{v('name')}                                AS permission_name",
            f"{v('type')}                                AS permission_type",
            f"{v('description')}                         AS permission_description",
            *SNAPSHOT_COLS,
        ],
    },
    "permission_schemes": {
        "comment": "Permission schemes. The individual grants are a nested collection "
                   "with no raw table of their own, so they stay as VARIANT in "
                   "`permission_grants`; `permission_grant_count` is the flat summary.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS permission_scheme_id",
            f"{v('name')}                                AS permission_scheme_name",
            f"{v('description')}                         AS permission_scheme_description",
            f"size({v('permissions', 'array<variant>')}) AS permission_grant_count",
            f"{vv('permissions')}                        AS permission_grants",
            *SNAPSHOT_COLS,
        ],
    },
    "security_schemes": {
        "comment": "Issue security schemes. Requires an admin token; a non-admin token "
                   "gets 403 and this dimension stays on its last good snapshot.",
        "cols": [
            "CAST(_key AS BIGINT)                            AS security_scheme_id",
            f"{v('name')}                                    AS security_scheme_name",
            f"{v('description')}                             AS security_scheme_description",
            f"CAST({v('defaultSecurityLevelId')} AS BIGINT)  AS default_security_level_id",
            *SNAPSHOT_COLS,
        ],
    },
    "security_level": {
        "comment": "Security levels within a scheme. bronze.issues.security_level_id "
                   "joins here - this is what makes an issue invisible to some users.",
        "cols": [
            "CAST(_key AS BIGINT)                        AS security_level_id",
            f"{v('name')}                                AS security_level_name",
            f"{v('description')}                         AS security_level_description",
            # issueSecuritySchemeId is on the payload, _schemeId is the fan-out
            # stamp; they agree, and the stamp is the one we control.
            (
                f"CAST(coalesce({v('issueSecuritySchemeId')}, {v('_schemeId')}) AS BIGINT) "
                f"AS security_scheme_id"
            ),
            f"{v('isDefault', 'boolean')}                AS is_default",
            *SNAPSHOT_COLS,
        ],
    },
}


# ---------------------------------------------------------------------------
# Grain fixes that a column list cannot express.
# ---------------------------------------------------------------------------


def _one_row_per_sprint(df: DataFrame) -> DataFrame:
    """Collapse the (sprint, board) grain of `raw_sprints` to one row per sprint.

    The extractor calls /board/{boardId}/sprint once per board, so a sprint that
    two boards surface - a copied board, or overlapping JQL filters - lands once
    per board with a different `_boardId` stamp each time. A dimension keyed on
    sprint_id has to pick one.

    We prefer the row whose board *is* the origin board, and fall back to the
    lowest board id. Filtering on `board_id = origin_board_id` instead would be
    tidier and wrong: it silently drops sprints whose origin board was deleted or
    is invisible to the ingestion token, which are exactly the sprints nobody
    notices are missing. `board_count` / `board_ids` keep the discarded
    association rather than losing it.
    """
    boards = df.groupBy("sprint_id").agg(
        F.count(F.lit(1)).alias("board_count"),
        F.sort_array(F.collect_set("board_id")).alias("board_ids"),
    )
    order = [
        (F.col("board_id") == F.col("origin_board_id")).desc_nulls_last(),
        F.col("board_id").asc_nulls_last(),
    ]
    ranked = df.withColumn(
        "_rn", F.row_number().over(Window.partitionBy("sprint_id").orderBy(*order))
    )
    kept = list(df.columns)
    return (
        ranked.where(F.col("_rn") == 1)
        .join(boards, "sprint_id", "left")
        .select(*kept, "board_count", "board_ids")
    )


POST: dict[str, Callable[[DataFrame], DataFrame]] = {
    "sprints": _one_row_per_sprint,
}


# ---------------------------------------------------------------------------
# A new FullSpec should never mean a missing silver table. Anything in the
# registry we have not written a projection for still gets a dimension, with the
# generic bronze-style columns and a comment saying so - a degraded table beats
# a graph that fails to build, and beats a table that quietly never appears.
# ---------------------------------------------------------------------------

GENERIC_COLS = [
    "_key                                            AS id",
    f"coalesce({v('name')}, {v('displayName')})      AS name",
    f"{v('description')}                             AS description",
    f"{v('_projectId')}                              AS project_id",
    f"{v('_boardId')}                                AS board_id",
    f"{v('_roleId')}                                 AS role_id",
    f"{v('_groupId')}                                AS group_id",
    f"{v('_schemeId')}                               AS scheme_id",
    "payload",
    *SNAPSHOT_COLS,
]

GENERIC_COMMENT = (
    "No bespoke silver projection for this entity yet, so this is the generic "
    "id/name/description shape with the full payload attached. Add an entry to "
    "DIMENSIONS in pipelines/silver/10_dimensions.py to give it real columns."
)


def define_dimension(entity: str, spec: dict) -> None:
    """Factory so each closure captures its own entity (see LDP for-loop caveat)."""
    options = {"cluster_by": spec["cluster_by"]} if spec.get("cluster_by") else {}

    @dp.materialized_view(name=table_name(entity), comment=spec["comment"], **options)
    def _dim(e: str = entity, cols: list[str] = spec["cols"]):
        df = latest_snapshot(e).selectExpr(*cols)
        post = POST.get(e)
        return post(df) if post else df


for _entity in FULL_REFRESH_ENTITIES:
    _spec = DIMENSIONS.get(_entity) or {"comment": GENERIC_COMMENT, "cols": GENERIC_COLS}
    define_dimension(_entity, _spec)

# The opposite mistake: a projection for an entity the extractor no longer
# produces. There is no raw table behind it, so defining the view would fail the
# whole graph. Fail here instead, where the message says what to delete.
_orphans = sorted(set(DIMENSIONS) - set(FULL_REFRESH_ENTITIES))
if _orphans:
    raise ValueError(
        f"DIMENSIONS defines {_orphans}, which jira_bronze.specs no longer extracts. "
        "Remove the entries, or restore the FullSpec."
    )
