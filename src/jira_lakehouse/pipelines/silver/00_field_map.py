"""The custom-field mapping, made visible.

Two tables, and they are the first thing to look at when a silver column is
unexpectedly NULL:

``silver_field_mapping``
    One row per (canonical field, project). What `conf/<env>.yml` actually
    resolved to here - which Jira field id backs `story_points` in project OPS,
    whether that came from a named rule, the `*` rule, or was shadowed by another
    canonical field, and the SQL the standardisation is running.

``silver_field_mapping_error``
    One row per problem. Static problems come from the file itself - a duplicate
    name, an unparseable `extract`, a tracked column that is not a column. The
    interesting ones need Jira: **a field id that does not exist on this site**,
    which is what a rule copied between environments looks like, and a mapped
    field that no issue in the project has ever populated, which is what a rule
    copied between *projects* looks like.

Neither table stops the pipeline. A configuration mistake produces a NULL column
and a row here, because the failure being guarded against is a promotion to
production that quietly blanks a dashboard, and the useful artefact then is a
list of what broke - not a pipeline that refused to start and explained nothing.
"""

from pyspark import pipelines as dp

from jira_lakehouse.naming import silver_namer
from jira_lakehouse.silver import schema as S
from jira_lakehouse.silver.fieldmap import (
    mapping_catalogue_rows,
    mapping_override_rows,
    referenced_field_ids,
)

silver_name = silver_namer(spark)  # noqa: F821

# `globals().get`, not `__file__`: a notebook-loaded module has no `__file__`.
CFG = S.silver_config(spark, globals().get("__file__"))  # noqa: F821

# The only module in silver that reads nothing from bronze. Everything it needs
# has already been standardised by another silver dataset: the issue spine, the
# field values that say what is actually populated, and two dimension views.
ISSUES = silver_name(S.ISSUE_CURRENT)
ISSUE_FIELD_VALUES = silver_name(S.ISSUE_FIELD_VALUE)
ISSUE_FIELDS = silver_name("issue_fields")
PROJECTS = silver_name("projects")

# `S.FIELD_MAPPING` is the entity name; `FIELD_MAPPING` is what it is called in
# this deployment. The `S.` prefix is what keeps the two apart in these modules.
FIELD_MAPPING = silver_name(S.FIELD_MAPPING)

CATALOGUE_SCHEMA = (
    "canonical_name string, canonical_type string, description string, "
    "site_field_id string, site_extract string, site_sql string"
)
OVERRIDE_SCHEMA = (
    "canonical_name string, project_key string, override_field_id string, "
    "override_extract string, override_sql string, shadowed_by string"
)

#: Every problem row, whatever produced it, is shaped like this before the
#: environment stamp goes on. Keeping the shape in one place is what lets the six
#: checks below be `unionByName`d without a column drifting out of order.
PROBLEM_COLUMNS = [
    "severity",
    "check_name",
    "canonical_name",
    "project_key",
    "field_id",
    "message",
]


def lit(value: str) -> str:
    """A Python string as a SQL literal.

    Backslashes matter: Spark SQL reads them as escapes, and the mapping path is
    a Windows path whenever somebody runs the stubbed tests locally, so
    `C:\\Users\\...` would fail to parse as `\\U`.
    """
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


ENV = lit(CFG.environment)
MAP_PATH = lit(CFG.field_map.path)
VERSION = CFG.field_map.version

#: The tail of the unknown-field message. A literal rather than an inline
#: fragment because it names the two things to compare, and both come from Python.
UNKNOWN_FIELD_HINT = lit(
    ", but this Jira site has no such field. The id was almost certainly carried "
    f"over from another environment - compare conf/{CFG.environment}.yml against "
    f"SELECT field_id, field_name FROM {ISSUE_FIELDS}."
)


def _stamped(problems):
    """Add the environment stamp every problem row carries.

    `mapping_version` is here rather than in the message because the question
    people actually ask is "was this row produced by the mapping we are running
    now?", and comparing a version is easier than reading prose.
    """
    return problems.selectExpr(
        "current_timestamp() AS detected_at",
        f"{ENV} AS environment",
        f"{VERSION} AS mapping_version",
        f"{MAP_PATH} AS mapping_path",
        *PROBLEM_COLUMNS,
    )


# ---------------------------------------------------------------------------
# What the mapping resolved to
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=FIELD_MAPPING,
    comment=(
        "One row per (canonical field, project): which Jira custom field backs it "
        "in this environment, and why. `resolution` is 'project' for a named rule, "
        "'site' for the '*' rule, 'shadowed' when another canonical field claimed "
        "the field id for this project, 'unmapped' when nothing resolved."
    ),
    cluster_by=["project_key", "canonical_name"],
)
def field_mapping():
    # `*` cannot be expanded in Python - the project list lives in Jira - so the
    # file contributes two small literal frames and the project dimension turns
    # them into the per-project grid.
    catalogue = spark.createDataFrame(  # noqa: F821
        mapping_catalogue_rows(CFG.resolution), CATALOGUE_SCHEMA
    )
    overrides = spark.createDataFrame(  # noqa: F821
        mapping_override_rows(CFG.resolution), OVERRIDE_SCHEMA
    )
    projects = spark.read.table(PROJECTS).selectExpr(  # noqa: F821
        "project_id", "project_key", "project_name", "is_archived"
    )
    fields = spark.read.table(ISSUE_FIELDS).selectExpr(  # noqa: F821
        "field_id", "field_name AS jira_field_name", "field_type AS jira_field_type"
    )

    resolved = (
        projects.crossJoin(catalogue)
        .join(overrides, ["canonical_name", "project_key"], "left")
        .selectExpr(
            "canonical_name",
            "canonical_type",
            "description",
            "project_id",
            "project_key",
            "project_name",
            "is_archived",
            # A shadowed field resolves to nothing on purpose: another canonical
            # name took the id for this project, so reading it here would apply
            # the wrong type to the wrong data.
            "CASE WHEN override_field_id IS NOT NULL THEN override_field_id "
            "     WHEN shadowed_by IS NOT NULL THEN NULL "
            "     ELSE site_field_id END AS field_id",
            "CASE WHEN override_field_id IS NOT NULL THEN override_extract "
            "     WHEN shadowed_by IS NOT NULL THEN NULL "
            "     ELSE site_extract END AS extract",
            "CASE WHEN override_sql IS NOT NULL THEN override_sql "
            "     WHEN shadowed_by IS NOT NULL THEN NULL "
            "     ELSE site_sql END AS sql_expression",
            "CASE WHEN override_field_id IS NOT NULL THEN 'project' "
            "     WHEN shadowed_by IS NOT NULL THEN 'shadowed' "
            "     WHEN site_field_id IS NOT NULL THEN 'site' "
            "     ELSE 'unmapped' END AS resolution",
            "shadowed_by",
        )
    )
    return resolved.join(fields, ["field_id"], "left").selectExpr(
        f"{ENV} AS environment",
        f"{VERSION} AS mapping_version",
        "canonical_name",
        "canonical_type",
        "description",
        "project_id",
        "project_key",
        "project_name",
        "is_archived",
        "field_id",
        "extract",
        "resolution",
        "shadowed_by",
        "jira_field_name",
        "jira_field_type",
        "field_id IS NOT NULL AND jira_field_name IS NOT NULL AS field_exists_in_jira",
        "sql_expression",
        "current_timestamp() AS resolved_at",
    )


# ---------------------------------------------------------------------------
# What is wrong with it
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=silver_name(S.FIELD_MAPPING_ERROR),
    comment=(
        "Problems with the custom-field mapping for this environment. severity="
        "'error' means a canonical column will not resolve; 'warning' means it "
        "resolves but probably not to what was meant; 'info' records a decision the "
        "resolver made. Empty is the healthy state - check it after every mapping "
        "change and after every promotion between environments."
    ),
    cluster_by=["severity", "check_name"],
)
def field_mapping_error():
    static = spark.createDataFrame(CFG.problem_rows(), S.PROBLEM_SCHEMA)  # noqa: F821
    mapping = spark.read.table(FIELD_MAPPING)  # noqa: F821
    issues = spark.read.table(ISSUES).selectExpr("issue_id", "project_key")  # noqa: F821

    # (project, field) pairs that actually carry data. Used twice: to spot a
    # mapped field nobody populates, and to spot a populated field nobody mapped.
    populated = (
        spark.read.table(ISSUE_FIELD_VALUES)  # noqa: F821
        .selectExpr("issue_id", "field_id")
        .join(issues, ["issue_id"], "inner")
        .selectExpr("project_key", "field_id")
        .distinct()
    )
    projects_with_issues = issues.selectExpr("project_key").distinct()

    # -- the id does not exist on this site --------------------------------
    # The headline check. A rule promoted from UAT keeps the UAT number, the
    # column silently returns NULL for every issue, and nothing else notices.
    unknown_field = mapping.where(
        "field_id IS NOT NULL AND jira_field_name IS NULL"
    ).selectExpr(
        "'error' AS severity",
        "'unknown_field_id' AS check_name",
        "canonical_name",
        "project_key",
        "field_id",
        f"concat('canonical field ', canonical_name, ' maps to ', field_id, "
        f"' in project ', project_key, {UNKNOWN_FIELD_HINT}) AS message",
    )

    # -- the project does not exist ----------------------------------------
    # `mapping` is the file crossed with the project dimension, so a project key
    # that never appears in it is one Jira does not have.
    real_projects = mapping.selectExpr("project_key").distinct()
    unknown_project = (
        spark.createDataFrame(  # noqa: F821
            [(key,) for key in CFG.resolution.named_projects], "project_key string"
        )
        .join(real_projects, ["project_key"], "left_anti")
        .selectExpr(
            "'error' AS severity",
            "'unknown_project' AS check_name",
            "CAST(NULL AS STRING) AS canonical_name",
            "project_key",
            "CAST(NULL AS STRING) AS field_id",
            "concat('the mapping scopes a rule to project ', project_key, ', which does "
            "not exist on this Jira site, or the ingestion token cannot see it. Every "
            "rule scoped to it is dead.') AS message",
        )
    )

    # -- the declared type disagrees with Jira -----------------------------
    # Only the unambiguous disagreements. `string` is never flagged: it is the
    # right answer for an option, a user, a version and a dozen other shapes.
    type_mismatch = (
        mapping.selectExpr(
            "canonical_name",
            "project_key",
            "field_id",
            "canonical_type",
            "jira_field_type",
            "CASE WHEN jira_field_type IS NULL THEN NULL "
            "     WHEN canonical_type IN ('double','bigint','int') "
            "          AND jira_field_type <> 'number' THEN 'number' "
            "     WHEN canonical_type IN ('date','timestamp') "
            "          AND jira_field_type NOT IN ('date','datetime') THEN 'date or datetime' "
            "     WHEN canonical_type LIKE 'array<%' "
            "          AND jira_field_type <> 'array' THEN 'array' "
            "     ELSE NULL END AS expected_jira_type",
        )
        .where("expected_jira_type IS NOT NULL")
        .selectExpr(
            "'warning' AS severity",
            "'type_mismatch' AS check_name",
            "canonical_name",
            "project_key",
            "field_id",
            "concat(canonical_name, ' is declared ', canonical_type, ', which needs a Jira "
            "field of type ', expected_jira_type, ', but ', field_id, ' is of type ', "
            "jira_field_type, '. The cast returns NULL rather than failing.') AS message",
        )
    )

    # -- mapped, but nothing has ever populated it -------------------------
    # Distinct from unknown_field_id: the id exists, it is just not the one this
    # project uses. Two projects, one rule, and the rule was written against the
    # other one.
    never_populated = (
        mapping.where("resolution IN ('project', 'site') AND field_id IS NOT NULL")
        .join(projects_with_issues, ["project_key"], "leftsemi")
        .join(populated, ["project_key", "field_id"], "left_anti")
        .selectExpr(
            "'warning' AS severity",
            "'field_never_populated' AS check_name",
            "canonical_name",
            "project_key",
            "field_id",
            "concat(canonical_name, ' maps to ', field_id, ' in project ', project_key, "
            "', but no issue in that project has ever had a value for it. Either the "
            "field is genuinely unused there, or the rule names the wrong id.') AS message",
        )
    )

    # -- populated everywhere, mapped nowhere ------------------------------
    # The mapping exists to cover the custom fields every project uses. This is
    # the list of candidates it has not covered yet: reachable today through the
    # issue table's `payload`, worth promoting to a typed column.
    referenced = spark.createDataFrame(  # noqa: F821
        [(field_id,) for field_id in referenced_field_ids(CFG.resolution)],
        "field_id string",
    )
    custom_fields = (
        spark.read.table(ISSUE_FIELDS)  # noqa: F821
        .where("is_custom = true")
        .selectExpr("field_id", "field_name")
    )
    per_field = (
        populated.groupBy("field_id")
        .count()
        .withColumnRenamed("count", "projects_with_values")
    )
    total = projects_with_issues.selectExpr("count(*) AS project_count")

    unmapped_common = (
        per_field.crossJoin(total)
        .where("project_count > 0 AND projects_with_values = project_count")
        .join(referenced, ["field_id"], "left_anti")
        .join(custom_fields, ["field_id"], "inner")
        .selectExpr(
            "'info' AS severity",
            "'unmapped_common_field' AS check_name",
            "CAST(NULL AS STRING) AS canonical_name",
            "CAST(NULL AS STRING) AS project_key",
            "field_id",
            "concat(field_id, ' (', coalesce(field_name, 'unnamed'), ') has values in all ',"
            " project_count, ' projects that hold issues, but no canonical name claims it. "
            "It is reachable today as payload:fields.', field_id, ', and would become a "
            "typed column with a stable name if you added it to the mapping.') AS message",
        )
    )

    problems = (
        static.selectExpr(*PROBLEM_COLUMNS)
        .unionByName(unknown_field)
        .unionByName(unknown_project)
        .unionByName(type_mismatch)
        .unionByName(never_populated)
        .unionByName(unmapped_common)
    )
    return _stamped(problems)
