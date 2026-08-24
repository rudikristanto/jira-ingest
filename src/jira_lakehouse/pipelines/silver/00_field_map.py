"""The custom-field mapping, made visible.

Two tables, and they are the first thing to look at when a silver column is
unexpectedly NULL:

``silver_field_mapping``
    One row per (canonical field, project, **window**). What `conf/<env>.yml`
    actually resolved to here - which Jira field id backs `story_points` in
    project OPS, whether that came from a named rule, the `*` rule, or was
    shadowed by another canonical field, and the SQL the standardisation is
    running.

    The window is the grain a reader has to notice. A `sources:` entry may carry
    `effective_from`/`effective_until`, so "which field backs this column here"
    stopped having one answer: a project that read one custom field until a Jira
    field migration and another one after it has **two rows**, with
    `effective_until` on the first and `effective_from` on the second, and the
    bounds are NULL where a rule has always applied. Filter to the rule in force
    now with::

        WHERE (effective_from  IS NULL OR effective_from  <= current_timestamp())
          AND (effective_until IS NULL OR effective_until >  current_timestamp())

``silver_field_mapping_error``
    One row per problem. Static problems come from the file itself - a duplicate
    name, an unparseable `extract`, a misspelled key on a `sources:` entry, a
    tracked column that is not a column. The interesting ones need Jira: **a field
    id that does not exist on this site**, which is what a rule copied between
    environments looks like, a project the site does not have, and a declared type
    Jira disagrees with.

    It reports on **both** of silver's configuration files - `conf/<env>.yml` and
    `restatement/<env>.yml` beside it - and `mapping_path` says which. One table
    rather than two because the triage query is the same question either way
    ("what is wrong with what we deployed"), and a second table is a second query
    somebody has to remember to run. The restatement checks are the same shape:
    an entry that cannot be used is dropped and named here, and an entry whose
    scope selects no issue this site has - a mistyped key, mostly - is an error
    rather than a silent no-op, because a correction that quietly does nothing
    looks exactly like one that worked.

Neither table stops the pipeline. A configuration mistake produces a NULL column
and a row here, because the failure being guarded against is a promotion to
production that quietly blanks a dashboard, and the useful artefact then is a
list of what broke - not a pipeline that refused to start and explained nothing.
"""

from pyspark import pipelines as dp

from jira_lakehouse.naming import silver_namer
from jira_lakehouse.silver import schema as S
from jira_lakehouse.silver.fieldmap import (
    FIELD_SCHEMA,
    PROJECT_SCHEMA,
    SITE_SCHEMA,
    mapping_field_rows,
    mapping_project_rows,
    mapping_site_rows,
)
from jira_lakehouse.silver.restatement import RESTATEMENT

silver_name = silver_namer(spark)  # noqa: F821

# `globals().get`, not `__file__`: a notebook-loaded module has no `__file__`.
CFG = S.silver_config(spark, globals().get("__file__"))  # noqa: F821

# The only module in silver that reads nothing from bronze. Everything it needs
# has already been standardised by another silver dataset: the field catalogue
# and the project dimension.
ISSUE_FIELDS = silver_name("issue_fields")
PROJECTS = silver_name("projects")

# `S.FIELD_MAPPING` is the entity name; `FIELD_MAPPING` is what it is called in
# this deployment. The `S.` prefix is what keeps the two apart in these modules.
FIELD_MAPPING = silver_name(S.FIELD_MAPPING)

# Named only to be quoted in the retired-field message below, which tells the
# reader which table is still resolving the payloads the expired rule covers.
ISSUE_SCD2 = silver_name(S.ISSUE_SCD2)

# The corrections, resolved and counted against the history - see 05_restatement.
# Read here rather than re-derived, because the count that matters ("did this
# entry reach any issue at all") is one scan of the SCD2 table and doing it twice
# to keep two modules independent would be the expensive kind of tidy.
RESTATEMENT_TABLE = silver_name(RESTATEMENT)

#: Every problem row, whatever produced it, is shaped like this before the
#: environment stamp goes on. Keeping the shape in one place is what lets the
#: checks below be `unionByName`d without a column drifting out of order.
PROBLEM_COLUMNS = [
    "severity",
    "check_name",
    "canonical_name",
    "project_key",
    "field_id",
    "message",
]

#: The same list plus the file the problem is in, which only the static frame
#: knows: a check that runs here is by construction about the mapping, and reads
#: NULL, which `_stamped` fills in with the mapping's own path. A restatement
#: problem arrives from `SilverConfig.problems` carrying `restatement/<env>.yml`,
#: and that is the whole of how one table reports on two files.
PROBLEM_COLUMNS_WITH_SOURCE = [*PROBLEM_COLUMNS, "source_path"]

#: What a check defined in this module contributes for that column.
NO_SOURCE = "CAST(NULL AS STRING) AS source_path"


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

#: An `extract` that reads the field's own value, whole - which is the only case
#: where the canonical type describes the *field* rather than one part of it. A
#: `bigint` plucked out of an option object with `$.id` says nothing about the
#: field being a Jira `number`, and comparing them anyway produces a standing
#: warning on a configuration that is correct - which is how a real one gets
#: missed. `$` and `$[*]` are the identity spellings `fieldmap._normalised_extract`
#: also treats as "the whole value".
READS_WHOLE_FIELD = "(extract IS NULL OR extract IN ('$', '$[*]'))"

#: An `extract` whose wildcard is at the *top* level, so the field itself still has
#: to be an array for the path to select anything: `$[*]`, `$[*].id`. A wildcard
#: further in - `$.a.b[*].c` - crosses an array nested inside an object and says
#: nothing about the field's own shape, so the array check does not apply there.
READS_FIELD_AS_ARRAY = f"({READS_WHOLE_FIELD} OR extract LIKE '$[*]%')"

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
        # Which file the row is about. A restatement problem carries its own
        # path; everything else is about the mapping and says nothing, so the
        # mapping's path is the fallback rather than a value each check repeats.
        f"coalesce(source_path, {MAP_PATH}) AS mapping_path",
        *PROBLEM_COLUMNS,
    )


# ---------------------------------------------------------------------------
# What the mapping resolved to
# ---------------------------------------------------------------------------


#: What the project dimension contributes to the grid. Spelled out rather than
#: taken off the frame, because the two branches of the union below have to
#: select the same columns in the same order and reading them back off a
#: DataFrame makes that depend on a shape defined thirty lines away.
PROJECT_DIM_COLUMNS = ["project_id", "project_key", "project_name", "is_archived"]

#: The columns a window frame contributes, in the order both of them declare
#: them. Named once so the two branches of the union below cannot drift - they
#: are `unionByName`d, but a column silently missing from one side is an error
#: worth having a single list to check against.
WINDOW_COLUMNS = [
    "canonical_name",
    "field_id",
    "extract",
    "sql_expression",
    "effective_from",
    "effective_until",
    "resolution",
    "shadowed_by",
]

#: The union's column set: the grid, then what resolved on it.
GRID_COLUMNS = PROJECT_DIM_COLUMNS + WINDOW_COLUMNS

#: Whether a row is the rule in force at read time. The mapping table carries
#: every window a rule ever had, so almost every question about "the mapping"
#: means this subset - and an expired rule is not a broken one, which is what the
#: `unknown_field_id` check below needs it for.
IS_CURRENT_RULE = (
    "(effective_from IS NULL OR effective_from <= current_timestamp()) "
    "AND (effective_until IS NULL OR effective_until > current_timestamp())"
)


@dp.materialized_view(
    name=FIELD_MAPPING,
    comment=(
        "One row per (canonical field, project, window): which Jira custom field backs "
        "it in this environment, when, and why. `resolution` is 'project' for a named "
        "rule, 'site' for the '*' rule, 'shadowed' when another canonical field claimed "
        "the field id for this project, 'unmapped' when nothing resolved. "
        "`effective_from`/`effective_until` bound the window over the payload's "
        "`_extracted_at` and are NULL when the rule has always applied; a field that "
        "migrated has one row per side of the cutover, so filter to "
        "`is_current_rule` for the answer that applies to what Jira holds now."
    ),
    cluster_by=["project_key", "canonical_name"],
)
def field_mapping():
    # `*` cannot be expanded in Python - the project list lives in Jira - so the
    # file contributes three small literal frames and the project dimension turns
    # them into the per-project grid.
    #
    # Three, and joined two different ways, because a named project's answer is
    # no longer "the site rule, unless overridden". With windows it is a timeline
    # that can hand back and forth between a named rule, a shadow and the `*`
    # rule, and `Resolution.timeline` has already worked that out per project. So
    # named projects take their rows whole, and only the projects the file never
    # mentions are cross-joined against the `*` timeline.
    fields = spark.createDataFrame(  # noqa: F821
        mapping_field_rows(CFG.resolution), FIELD_SCHEMA
    )
    site = spark.createDataFrame(mapping_site_rows(CFG.resolution), SITE_SCHEMA)  # noqa: F821
    named = spark.createDataFrame(  # noqa: F821
        mapping_project_rows(CFG.resolution), PROJECT_SCHEMA
    )
    projects = spark.read.table(PROJECTS).selectExpr(*PROJECT_DIM_COLUMNS)  # noqa: F821
    jira_fields = spark.read.table(ISSUE_FIELDS).selectExpr(  # noqa: F821
        "field_id", "field_name AS jira_field_name", "field_type AS jira_field_type"
    )

    named_keys = named.selectExpr("project_key").distinct()
    unnamed = projects.join(named_keys, ["project_key"], "left_anti").crossJoin(site)
    mentioned = projects.join(named, ["project_key"], "inner")

    resolved = unnamed.selectExpr(*GRID_COLUMNS).unionByName(
        mentioned.selectExpr(*GRID_COLUMNS)
    )

    return (
        resolved.join(fields, ["canonical_name"], "left")
        .join(jira_fields, ["field_id"], "left")
        .selectExpr(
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
            "effective_from",
            "effective_until",
            f"{IS_CURRENT_RULE} AS is_current_rule",
            "resolution",
            "shadowed_by",
            "jira_field_name",
            "jira_field_type",
            "field_id IS NOT NULL AND jira_field_name IS NOT NULL AS field_exists_in_jira",
            "sql_expression",
            "current_timestamp() AS resolved_at",
        )
    )


# ---------------------------------------------------------------------------
# What is wrong with it
# ---------------------------------------------------------------------------


@dp.materialized_view(
    name=silver_name(S.FIELD_MAPPING_ERROR),
    comment=(
        "Problems with either of silver's configuration files for this environment - "
        "the custom-field mapping conf/<env>.yml and the value corrections in "
        "restatement/<env>.yml. `mapping_path` says which file a row is about. "
        "severity='error' means a canonical column will not resolve, or a correction "
        "will not be applied; 'warning' means it resolves but probably not to what was "
        "meant; 'info' records a decision the resolver made. Empty is the healthy "
        "state - check it after every change to either file, and after every promotion "
        "between environments."
    ),
    cluster_by=["severity", "check_name"],
)
def field_mapping_error():
    static = spark.createDataFrame(CFG.problem_rows(), S.PROBLEM_SCHEMA)  # noqa: F821
    mapping = spark.read.table(FIELD_MAPPING)  # noqa: F821

    # -- the id does not exist on this site --------------------------------
    # The headline check. A rule promoted from UAT keeps the UAT number, the
    # column silently returns NULL for every issue, and nothing else notices.
    #
    # Split by whether the rule is still in force, because a *retired* rule
    # pointing at a field this site no longer has is the expected end state, not
    # a mistake: the admin migrates the field, the mapping bounds the old rule
    # with `effective_until` so history keeps resolving, and then somebody deletes
    # the field from Jira. Reporting that at `error` would put a permanent red row
    # on a mapping that is correct - and a table whose contract is "empty means
    # healthy" is worth nothing once it holds a standing false positive. So the
    # expired case is `info`, and says why it is not an error.
    missing = mapping.where("field_id IS NOT NULL AND jira_field_name IS NULL")

    unknown_field = missing.where(IS_CURRENT_RULE).selectExpr(
        "'error' AS severity",
        "'unknown_field_id' AS check_name",
        "canonical_name",
        "project_key",
        "field_id",
        f"concat('canonical field ', canonical_name, ' maps to ', field_id, "
        f"' in project ', project_key, {UNKNOWN_FIELD_HINT}) AS message",
        NO_SOURCE,
    )

    # A rule can be out of force in two directions, and they mean opposite things,
    # so the message says which. Expired is the completed-migration case and needs
    # no action; not-yet-started is either a cutover scheduled ahead of the admin's
    # work, or a date nobody meant to put in the future.
    retired_field = missing.where(f"NOT ({IS_CURRENT_RULE})").selectExpr(
        "'info' AS severity",
        "'retired_field_id' AS check_name",
        "canonical_name",
        "project_key",
        "field_id",
        "CASE WHEN effective_until IS NOT NULL AND effective_until <= current_timestamp() "
        "     THEN concat('canonical field ', canonical_name, ' read ', field_id, "
        "                 ' in project ', project_key, ' until ', "
        "                 CAST(effective_until AS STRING), ', and this Jira site no longer "
        "                 has that field. That is what a completed field migration looks "
        "                 like: the rule is bounded, so it applies only to payloads bronze "
        f"                landed while the field existed, and {ISSUE_SCD2} still resolves "
        "                 them the way it did then. Nothing to fix - delete the rule once "
        "                 bronze no longer holds a payload from inside its window.') "
        "     ELSE concat('canonical field ', canonical_name, ' is scheduled to read ', "
        "                 field_id, ' in project ', project_key, ' from ', "
        "                 CAST(effective_from AS STRING), ', and this Jira site does not "
        "                 have that field yet. Fine if the Jira change is still to come - "
        "                 the rule starts applying on its own, to payloads observed after "
        "                 that instant, with no deploy. Check the date if it was not.') "
        "END AS message",
        NO_SOURCE,
    )

    # -- the project does not exist ----------------------------------------
    # `mapping` is the file resolved against the project dimension - every project
    # Jira has, either crossed with the `*` timeline or carrying its own - so a
    # project key the file names and that never appears there is one Jira does not
    # have. Still a whole-table `distinct`, unaffected by the window grain: a
    # project either survived the join or it did not.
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
            NO_SOURCE,
        )
    )

    # -- the declared type disagrees with Jira -----------------------------
    # Only the unambiguous disagreements, and only where the two are comparable
    # at all: `extract` decides which *part* of the field the column reads, so a
    # rule that selects a sub-path is describing that part and not the field. See
    # READS_WHOLE_FIELD. `string` is never flagged either way - it is the right
    # answer for an option, a user, a version and a dozen other shapes.
    #
    # Current rules only, for the same reason `retired_field_id` exists: Jira
    # reports a field's type *now*, and comparing that against a rule that stopped
    # applying before the migration is a comparison across time. The field may
    # have been repurposed, or replaced by a differently-typed one under a reused
    # id; either way today's type says nothing about how the payloads inside that
    # rule's window should have been read.
    type_mismatch = (
        mapping.where(IS_CURRENT_RULE)
        .selectExpr(
            "canonical_name",
            "project_key",
            "field_id",
            "canonical_type",
            "jira_field_type",
            "CASE WHEN jira_field_type IS NULL THEN NULL "
            f"     WHEN canonical_type LIKE 'array<%' AND NOT {READS_FIELD_AS_ARRAY} "
            "          THEN NULL "
            "     WHEN canonical_type LIKE 'array<%' "
            "          AND jira_field_type <> 'array' THEN 'array' "
            f"     WHEN NOT {READS_WHOLE_FIELD} THEN NULL "
            "     WHEN canonical_type IN ('double','bigint','int') "
            "          AND jira_field_type <> 'number' THEN 'number' "
            "     WHEN canonical_type IN ('date','timestamp') "
            "          AND jira_field_type NOT IN ('date','datetime') THEN 'date or datetime' "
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
            NO_SOURCE,
        )
    )

    problems = (
        static.selectExpr(*PROBLEM_COLUMNS_WITH_SOURCE)
        .unionByName(unknown_field)
        .unionByName(retired_field)
        .unionByName(unknown_project)
        .unionByName(type_mismatch)
    )
    if not CFG.corrections.is_empty:
        problems = problems.unionByName(_matched_nothing())
    return _stamped(problems)


def _matched_nothing():
    """The failure a value correction has: it reaches nothing and says nothing.

    A correction leaves no mark on the rows it changes - that is the design, so
    that a corrected value is indistinguishable from one Jira always had right -
    which means an entry scoped to an issue key this site does not have looks
    exactly like one that worked. `silver_restatement` has already counted what
    each entry's scope selects in the history, so this is a filter rather than a
    second scan of it.

    Scope, never the entry's `match` guard: once the correction has been applied
    the column no longer holds the value the guard names, so counting on the
    guard would report zero for every entry that did its job.

    Called only when something is actually restated, and that guard is
    load-bearing rather than an optimisation. It is the one check in this module
    that reads a dataset built from the issue tables, so an unconditional read
    would put `silver_field_mapping_error` downstream of the SCD2 flow - and a
    table whose job is to explain a broken silver update must not be skipped by
    one. With no corrections the read is not built, `silver_restatement` reads
    nothing either, and the graph is exactly what it was before either existed.
    """
    return (
        spark.read.table(RESTATEMENT_TABLE)  # noqa: F821
        .where("issues_in_scope = 0")
        .selectExpr(
            "'error' AS severity",
            "'restatement_matched_nothing' AS check_name",
            "column_name AS canonical_name",
            "CAST(NULL AS STRING) AS project_key",
            "CAST(NULL AS STRING) AS field_id",
            "concat('restatement ', restatement_id, ' restates ', column_name, ' but "
            f"its scope selects no issue in {ISSUE_SCD2}, so it corrects nothing. An "
            "issue key or id this site does not have is the usual cause - a key is "
            "also rewritten when an issue moves between projects, and the numeric id "
            "is not. A window that closed before the payloads it meant to cover, or a "
            "project key that has been renamed, produce the same reading.') AS message",
            "CAST(NULL AS STRING) AS source_path",
        )
    )
