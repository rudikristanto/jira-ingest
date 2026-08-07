"""The silver layer's vocabulary: what a standardised Jira issue looks like.

Bronze answers "what did Jira say". Silver answers "what does the business
mean" - one column set, the same in every environment, with the per-site custom
field numbers resolved out of the way by `conf/<env>.yml` (see `fieldmap.py`).

Everything here is either a string of SQL or a small DataFrame recipe, and the
whole module is importable without a `spark` - the same reason `naming.py` lives
in the wheel. The pipeline modules in `pipelines/silver/` are thin: they decide
what to publish, this decides what the columns are.

Three column groups
-------------------
**System columns** are the fields every Jira issue has, projected out of the
`payload` VARIANT rather than off bronze's already-projected columns. One code
path then covers both silver issue tables: the current snapshot reads
`bronze.issues`, the SCD2 build reads historical payloads out of `raw_issues`,
and both get identical column definitions.

**Canonical columns** come from the environment's mapping file. Their SQL is a
`CASE` over `project_key`, because which custom field backs `story_points`
depends on the project - see `fieldmap.column_sql`.

**`payload_fields`** is the catch-all: every *custom* field populated on the
issue that no canonical name claimed, as a `MAP<STRING, STRING>` keyed on the
field's display name and holding its JSON. It exists so that a field somebody
has not got round to standardising is still reachable::

    SELECT payload_fields['Acceptance Criteria'] FROM main.bronze.silver_issue_current;

Values are the field's JSON text - `{"value":"Payments"}` for an option, `12.0`
for a number - except plain strings, which are unquoted. `parse_json()` anything
you want to reach into.

Why the ids stay STRING
-----------------------
`docs/pipeline.md` says the numeric-looking bronze keys should be cast "once, in
silver". They are not, and that is a decision rather than an omission. The silver
dimensions are thin views over bronze, so a cast would have to be applied in two
places - the fact and the dimension - from two different pieces of code, and a
mismatch between them is a join that silently returns nothing. That failure mode
is worse than `ORDER BY CAST(project_id AS BIGINT)`. Silver keeps bronze's string
keys and stays joinable to bronze; gold, which is one layer and one author, is
where a uniform cast is cheap.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .fieldmap import (
    SEVERITY_ERROR,
    SEVERITY_WARNING,
    FieldMap,
    MappingProblem,
    Resolution,
    column_sql,
    load_field_map,
    read_sql,
    resolve,
    resolve_field_map_path,
    unclaimed_custom_field_predicate,
)

# ---------------------------------------------------------------------------
# Dataset names
# ---------------------------------------------------------------------------

#: The issue tables, in the two flavours the layer exists to provide.
ISSUE_CURRENT = "issue_current"
ISSUE_SCD2 = "issue_scd2"

#: Analytics-shaped facts around the issue spine. Each is at the grain a gold
#: model would aggregate, not at a grain gold would have to un-pick.
ISSUE_STATUS_HISTORY = "issue_status_history"
ISSUE_CHANGE = "issue_change"
ISSUE_SPRINT = "issue_sprint"
ISSUE_LINK = "issue_link"
ISSUE_WORKLOG = "issue_worklog"
ISSUE_HIERARCHY = "issue_hierarchy"
ISSUE_DELIVERY = "issue_delivery"

#: The mapping made visible: what it resolved to, and what is wrong with it.
FIELD_MAPPING = "field_mapping"
FIELD_MAPPING_ERROR = "field_mapping_error"

#: Everything silver publishes that is not a dimension view.
SILVER_FACTS = (
    FIELD_MAPPING,
    FIELD_MAPPING_ERROR,
    ISSUE_CURRENT,
    ISSUE_SCD2,
    ISSUE_STATUS_HISTORY,
    ISSUE_CHANGE,
    ISSUE_SPRINT,
    ISSUE_LINK,
    ISSUE_WORKLOG,
    ISSUE_HIERARCHY,
    ISSUE_DELIVERY,
)


def dimension_entities() -> tuple[str, ...]:
    """The bronze reference entities silver republishes as dimension views.

    Read off the extractor's registry rather than listed here, so a new
    `FullSpec` gains a silver dimension on the next deploy exactly as it gains a
    bronze table - one dict entry, still.
    """
    from .specs import FULL_REFRESH_ENTITIES  # noqa: PLC0415 - avoids an import cycle

    return FULL_REFRESH_ENTITIES


# ---------------------------------------------------------------------------
# System columns
# ---------------------------------------------------------------------------


def _v(path: str, typ: str = "string") -> str:
    return f"try_variant_get(payload, '$.{path}', '{typ}')"


def _ts(path: str) -> str:
    return read_sql(f"$.{path}", "timestamp")


def _date(path: str) -> str:
    return read_sql(f"$.{path}", "date")


def _names(path: str) -> str:
    """`name` off each element of an array-of-objects field (components, versions)."""
    return (
        f"filter(transform({_v(path, 'array<variant>')}, "
        f"x -> try_variant_get(x, '$.name', 'string')), v -> v IS NOT NULL)"
    )


def _ids(path: str) -> str:
    return (
        f"filter(transform({_v(path, 'array<variant>')}, "
        f"x -> try_variant_get(x, '$.id', 'string')), v -> v IS NOT NULL)"
    )


#: `(column, sql over payload, kind)`. `kind` is `array` or `scalar`, and is only
#: consulted when building the SCD2 change hash - an array has to be sorted
#: before it is hashed or Jira handing back the same sprint list in a different
#: order invents a version that never happened.
SYSTEM_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("issue_key", _v("key"), "scalar"),
    ("project_id", _v("fields.project.id"), "scalar"),
    ("project_key", _v("fields.project.key"), "scalar"),
    ("project_name", _v("fields.project.name"), "scalar"),
    ("issue_type_id", _v("fields.issuetype.id"), "scalar"),
    ("issue_type_name", _v("fields.issuetype.name"), "scalar"),
    ("issue_type_hierarchy_level", _v("fields.issuetype.hierarchyLevel", "int"), "scalar"),
    ("is_subtask", _v("fields.issuetype.subtask", "boolean"), "scalar"),
    ("parent_issue_id", _v("fields.parent.id"), "scalar"),
    ("parent_issue_key", _v("fields.parent.key"), "scalar"),
    ("summary", _v("fields.summary"), "scalar"),
    ("status_id", _v("fields.status.id"), "scalar"),
    ("status_name", _v("fields.status.name"), "scalar"),
    # 'new' / 'indeterminate' / 'done' - the vocabulary bronze.status_category
    # uses, so it joins, and the only status attribute that is stable enough to
    # base a cycle-time definition on. Workflow names are not.
    ("status_category_key", _v("fields.status.statusCategory.key"), "scalar"),
    ("status_category_name", _v("fields.status.statusCategory.name"), "scalar"),
    ("priority_id", _v("fields.priority.id"), "scalar"),
    ("priority_name", _v("fields.priority.name"), "scalar"),
    ("resolution_id", _v("fields.resolution.id"), "scalar"),
    ("resolution_name", _v("fields.resolution.name"), "scalar"),
    ("assignee_account_id", _v("fields.assignee.accountId"), "scalar"),
    ("assignee_display_name", _v("fields.assignee.displayName"), "scalar"),
    ("reporter_account_id", _v("fields.reporter.accountId"), "scalar"),
    ("reporter_display_name", _v("fields.reporter.displayName"), "scalar"),
    ("creator_account_id", _v("fields.creator.accountId"), "scalar"),
    ("security_level_id", _v("fields.security.id"), "scalar"),
    ("labels", _v("fields.labels", "array<string>"), "array"),
    ("component_ids", _ids("fields.components"), "array"),
    ("component_names", _names("fields.components"), "array"),
    ("fix_version_ids", _ids("fields.fixVersions"), "array"),
    ("fix_version_names", _names("fields.fixVersions"), "array"),
    ("affects_version_names", _names("fields.versions"), "array"),
    ("created_at", _ts("fields.created"), "scalar"),
    ("updated_at", _ts("fields.updated"), "scalar"),
    ("resolved_at", _ts("fields.resolutiondate"), "scalar"),
    ("status_changed_at", _ts("fields.statuscategorychangedate"), "scalar"),
    # Date, not instant: Jira stores a due date with no time component, and
    # widening it to a timestamp invents a midnight in some timezone.
    ("due_date", _date("fields.duedate"), "scalar"),
    ("original_estimate_seconds", _v("fields.timeoriginalestimate", "bigint"), "scalar"),
    ("remaining_estimate_seconds", _v("fields.timeestimate", "bigint"), "scalar"),
    ("time_spent_seconds", _v("fields.timespent", "bigint"), "scalar"),
    ("aggregate_time_spent_seconds", _v("fields.aggregatetimespent", "bigint"), "scalar"),
    (
        "aggregate_original_estimate_seconds",
        _v("fields.aggregatetimeoriginalestimate", "bigint"),
        "scalar",
    ),
    ("watch_count", _v("fields.watches.watchCount", "int"), "scalar"),
    ("comment_count", _v("fields.comment.total", "int"), "scalar"),
    ("vote_count", _v("fields.votes.votes", "int"), "scalar"),
    ("subtask_count", f"size({_v('fields.subtasks', 'array<variant>')})", "scalar"),
)

SYSTEM_COLUMN_NAMES = tuple(name for name, _sql, _kind in SYSTEM_COLUMNS)

#: Carried through from bronze so a silver row can always be traced back to the
#: extractor run that produced it.
AUDIT_COLUMNS = ("_seq", "_row_seq", "_extracted_at", "_run_id")

#: The catch-all map, which is never part of the SCD2 change hash - it is joined
#: on *after* the distinct states have been worked out, so it cannot be an input
#: to deciding what a distinct state is.
PAYLOAD_FIELDS_COLUMN = "payload_fields"


# ---------------------------------------------------------------------------
# Change classification (used by issue_change and the delivery fact)
# ---------------------------------------------------------------------------

#: Jira names changelog entries by display name, not field id, and the display
#: name is localised and renameable. So match on both, and let the canonical
#: mapping carry the custom fields - `canonical_name` is joined on before this
#: runs, which is what makes "the sprint field" work when it is
#: `customfield_11020` here and `customfield_10007` in the next site.
CHANGE_CATEGORY_SQL = """CASE
        WHEN field_id = 'status'                                    THEN 'status'
        WHEN field_id = 'resolution'                                THEN 'resolution'
        WHEN field_id = 'assignee'                                  THEN 'assignment'
        WHEN field_id = 'duedate'
          OR canonical_name IN ('start_date', 'target_end_date')    THEN 'schedule'
        WHEN field_id IN ('timeoriginalestimate', 'timeestimate')
          OR canonical_name = 'story_points'                        THEN 'estimate'
        WHEN canonical_name IN ('sprint_ids', 'sprint_names')
          OR lower(field_name) = 'sprint'                           THEN 'sprint'
        WHEN field_id IN ('fixVersions', 'parent', 'issuetype')
          OR canonical_name = 'epic_key'
          OR lower(field_name) IN ('epic link', 'parent link')      THEN 'scope'
        WHEN field_id IN ('priority', 'labels', 'components')
          OR canonical_name IN ('team_name', 'severity')            THEN 'classification'
        ELSE 'other'
    END"""


# ---------------------------------------------------------------------------
# The configuration a silver module needs
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SilverConfig:
    """One environment's mapping, resolved into column definitions.

    Built once per pipeline update and cached, because every silver module needs
    the same answer and re-reading the file per module would let two of them
    disagree if somebody edited it mid-deploy.
    """

    field_map: FieldMap
    resolution: Resolution
    canonical_columns: tuple[tuple[str, str], ...]
    tracked_columns: tuple[str, ...]
    problems: tuple[MappingProblem, ...]

    # ------------------------------------------------------------- vocabulary

    @property
    def canonical_names(self) -> tuple[str, ...]:
        return tuple(name for name, _sql in self.canonical_columns)

    @property
    def standard_columns(self) -> tuple[str, ...]:
        """Every column both issue tables publish, in order, minus the audit tail."""
        return SYSTEM_COLUMN_NAMES + self.canonical_names

    @property
    def environment(self) -> str:
        return self.field_map.environment

    def canonical_or_null(self, name: str, spark_type: str) -> str:
        """Read a canonical column, or a typed NULL if this environment lacks it.

        The delivery facts lean on a handful of canonical names - `story_points`
        for commitment maths, `sprint_ids` for membership, `epic_key` for the
        portfolio rollup - and none of them is guaranteed to be in the file. Every
        fact keeps its full column set either way, so a mapping that has not got
        round to `story_points` yet costs you one NULL column rather than a
        dashboard that fails to parse.
        """
        return name if name in self.canonical_names else f"CAST(NULL AS {spark_type})"

    # ---------------------------------------------------------------- shaping

    def standardise(self, source: Any, audit: tuple[str, ...] = AUDIT_COLUMNS) -> Any:
        """`(issue_id, payload, audit...)` -> the full standardised column set.

        Two passes on purpose. A canonical column's `CASE` tests `project_key`,
        and SQL cannot reference an alias defined in the same `SELECT`, so the
        system columns have to land first. `payload` survives both passes because
        `payload_field_map` still needs it; the caller drops it at the end.
        """
        system = [f"{sql} AS {name}" for name, sql, _kind in SYSTEM_COLUMNS]
        canonical = [f"{sql} AS {name}" for name, sql in self.canonical_columns]
        return source.selectExpr("issue_id", *system, "payload", *audit).selectExpr(
            "issue_id", *SYSTEM_COLUMN_NAMES, *canonical, "payload", *audit
        )

    def payload_field_map(
        self, standardised: Any, keys: tuple[str, ...], field_labels: Any
    ) -> Any:
        """The unclaimed custom fields, as one `MAP<STRING, STRING>` per row.

        `from_json(..., 'map<string,string>')` over the JSON text of `fields` is
        what keeps this to a single explode: every field arrives as its own JSON,
        whatever shape it is, with no schema to drift. The alternative - a column
        per custom field - is exactly the thousand-column table bronze refuses to
        build.

        Keys are unique by construction: a JSON object cannot repeat a key, and
        `field_labels` is one row per field id, so `map_from_entries` cannot hit
        a duplicate.
        """
        from pyspark.sql import functions as F  # noqa: PLC0415 - Spark only exists in the pipeline

        exploded = standardised.selectExpr(
            *keys,
            "project_key",
            "explode(from_json(CAST(try_variant_get(payload, '$.fields') AS STRING), "
            "'map<string,string>')) AS (field_id, value_json)",
        )
        kept = exploded.where(
            "value_json IS NOT NULL AND value_json <> 'null' AND value_json <> ''"
        ).where(self.unclaimed_predicate)
        return (
            kept.join(field_labels, ["field_id"], "left")
            .selectExpr(*keys, "coalesce(field_label, field_id) AS entry_name", "value_json")
            .groupBy(*keys)
            .agg(
                F.map_from_entries(
                    F.collect_list(F.struct("entry_name", "value_json"))
                ).alias(PAYLOAD_FIELDS_COLUMN)
            )
        )

    @property
    def unclaimed_predicate(self) -> str:
        return unclaimed_custom_field_predicate(self.resolution)

    # ------------------------------------------------------------------- scd2

    @property
    def state_hash_sql(self) -> str:
        """A digest of the tracked columns: the definition of "a distinct state".

        Arrays are sorted first, so a reordered sprint list is not a new state.
        NULL is a value, and gets its own marker rather than collapsing into the
        empty string - `assignee_display_name` going from unset to '' is a real
        change and one of the two spellings people actually hit.

        `\\u001f` (unit separator) is the field separator for the same reason it
        exists in ASCII: no Jira field value contains it, so no combination of
        values can be re-cut into a different combination with the same digest.
        """
        parts = []
        for name in self.tracked_columns:
            kind = self._kind(name)
            value = f"array_sort({name})" if kind == "array" else name
            parts.append(f"coalesce(CAST({value} AS STRING), '\\u0001')")
        return "sha2(concat_ws('\\u001f', " + ", ".join(parts) + "), 256)"

    def _kind(self, column: str) -> str:
        for name, _sql, kind in SYSTEM_COLUMNS:
            if name == column:
                return kind
        field = next((f for f in self.field_map.fields if f.name == column), None)
        return "array" if field is not None and field.is_array else "scalar"

    # ------------------------------------------------------------ diagnostics

    def problem_rows(self) -> list[tuple[str | None, ...]]:
        """The static problems, ready for `spark.createDataFrame`.

        Everything knowable from the file alone. The checks that need Jira - does
        this field id exist here, does this project - are joins, and live in the
        pipeline module.
        """
        return [
            (
                problem.severity,
                problem.check,
                problem.canonical_name,
                problem.project_key,
                problem.field_id,
                problem.message,
            )
            for problem in self.problems
        ]


PROBLEM_SCHEMA = (
    "severity string, check_name string, canonical_name string, "
    "project_key string, field_id string, message string"
)


def build_config(field_map: FieldMap) -> SilverConfig:
    resolution = resolve(field_map)
    canonical = tuple(
        (field.name, column_sql(resolution, field)) for field in field_map.fields
    )
    tracked, problems = _resolve_tracked(field_map, tuple(name for name, _ in canonical))
    return SilverConfig(
        field_map=field_map,
        resolution=resolution,
        canonical_columns=canonical,
        tracked_columns=tracked,
        problems=tuple(resolution.problems) + tuple(problems),
    )


def _resolve_tracked(
    field_map: FieldMap, canonical_names: tuple[str, ...]
) -> tuple[tuple[str, ...], list[MappingProblem]]:
    """Turn `scd2.tracked_columns` into a concrete, validated column list.

    `*` means every standardised column - system and canonical - and deliberately
    *not* `payload_fields`. Two reasons, one practical and one structural: a map
    of every unmapped custom field changes constantly, so tracking it would make
    almost every extraction a new version; and it is computed after the distinct
    states are known, so it cannot be an input to working them out. Naming it
    explicitly says so rather than silently doing nothing.
    """
    available = SYSTEM_COLUMN_NAMES + canonical_names
    if field_map.tracks_everything:
        return available, []

    problems: list[MappingProblem] = []
    kept: list[str] = []
    for column in field_map.tracked_columns:
        if column == PAYLOAD_FIELDS_COLUMN:
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "untrackable_column",
                    f"`scd2.tracked_columns` names {column!r}, which cannot be tracked: "
                    "it is derived after the distinct states have been identified, and "
                    "it changes whenever any unmapped custom field changes. Track the "
                    "canonical column you care about instead, or map the field.",
                )
            )
            continue
        if column not in available:
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "unknown_tracked_column",
                    f"`scd2.tracked_columns` names {column!r}, which is not a silver "
                    "issue column. It is ignored, so changes to it will not create a "
                    "new version. Canonical names available here: "
                    + (", ".join(canonical_names) or "(none)"),
                    canonical_name=column,
                )
            )
            continue
        kept.append(column)

    if not kept:
        problems.append(
            MappingProblem(
                SEVERITY_WARNING,
                "empty_tracked_columns",
                "no column in `scd2.tracked_columns` resolved, so every column is "
                "tracked instead. A history keyed on nothing would collapse every "
                "issue to one row and look like the SCD2 table was working.",
            )
        )
        return available, problems

    return tuple(dict.fromkeys(kept)), problems


# ---------------------------------------------------------------------------
# Entry point for the pipeline modules
# ---------------------------------------------------------------------------

_CACHE: dict[str, SilverConfig] = {}


def silver_config(spark: Any, module_file: str | None = None) -> SilverConfig:
    """Load `conf/<env>.yml` for the environment this pipeline is deployed to.

    `module_file` is only the off-platform fallback, for when no
    `jira.field_map_path` is configured: pass `globals().get("__file__")` rather
    than `__file__`, because the pipeline runs these modules as notebooks and a
    notebook has no `__file__` to reference.

    Cached per resolved path: the pipeline loads each silver module separately,
    and all of them need the same answer.
    """
    environment = spark.conf.get("jira.field_map_env", "dev")
    path = resolve_field_map_path(
        spark.conf.get("jira.field_map_path", ""), environment, module_file
    )
    key = str(Path(path).resolve())
    if key not in _CACHE:
        _CACHE[key] = build_config(load_field_map(path, environment))
    return _CACHE[key]


def field_label_catalogue(issue_fields: Any) -> Any:
    """`field_id -> display name`, disambiguated.

    Jira does not enforce unique custom field names, and a site that has been
    running for years usually has two or three "Team" fields left over from
    different projects. Colliding names are qualified with the id, so a
    `payload_fields` key always identifies exactly one field.
    """
    return issue_fields.selectExpr(
        "field_id",
        "field_name",
        "count(*) OVER (PARTITION BY lower(field_name)) AS name_uses",
    ).selectExpr(
        "field_id",
        "CASE WHEN field_name IS NULL OR field_name = '' THEN field_id "
        "WHEN name_uses > 1 THEN concat(field_name, ' [', field_id, ']') "
        "ELSE field_name END AS field_label",
    )


__all__ = [
    "AUDIT_COLUMNS",
    "CHANGE_CATEGORY_SQL",
    "FIELD_MAPPING",
    "FIELD_MAPPING_ERROR",
    "ISSUE_CHANGE",
    "ISSUE_CURRENT",
    "ISSUE_DELIVERY",
    "ISSUE_HIERARCHY",
    "ISSUE_LINK",
    "ISSUE_SCD2",
    "ISSUE_SPRINT",
    "ISSUE_STATUS_HISTORY",
    "ISSUE_WORKLOG",
    "PAYLOAD_FIELDS_COLUMN",
    "PROBLEM_SCHEMA",
    "SILVER_FACTS",
    "SYSTEM_COLUMNS",
    "SYSTEM_COLUMN_NAMES",
    "SilverConfig",
    "build_config",
    "dimension_entities",
    "field_label_catalogue",
    "silver_config",
]
