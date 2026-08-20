"""The silver layer's vocabulary: what a standardised Jira issue looks like.

Bronze answers "what did Jira say". Silver answers "what does the business
mean" - one column set, the same in every environment, with the per-site custom
field numbers resolved out of the way by `conf/<env>.yml` (see `fieldmap.py`).

Everything here is either a string of SQL or a small DataFrame recipe, and the
whole module is importable without a `spark` - the same reason `jira_lakehouse
.naming` lives in the wheel. The pipeline sources in `..pipelines.silver` are
thin: they decide what to publish, this decides what the columns are.

Three column groups
-------------------
**System columns** are the fields every Jira issue has, projected out of the
`payload` VARIANT that bronze landed. One set of definitions therefore covers all
three issue tables: `silver_issue_current` standardises the payloads as they
stream in, `silver_issue_scd2` standardises every payload bronze ever held, and
`silver_issue_scd2_changelog` standardises the newest one as its replay anchor.

**Canonical columns** come from the environment's mapping file. Their SQL is a
`CASE` over `project_key`, because which custom field backs `story_points`
depends on the project - see `fieldmap.column_sql`.

**`payload`** is the escape hatch: the verbatim Jira object bronze landed,
carried through unchanged. Everything the two groups above did not name is still
reachable from it - the ADF `description`, `environment`, the attachment list,
`workratio`, and the parts of a claimed custom field that a narrow `extract` did
not read::

    SELECT payload:fields.description,
           payload:fields.attachment[0].filename::string
    FROM   main.bronze.silver_issue_current;

Every silver dataset carries `payload` and the extraction stamps, with one
deliberate exception: `silver_issue_scd2_changelog`, whose rows were reconstructed
rather than landed, so there is no single payload that produced any of them
(`CHANGELOG_OMITTED_COLUMNS` says so). Everywhere else "there is always a way back
to what Jira sent" holds, and `tests/test_child_projection.py` pins it - a reshape
is exactly where a tail gets forgotten, and nothing about the result looks wrong
until somebody needs it.

Why the ids stay STRING
-----------------------
Every numeric-looking key silver publishes is a STRING, and that is a decision
rather than an omission. Seven of the 22 reference keys are not numbers at all
(see `reference.py`), so a uniform BIGINT rule is impossible; and casting only
*some* of them would put the cast in two places - the fact and the dimension -
written by two different pieces of code, where a mismatch is a join that silently
returns nothing. That failure mode is worse than `ORDER BY CAST(project_id AS
BIGINT)`. Silver keeps the strings Jira sent and stays self-consistent; gold,
which is one layer and one author, is where a uniform cast is cheap.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..specs import FULL_REFRESH_ENTITIES
from .fieldmap import (
    JIRA_TS,
    SCALAR_TYPES,
    SCD2_CHANGELOG_TABLE,
    SCD2_TABLE,
    SEVERITY_ERROR,
    SEVERITY_WARNING,
    CanonicalField,
    FieldMap,
    MappingProblem,
    Resolution,
    ResolvedSource,
    column_sql,
    load_field_map,
    read_sql,
    resolve,
    resolve_field_map_path,
)

# ---------------------------------------------------------------------------
# Dataset names
# ---------------------------------------------------------------------------

#: The issue tables, in the three flavours the layer exists to provide. The two
#: history tables take their names from `fieldmap`, which is also where the
#: mapping file's per-table `tracked_columns` blocks are keyed by them - one
#: definition, so the block name in `conf/<env>.yml` is always the table name.
ISSUE_CURRENT = "issue_current"
ISSUE_SCD2 = SCD2_TABLE
ISSUE_SCD2_CHANGELOG = SCD2_CHANGELOG_TABLE

#: The facts around the issue spine, at transaction grain. Each is a *reshaping*
#: of one bronze table - the changelog, the links, the worklogs - into the grain
#: and the vocabulary a query can use directly. Nothing here aggregates or scores;
#: that is gold's job, and keeping the line there is what stops silver
#: accumulating opinions everybody has to agree with.
ISSUE_CHANGE = "issue_change"
ISSUE_LINK = "issue_link"
ISSUE_WORKLOG = "issue_worklog"

#: Internal: worklogs after AUTO CDC, before issue deletes are cascaded into
#: them. Published because a Lakeflow AUTO CDC target has to be a real streaming
#: table, not because anybody should query it - `ISSUE_WORKLOG` is the one to
#: read, and its comment says so.
ISSUE_WORKLOG_SCD = "issue_worklog_scd"

#: Internal: issue states after AUTO CDC SCD2, with the interval still spelled
#: `__START_AT` / `__END_AT` and typed as the sequence struct. Same reason as
#: `ISSUE_WORKLOG_SCD` - an AUTO CDC target has to be a real streaming table -
#: and `ISSUE_SCD2` is the one to read, being the same rows with the interval
#: unwrapped into timestamps.
ISSUE_SCD2_STATES = "issue_scd2_states"

#: The per-issue child collections, at their own grain. Straight projections
#: rather than reshapings - the grain Jira returns is already the grain you want -
#: so they are named for the row rather than for the collection: one comment, one
#: watcher, one field value.
ISSUE_COMMENT = "issue_comment"
ISSUE_FIELD_VALUE = "issue_field_value"
ISSUE_WATCHER = "issue_watcher"

#: The Jira audit log. Every category, not only the issue deletes it is read for.
#: Named for the entity rather than for the row, like the dimension views, because
#: that is what `specs.INCREMENTAL_ENTITIES` calls it and the bronze table under
#: it keeps the same name.
AUDIT_RECORDS = "audit_records"

#: The mapping made visible: what it resolved to, and what is wrong with it.
FIELD_MAPPING = "field_mapping"
FIELD_MAPPING_ERROR = "field_mapping_error"

#: Everything silver publishes that is not a dimension view.
SILVER_FACTS = (
    FIELD_MAPPING,
    FIELD_MAPPING_ERROR,
    ISSUE_CURRENT,
    ISSUE_SCD2,
    ISSUE_SCD2_STATES,
    ISSUE_SCD2_CHANGELOG,
    ISSUE_CHANGE,
    ISSUE_COMMENT,
    ISSUE_FIELD_VALUE,
    ISSUE_LINK,
    ISSUE_WATCHER,
    ISSUE_WORKLOG,
    ISSUE_WORKLOG_SCD,
    AUDIT_RECORDS,
)


def dimension_entities() -> tuple[str, ...]:
    """The full-refresh entities silver publishes as dimension views.

    Read off the extractor's registry rather than listed here, so a new
    `FullSpec` gains a silver dimension on the next deploy exactly as it gains a
    bronze landing table - one dict entry, still. What columns each one carries
    is `reference.REFERENCE`.
    """
    return FULL_REFRESH_ENTITIES


# ---------------------------------------------------------------------------
# System columns
# ---------------------------------------------------------------------------


#: `(sql over payload, the type that sql yields)`. The type travels *with* the
#: expression rather than being written out beside it, because
#: `SilverConfig.issue_table_ddl` has to declare it to the pipeline and a
#: hand-copied second answer would drift the first time somebody changed one and
#: not the other - silently, since a wrong declared type reads as NULL.
Projection = tuple[str, str]


def _v(path: str, typ: str = "string") -> Projection:
    return f"try_variant_get(payload, '$.{path}', '{typ}')", typ


def _ts(path: str) -> Projection:
    return read_sql(f"$.{path}", "timestamp"), "timestamp"


def _date(path: str) -> Projection:
    return read_sql(f"$.{path}", "date"), "date"


def _names(path: str) -> Projection:
    """`name` off each element of an array-of-objects field (components, versions)."""
    array, _ = _v(path, "array<variant>")
    return (
        f"filter(transform({array}, "
        f"x -> try_variant_get(x, '$.name', 'string')), v -> v IS NOT NULL)",
        "array<string>",
    )


def _ids(path: str) -> Projection:
    array, _ = _v(path, "array<variant>")
    return (
        f"filter(transform({array}, "
        f"x -> try_variant_get(x, '$.id', 'string')), v -> v IS NOT NULL)",
        # String, not bigint: these are Jira ids, and every other id column in
        # silver is a string. The `id` in the payload is a string too.
        "array<string>",
    )


def _size(path: str) -> Projection:
    """How many elements an array field holds, without publishing the array."""
    array, _ = _v(path, "array<variant>")
    return f"size({array})", "int"


def _col(name: str, projection: Projection, kind: str = "scalar") -> tuple[str, str, str, str]:
    """One `SYSTEM_COLUMNS` entry, with the type unpacked out of the projection."""
    sql, typ = projection
    return name, sql, kind, typ


#: `(column, sql over payload, kind, type)`. `kind` is `array` or `scalar`, and
#: is only consulted when building the SCD2 change hash - an array has to be
#: sorted before it is hashed or Jira handing back the same sprint list in a
#: different order invents a version that never happened. `type` is whatever the
#: sql yields, and is here so `issue_table_ddl` can declare the table's schema
#: from the same definitions the projection is built from.
SYSTEM_COLUMNS: tuple[tuple[str, str, str, str], ...] = (
    _col("issue_key", _v("key")),
    _col("project_id", _v("fields.project.id")),
    _col("project_key", _v("fields.project.key")),
    _col("project_name", _v("fields.project.name")),
    _col("issue_type_id", _v("fields.issuetype.id")),
    _col("issue_type_name", _v("fields.issuetype.name")),
    _col("issue_type_hierarchy_level", _v("fields.issuetype.hierarchyLevel", "int")),
    _col("is_subtask", _v("fields.issuetype.subtask", "boolean")),
    _col("parent_issue_id", _v("fields.parent.id")),
    _col("parent_issue_key", _v("fields.parent.key")),
    _col("summary", _v("fields.summary")),
    _col("status_id", _v("fields.status.id")),
    _col("status_name", _v("fields.status.name")),
    # 'new' / 'indeterminate' / 'done' - the vocabulary silver_status_category
    # uses, so it joins, and the only status attribute that is stable enough to
    # base a cycle-time definition on. Workflow names are not.
    _col("status_category_key", _v("fields.status.statusCategory.key")),
    _col("status_category_name", _v("fields.status.statusCategory.name")),
    _col("priority_id", _v("fields.priority.id")),
    _col("priority_name", _v("fields.priority.name")),
    _col("resolution_id", _v("fields.resolution.id")),
    _col("resolution_name", _v("fields.resolution.name")),
    _col("assignee_account_id", _v("fields.assignee.accountId")),
    _col("assignee_display_name", _v("fields.assignee.displayName")),
    _col("reporter_account_id", _v("fields.reporter.accountId")),
    _col("reporter_display_name", _v("fields.reporter.displayName")),
    _col("creator_account_id", _v("fields.creator.accountId")),
    _col("security_level_id", _v("fields.security.id")),
    _col("labels", _v("fields.labels", "array<string>"), "array"),
    _col("component_ids", _ids("fields.components"), "array"),
    _col("component_names", _names("fields.components"), "array"),
    _col("fix_version_ids", _ids("fields.fixVersions"), "array"),
    _col("fix_version_names", _names("fields.fixVersions"), "array"),
    _col("affects_version_names", _names("fields.versions"), "array"),
    _col("created_at", _ts("fields.created")),
    _col("updated_at", _ts("fields.updated")),
    _col("resolved_at", _ts("fields.resolutiondate")),
    _col("status_changed_at", _ts("fields.statuscategorychangedate")),
    # Date, not instant: Jira stores a due date with no time component, and
    # widening it to a timestamp invents a midnight in some timezone.
    _col("due_date", _date("fields.duedate")),
    _col("original_estimate_seconds", _v("fields.timeoriginalestimate", "bigint")),
    _col("remaining_estimate_seconds", _v("fields.timeestimate", "bigint")),
    _col("time_spent_seconds", _v("fields.timespent", "bigint")),
    _col("aggregate_time_spent_seconds", _v("fields.aggregatetimespent", "bigint")),
    _col(
        "aggregate_original_estimate_seconds",
        _v("fields.aggregatetimeoriginalestimate", "bigint"),
    ),
    _col("watch_count", _v("fields.watches.watchCount", "int")),
    _col("comment_count", _v("fields.comment.total", "int")),
    _col("vote_count", _v("fields.votes.votes", "int")),
    _col("subtask_count", _size("fields.subtasks")),
)

SYSTEM_COLUMN_NAMES = tuple(name for name, _sql, _kind, _type in SYSTEM_COLUMNS)

#: Carried through from bronze's envelope so a silver row can always be traced
#: back to the extractor run that produced it, with the types `00_landing.py`
#: reads them out of the envelope as - `issue_table_ddl` declares these too.
AUDIT_COLUMN_TYPES: tuple[tuple[str, str], ...] = (
    ("_seq", "bigint"),
    ("_row_seq", "bigint"),
    ("_extracted_at", "timestamp"),
    ("_run_id", "string"),
)

AUDIT_COLUMNS = tuple(name for name, _type in AUDIT_COLUMN_TYPES)

#: The verbatim Jira object bronze landed, republished so nothing Jira sent is out
#: of reach from silver. Never part of the SCD2 change hash - see `_resolve_tracked`.
PAYLOAD_COLUMN = "payload"


# ---------------------------------------------------------------------------
# Recovering a column from Jira's changelog (used by issue_scd2_changelog)
# ---------------------------------------------------------------------------
#
# `issue_scd2` reconstructs state from the payloads we happened to land, so it
# sees a change only if a run fell between the two states. Jira's changelog does
# not have that gap: it records every transition whether or not we were running.
# What it does have is a narrower vocabulary - it covers the fields Jira keeps
# history for, in display form - so the two tables trade completeness of columns
# against completeness of time. This block is the vocabulary half of that trade.

#: The two halves of a changelog item. Jira writes the machine value in
#: `from`/`to` and the display value in `fromString`/`toString`; which one a
#: column wants is a property of the column. `status_id` is the first,
#: `status_name` the second, and both come off the same item.
SIDE_ID = "id"
SIDE_TEXT = "text"

#: How a field's history is *spelled*, which decides how it is replayed.
#:
#: `scalar` - the item carries the whole new value, so the value at any instant
#: is the newest item at or before it. No accumulation, and therefore no drift.
#:
#: `set` - Jira logs the multi-value system fields one element at a time, as an
#: add (`to` set, `from` null) or a remove (the reverse). There is no snapshot to
#: look up, so these have to be folded: un-apply every item backwards from the
#: current value to get the starting set, then re-apply forwards. Set algebra is
#: not enough - an element added and then removed after the instant you are
#: asking about cancels out under union/except but not under an ordered fold.
MODE_SCALAR = "scalar"
MODE_SET = "set"

#: `{value}` templates that turn a recovered *string* into the column's declared
#: type. The changelog is display text, so every one of these is a `try_`: a
#: value Jira rendered in the site's locale (`30/Jul/26`) recovers as NULL rather
#: than failing the update.
_TEXT = "{value}"
_BIGINT = "try_cast({value} AS BIGINT)"
_DATE = "try_to_date({value})"
_TIMESTAMP = (
    f'coalesce(try_to_timestamp({{value}}, "{JIRA_TS}"), try_to_timestamp({{value}}))'
)
#: Labels are the one system field logged as a whole *list*: a single
#: space-separated string, empty when the last label is removed.
_WORDS = "filter(split(coalesce({value}, ''), ' '), w -> w <> '')"


@dataclass(frozen=True)
class ChangelogSource:
    """How one silver column is recovered from one Jira changelog field."""

    column: str
    field_id: str
    side: str
    mode: str
    finish: str

    @property
    def is_set(self) -> bool:
        return self.mode == MODE_SET

    def typed_sql(self, recovered: str) -> str:
        """The recovered string expression, cast to the column's type."""
        return self.finish.format(value=recovered)


#: The system columns Jira keeps history for. Everything not named here either
#: cannot move (`created_at`), is derived from something that can
#: (`status_category_key`), or has no history at all - see the three tuples
#: below, which between them have to account for every published column.
SYSTEM_CHANGELOG_SOURCES: tuple[ChangelogSource, ...] = (
    # A project move renames the issue, and Jira logs the two halves separately.
    ChangelogSource("issue_key", "Key", SIDE_TEXT, MODE_SCALAR, _TEXT),
    ChangelogSource("project_id", "project", SIDE_ID, MODE_SCALAR, _TEXT),
    ChangelogSource("project_key", "project", SIDE_TEXT, MODE_SCALAR, _TEXT),
    ChangelogSource("issue_type_id", "issuetype", SIDE_ID, MODE_SCALAR, _TEXT),
    ChangelogSource("issue_type_name", "issuetype", SIDE_TEXT, MODE_SCALAR, _TEXT),
    ChangelogSource("parent_issue_id", "parent", SIDE_ID, MODE_SCALAR, _TEXT),
    ChangelogSource("parent_issue_key", "parent", SIDE_TEXT, MODE_SCALAR, _TEXT),
    ChangelogSource("summary", "summary", SIDE_TEXT, MODE_SCALAR, _TEXT),
    ChangelogSource("status_id", "status", SIDE_ID, MODE_SCALAR, _TEXT),
    ChangelogSource("status_name", "status", SIDE_TEXT, MODE_SCALAR, _TEXT),
    ChangelogSource("priority_id", "priority", SIDE_ID, MODE_SCALAR, _TEXT),
    ChangelogSource("priority_name", "priority", SIDE_TEXT, MODE_SCALAR, _TEXT),
    ChangelogSource("resolution_id", "resolution", SIDE_ID, MODE_SCALAR, _TEXT),
    ChangelogSource("resolution_name", "resolution", SIDE_TEXT, MODE_SCALAR, _TEXT),
    ChangelogSource("assignee_account_id", "assignee", SIDE_ID, MODE_SCALAR, _TEXT),
    ChangelogSource("assignee_display_name", "assignee", SIDE_TEXT, MODE_SCALAR, _TEXT),
    ChangelogSource("reporter_account_id", "reporter", SIDE_ID, MODE_SCALAR, _TEXT),
    ChangelogSource("reporter_display_name", "reporter", SIDE_TEXT, MODE_SCALAR, _TEXT),
    ChangelogSource("security_level_id", "security", SIDE_ID, MODE_SCALAR, _TEXT),
    ChangelogSource("labels", "labels", SIDE_TEXT, MODE_SCALAR, _WORDS),
    ChangelogSource("component_ids", "components", SIDE_ID, MODE_SET, _TEXT),
    ChangelogSource("component_names", "components", SIDE_TEXT, MODE_SET, _TEXT),
    ChangelogSource("fix_version_ids", "fixVersions", SIDE_ID, MODE_SET, _TEXT),
    ChangelogSource("fix_version_names", "fixVersions", SIDE_TEXT, MODE_SET, _TEXT),
    ChangelogSource("affects_version_names", "versions", SIDE_TEXT, MODE_SET, _TEXT),
    ChangelogSource("resolved_at", "resolutiondate", SIDE_TEXT, MODE_SCALAR, _TIMESTAMP),
    ChangelogSource("due_date", "duedate", SIDE_TEXT, MODE_SCALAR, _DATE),
    # The time fields put raw seconds in `from`/`to` and a workday-aware display
    # string ('1d 2h') in the *String halves. Read the machine side.
    ChangelogSource(
        "original_estimate_seconds", "timeoriginalestimate", SIDE_ID, MODE_SCALAR, _BIGINT
    ),
    ChangelogSource("remaining_estimate_seconds", "timeestimate", SIDE_ID, MODE_SCALAR, _BIGINT),
    ChangelogSource("time_spent_seconds", "timespent", SIDE_ID, MODE_SCALAR, _BIGINT),
)

#: Published on the other two issue tables, absent from this one. Jira records no
#: history for any of them, so a reconstructed row could only ever repeat today's
#: value - a comment count dated last March that is really this morning's is
#: worse than no column, because nothing in the row says so. `payload` is the same
#: problem at the widest possible scale. Read `silver_issue_scd2` when the
#: question needs them at a point in time.
CHANGELOG_OMITTED_COLUMNS: tuple[str, ...] = (
    "project_name",
    "aggregate_time_spent_seconds",
    "aggregate_original_estimate_seconds",
    "watch_count",
    "comment_count",
    "vote_count",
    "subtask_count",
    PAYLOAD_COLUMN,
)

#: No changelog entry, and none needed: these do not move over an issue's life,
#: so the anchor payload's value is correct at every instant, not a compromise.
CHANGELOG_IMMUTABLE_COLUMNS: tuple[str, ...] = ("created_at", "creator_account_id")

#: Recovered by joining a silver dimension to a *reconstructed* id, so they track
#: their parent through history: `status_category_key` follows the `status_id`
#: this row replayed, not the issue's status today.
CHANGELOG_DERIVED_COLUMNS: tuple[str, ...] = (
    "issue_type_hierarchy_level",
    "is_subtask",
    "status_category_key",
    "status_category_name",
)

#: Computed from the version's own position in history rather than looked up.
#: `updated_at` is the timestamp of the newest change this row reflects, and
#: `status_changed_at` the last time the status *category* moved at or before it.
CHANGELOG_COMPUTED_COLUMNS: tuple[str, ...] = ("updated_at", "status_changed_at")

#: Real columns that may not open a version. `updated_at` moves on every single
#: transaction - it is this row's own timestamp - so tracking it would put a
#: version on every changelog entry and make the tracked list mean nothing. Same
#: argument as `payload` on the SCD2 table, one level down.
CHANGELOG_UNTRACKABLE_COLUMNS: tuple[str, ...] = ("updated_at",)


def _changelog_provenance() -> dict[str, list[str]]:
    """`system column -> the tuples that claim it`. Every column needs exactly one.

    A canonical column needs no entry: it is replayed if the mapping resolves it
    and published as the same typed NULL it is everywhere else if it does not.
    The system columns are the ones a person has to decide about, and the
    decision is invisible at the call site - a column nobody classified would be
    carried from the anchor payload and published as *today's* value on a row
    dated last March, which is precisely the thing the changelog table exists to
    not do.
    """
    groups = {
        "SYSTEM_CHANGELOG_SOURCES": [s.column for s in SYSTEM_CHANGELOG_SOURCES],
        "CHANGELOG_OMITTED_COLUMNS": list(CHANGELOG_OMITTED_COLUMNS),
        "CHANGELOG_IMMUTABLE_COLUMNS": list(CHANGELOG_IMMUTABLE_COLUMNS),
        "CHANGELOG_DERIVED_COLUMNS": list(CHANGELOG_DERIVED_COLUMNS),
        "CHANGELOG_COMPUTED_COLUMNS": list(CHANGELOG_COMPUTED_COLUMNS),
    }
    claims: dict[str, list[str]] = {name: [] for name in SYSTEM_COLUMN_NAMES}
    for group, columns in groups.items():
        for column in columns:
            if column in claims and group not in claims[column]:
                claims[column].append(group)
    return claims


_MISCLASSIFIED = {
    column: groups
    for column, groups in _changelog_provenance().items()
    if len(groups) != 1
}
if _MISCLASSIFIED:
    # Raised rather than reported, unlike everything driven by `conf/<env>.yml`:
    # this is a mistake in the code above, not in somebody's configuration, and
    # there is no degraded mode that is better than saying so. Same reasoning as
    # the orphan check at the bottom of `silver/reference.py`.
    raise ValueError(
        "every system column must be accounted for exactly once when building "
        f"{ISSUE_SCD2_CHANGELOG}, and these are not: "
        + "; ".join(
            f"{column} -> {groups or 'nothing claims it'}"
            for column, groups in sorted(_MISCLASSIFIED.items())
        )
        + ". Add it to SYSTEM_CHANGELOG_SOURCES if Jira logs a change for it, to "
        "CHANGELOG_OMITTED_COLUMNS if it has no history and must not be published, "
        "or to the immutable/derived/computed tuple that describes it."
    )


def _canonical_side(extract: str | None) -> str:
    """Which half of the changelog item a canonical field wants.

    Decided by the `extract` path, which already says the same thing about the
    payload: `sprint_ids` reads `$[*].id` and therefore wants the item's `to`
    (Jira writes the id list there), while `sprint_names` reads `$[*].name` and
    wants `toString`. An option field's `$.value` is display text too, so
    everything that is not explicitly an id read takes the string side.
    """
    return SIDE_ID if (extract or "").endswith(".id") else SIDE_TEXT


def _element_cast(element_type: str) -> str:
    """One comma-separated element, trimmed and cast. NULL means "drop it"."""
    if element_type == "string":
        return "nullif(trim(x), '')"
    return f"try_cast(trim(x) AS {element_type.upper()})"


def _canonical_finish(field: CanonicalField) -> str:
    """The `{value}` template that types one canonical column's recovered string.

    Multi-value custom fields - sprints, multi-selects - are logged as one
    comma-separated string rather than element by element, which is why they are
    `scalar` mode with a splitting finish rather than `set` mode.
    """
    element = field.element_type
    if element is not None:
        return (
            f"filter(transform(split({{value}}, ','), x -> {_element_cast(element)}), "
            "e -> e IS NOT NULL)"
        )
    if field.type == "date":
        return _DATE
    if field.type == "timestamp":
        return _TIMESTAMP
    if field.type == "string":
        return _TEXT
    if field.type in SCALAR_TYPES:
        return f"try_cast({{value}} AS {field.type.upper()})"
    return f"CAST(NULL AS {field.spark_type})"


def _canonical_source(field: CanonicalField, source: ResolvedSource) -> ChangelogSource:
    return ChangelogSource(
        column=field.name,
        field_id=source.field_id,
        side=_canonical_side(source.extract),
        mode=MODE_SCALAR,
        finish=_canonical_finish(field),
    )


#: Display name -> field id, for the items Jira leaves `fieldId` off. English
#: only, and deliberately: a site running a localised Jira gets `fieldId` on
#: everything except `Key`, which Jira does not translate.
CHANGELOG_FIELD_ID_BY_NAME: tuple[tuple[str, str], ...] = (
    ("key", "Key"),
    ("project", "project"),
    ("issue type", "issuetype"),
    ("parent", "parent"),
    ("summary", "summary"),
    ("status", "status"),
    ("priority", "priority"),
    ("resolution", "resolution"),
    ("assignee", "assignee"),
    ("reporter", "reporter"),
    ("security", "security"),
    ("security level", "security"),
    ("labels", "labels"),
    ("component", "components"),
    ("fix version", "fixVersions"),
    ("version", "versions"),
    ("due date", "duedate"),
    ("resolved", "resolutiondate"),
    ("original estimate", "timeoriginalestimate"),
    ("remaining estimate", "timeestimate"),
    ("time spent", "timespent"),
)


def changelog_field_id_sql(field_id: str = "field_id", field_name: str = "field_name") -> str:
    """`fieldId`, falling back to the display name when Jira did not send one.

    The gap is real rather than theoretical: the issue-key change a project move
    produces is logged with `field: "Key"` and no `fieldId` at all, so without
    this the one transition that renames an issue is invisible. Only consulted
    when `fieldId` is absent, so a site that populates it everywhere never reaches
    the `CASE` and a localised display name costs nothing.
    """
    branches = " ".join(
        f"WHEN '{name}' THEN '{resolved}'" for name, resolved in CHANGELOG_FIELD_ID_BY_NAME
    )
    return f"coalesce({field_id}, CASE lower(trim({field_name})) {branches} ELSE NULL END)"


# ---------------------------------------------------------------------------
# Change classification (used by issue_change)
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
    changelog_tracked_columns: tuple[str, ...]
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

    # ------------------------------------------------------------- declaring

    @property
    def issue_table_ddl(self) -> str:
        """`silver_issue_current`'s published schema, as a SQL DDL string.

        Declared on `create_streaming_table` rather than left to the AUTO CDC
        flow to discover, because **seven materialized views batch-read that
        table** - the three children, three of the facts, and the mapping-error
        table - and the pipeline resolves their reads during graph analysis,
        which runs before any flow has written a row. With no declared schema
        there is nothing to resolve them against on a schema where the table has
        never been created, and the first update of a new environment fails with
        `TABLE_OR_VIEW_NOT_FOUND` naming a table it is itself about to create.
        Every later update finds it there and the problem disappears, which is
        what makes this worth declaring rather than working around by hand.

        Every type here comes from the expression that produces the column - the
        system columns carry theirs through `SYSTEM_COLUMNS`, the canonical ones
        take the `type:` out of the mapping file - so the declaration cannot
        drift from the projection. It does mean the schema is environment
        specific, since the canonical columns are; that is correct, and it is why
        this is generated per update rather than written down anywhere.

        `_op` is absent on purpose: it rides the stream in beside the audit tail
        so the flow can read a delete, and `except_column_list` drops it again
        before the table. `__START_AT` / `__END_AT` are absent because this is the
        SCD1 target - the SCD2 one publishes an interval and is not declared here.
        """
        columns = [
            ("issue_id", "string"),
            *((name, typ) for name, _sql, _kind, typ in SYSTEM_COLUMNS),
            *self.canonical_types,
            (PAYLOAD_COLUMN, "variant"),
            *AUDIT_COLUMN_TYPES,
        ]
        return ", ".join(f"{name} {typ.upper()}" for name, typ in columns)

    @property
    def canonical_types(self) -> tuple[tuple[str, str], ...]:
        """Each canonical column and the type it is published as.

        `spark_type` rather than the raw `type:`, so an unsupported declaration
        lands as STRING here exactly as it does in the `CAST(NULL AS ...)` the
        projection falls back to. The two have to agree or the declared schema
        and the column disagree on a field nobody has mapped yet.
        """
        return tuple((field.name, field.spark_type) for field in self.field_map.fields)

    # ---------------------------------------------------------------- shaping

    def standardise(self, source: Any, audit: tuple[str, ...] = AUDIT_COLUMNS) -> Any:
        """`(issue_id, payload, audit...)` -> the full standardised column set.

        Two passes on purpose. A canonical column's `CASE` tests `project_key`,
        and SQL cannot reference an alias defined in the same `SELECT`, so the
        system columns have to land first. `payload` survives both passes because
        it is published: it is the last column before the audit tail on every
        issue table that carries it.

        `audit` is a parameter rather than a constant because
        `silver_issue_current` standardises a *stream* on its way into an AUTO CDC
        flow, and that needs `_op` to ride along beside the audit tail so the flow
        can read it. `except_column_list` drops it again before it reaches the
        table, so the published column set is the same either way.
        """
        system = [f"{sql} AS {name}" for name, sql, _kind, _type in SYSTEM_COLUMNS]
        canonical = [f"{sql} AS {name}" for name, sql in self.canonical_columns]
        return source.selectExpr("issue_id", *system, "payload", *audit).selectExpr(
            "issue_id", *SYSTEM_COLUMN_NAMES, *canonical, "payload", *audit
        )

    # ------------------------------------------------------------------- scd2

    @property
    def state_hash_sql(self) -> str:
        """A digest of the tracked columns: the definition of "a distinct state"."""
        return self.hash_sql(self.tracked_columns)

    def hash_sql(self, columns: tuple[str, ...]) -> str:
        """A digest over a column list, used by both history tables.

        Arrays are sorted first, so a reordered sprint list is not a new state.
        NULL is a value, and gets its own marker rather than collapsing into the
        empty string - `assignee_display_name` going from unset to '' is a real
        change and one of the two spellings people actually hit.

        `\\u001f` (unit separator) is the field separator for the same reason it
        exists in ASCII: no Jira field value contains it, so no combination of
        values can be re-cut into a different combination with the same digest.
        """
        parts = []
        for name in columns:
            kind = self._kind(name)
            value = f"array_sort({name})" if kind == "array" else name
            parts.append(f"coalesce(CAST({value} AS STRING), '\\u0001')")
        return "sha2(concat_ws('\\u001f', " + ", ".join(parts) + "), 256)"

    def _kind(self, column: str) -> str:
        for name, _sql, kind, _type in SYSTEM_COLUMNS:
            if name == column:
                return kind
        field = next((f for f in self.field_map.fields if f.name == column), None)
        return "array" if field is not None and field.is_array else "scalar"

    # -------------------------------------------------------- changelog scd2

    @property
    def changelog_columns(self) -> tuple[str, ...]:
        """What `issue_scd2_changelog` publishes, in the other tables' order.

        The same column set minus the ones Jira keeps no history for, so a query
        written against `silver_issue_scd2` mostly moves across unchanged and the
        columns that do not survive the move are missing rather than wrong.
        """
        return tuple(c for c in self.standard_columns if c not in CHANGELOG_OMITTED_COLUMNS)

    @property
    def changelog_site_sources(self) -> tuple[ChangelogSource, ...]:
        """Field-id -> column, for every project: system fields and `*` rules."""
        canonical = tuple(
            _canonical_source(field, source)
            for field in self.field_map.fields
            if (source := self.resolution.site.get(field.name)) is not None
        )
        return SYSTEM_CHANGELOG_SOURCES + canonical

    @property
    def changelog_project_sources(self) -> tuple[tuple[str, ChangelogSource], ...]:
        """`(project, source)` for the named-project rules.

        These *replace* the site rules for their (project, field id) rather than
        adding to them, which is how the shadowing rule reaches the changelog: in
        a project where `tshirt_size` claims `customfield_11016`, an item on that
        field must not also be replayed into `story_points`.
        """
        rows: list[tuple[str, ChangelogSource]] = []
        by_name = {f.name: f for f in self.field_map.fields}
        for project in sorted(self.resolution.by_project):
            for name, source in sorted(self.resolution.by_project[project].items()):
                field = by_name.get(name)
                if field is not None:
                    rows.append((project, _canonical_source(field, source)))
        return tuple(rows)

    @property
    def changelog_recovered_columns(self) -> tuple[str, ...]:
        """The columns some changelog field actually feeds, in publication order."""
        recovered = {s.column for s in self.changelog_site_sources}
        recovered.update(s.column for _project, s in self.changelog_project_sources)
        return tuple(c for c in self.changelog_columns if c in recovered)

    @property
    def changelog_trackable_columns(self) -> tuple[str, ...]:
        """Every published column that may open a version."""
        return tuple(
            c for c in self.changelog_columns if c not in CHANGELOG_UNTRACKABLE_COLUMNS
        )

    @property
    def changelog_state_hash_sql(self) -> str:
        return self.hash_sql(self.changelog_tracked_columns)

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

    # Two passes, because validating the changelog table's tracked list needs to
    # know which columns that table publishes, and that is a property of the
    # config. Build one with the answer unset, then fill it in.
    draft = SilverConfig(
        field_map=field_map,
        resolution=resolution,
        canonical_columns=canonical,
        tracked_columns=tracked,
        changelog_tracked_columns=(),
        problems=(),
    )
    changelog_tracked, changelog_problems = _resolve_changelog_tracked(field_map, draft)
    return SilverConfig(
        field_map=field_map,
        resolution=resolution,
        canonical_columns=canonical,
        tracked_columns=tracked,
        changelog_tracked_columns=changelog_tracked,
        problems=tuple(resolution.problems) + tuple(problems) + tuple(changelog_problems),
    )


def _resolve_tracked(
    field_map: FieldMap, canonical_names: tuple[str, ...]
) -> tuple[tuple[str, ...], list[MappingProblem]]:
    """Turn `issue_scd2.tracked_columns` into a concrete, validated column list.

    `*` means every standardised column - system and canonical - and deliberately
    *not* `payload`. It holds every field Jira returned, including the rollups
    (`aggregatetimespent`, `comment.total`) that move whenever a nearby issue
    does, so hashing it would make almost every extraction a new version and turn
    the SCD2 table back into a copy of `bronze_issues`. Naming it explicitly says so
    rather than silently doing nothing.
    """
    available = SYSTEM_COLUMN_NAMES + canonical_names
    if field_map.tracks_everything(ISSUE_SCD2):
        return available, []

    problems: list[MappingProblem] = []
    kept: list[str] = []
    for column in field_map.tracked_for(ISSUE_SCD2):
        if column == PAYLOAD_COLUMN:
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "untrackable_column",
                    f"`{ISSUE_SCD2}.tracked_columns` names {column!r}, which cannot be "
                    "tracked: it holds every field Jira returned, including rollups that "
                    "move whenever a nearby issue does, so every extraction would produce "
                    "a new version. Track the standardised column you care about instead, "
                    "or map the custom field to a canonical name.",
                )
            )
            continue
        if column not in available:
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "unknown_tracked_column",
                    f"`{ISSUE_SCD2}.tracked_columns` names {column!r}, which is not a "
                    f"column of {ISSUE_SCD2}. It is dropped, so changes to it open no "
                    "version there. Canonical names available here: "
                    + (", ".join(canonical_names) or "(none)"),
                    canonical_name=column,
                )
            )
            continue
        kept.append(column)

    if not kept:
        problems.append(
            MappingProblem(
                SEVERITY_ERROR,
                "empty_tracked_columns",
                f"no column in `{ISSUE_SCD2}.tracked_columns` is a column of "
                f"{ISSUE_SCD2}, so every column is tracked instead. A history keyed on "
                "nothing would collapse every issue to one row and look like the table "
                "was working, and the versions you would lose meanwhile are not "
                "recoverable once the payloads that produced them age out of bronze. "
                "Fix the list.",
            )
        )
        return available, problems

    return tuple(dict.fromkeys(kept)), problems


def _resolve_changelog_tracked(
    field_map: FieldMap, config: SilverConfig
) -> tuple[tuple[str, ...], list[MappingProblem]]:
    """The same, for `issue_scd2_changelog.tracked_columns`.

    Its own block rather than a share of the SCD2 one, because this table
    publishes a *smaller* column set - only what Jira keeps a changelog for -
    and the difference is not a detail somebody writing the file should have to
    hold in their head. `*` therefore means every column **this** table
    publishes, not every standardised column.

    Which is also why a name it cannot honour is an `error` here. Under the
    shared setting `comment_count` was a reasonable thing to write and an `info`
    row explaining that it still versioned the other table; written in this
    table's own block it is simply wrong, so it is dropped, reported, and opens
    no version - the rest of the list still works.
    """
    trackable = config.changelog_trackable_columns
    if field_map.tracks_everything(ISSUE_SCD2_CHANGELOG):
        return trackable, []

    allowed = set(trackable)
    published = set(config.changelog_columns)
    standardised = set(config.standard_columns)
    problems: list[MappingProblem] = []
    kept: list[str] = []
    for column in field_map.tracked_for(ISSUE_SCD2_CHANGELOG):
        if column in allowed:
            kept.append(column)
            continue
        if column in published:
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "untrackable_changelog_column",
                    f"`{ISSUE_SCD2_CHANGELOG}.tracked_columns` names {column!r}, which "
                    "that table publishes but cannot version on: it moves on every "
                    "changelog entry, so a version per change would make the tracked "
                    f"list meaningless. It is dropped. Name it under `{ISSUE_SCD2}` "
                    "instead if that is where you wanted it.",
                    canonical_name=column,
                )
            )
            continue
        if column in standardised or column == PAYLOAD_COLUMN:
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "unreconstructible_tracked_column",
                    f"`{ISSUE_SCD2_CHANGELOG}.tracked_columns` names {column!r}, which "
                    "Jira keeps no change history for, so that table neither publishes "
                    "it nor opens a version when it moves. It is dropped. "
                    f"{ISSUE_SCD2} does publish it - name it under `{ISSUE_SCD2}` and "
                    "read that table for this column at a point in time.",
                    canonical_name=column,
                )
            )
            continue
        problems.append(
            MappingProblem(
                SEVERITY_ERROR,
                "unknown_tracked_column",
                f"`{ISSUE_SCD2_CHANGELOG}.tracked_columns` names {column!r}, which is "
                "not a column of any silver issue table. It is dropped, so changes to "
                "it open no version. Canonical names available here: "
                + (", ".join(config.canonical_names) or "(none)")
                + f". For the system columns, see {ISSUE_SCD2_CHANGELOG} itself.",
                canonical_name=column,
            )
        )

    if not kept:
        problems.append(
            MappingProblem(
                SEVERITY_ERROR,
                "empty_changelog_tracked_columns",
                f"no column in `{ISSUE_SCD2_CHANGELOG}.tracked_columns` can be replayed "
                "from the changelog, so every column that table publishes is tracked "
                "instead. A history keyed on nothing would collapse every issue to one "
                "row and look like the table was working, and the versions you would "
                "lose meanwhile cannot be recovered from a changelog that has moved on. "
                "Fix the list.",
            )
        )
        return trackable, problems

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


__all__ = [
    "AUDIT_COLUMNS",
    "AUDIT_COLUMN_TYPES",
    "AUDIT_RECORDS",
    "CHANGELOG_COMPUTED_COLUMNS",
    "CHANGELOG_DERIVED_COLUMNS",
    "CHANGELOG_IMMUTABLE_COLUMNS",
    "CHANGELOG_OMITTED_COLUMNS",
    "CHANGELOG_UNTRACKABLE_COLUMNS",
    "CHANGE_CATEGORY_SQL",
    "FIELD_MAPPING",
    "FIELD_MAPPING_ERROR",
    "ISSUE_CHANGE",
    "ISSUE_COMMENT",
    "ISSUE_CURRENT",
    "ISSUE_FIELD_VALUE",
    "ISSUE_LINK",
    "ISSUE_SCD2",
    "ISSUE_SCD2_CHANGELOG",
    "ISSUE_SCD2_STATES",
    "ISSUE_WATCHER",
    "ISSUE_WORKLOG",
    "ISSUE_WORKLOG_SCD",
    "MODE_SET",
    "PAYLOAD_COLUMN",
    "PROBLEM_SCHEMA",
    "SIDE_ID",
    "SILVER_FACTS",
    "SYSTEM_CHANGELOG_SOURCES",
    "SYSTEM_COLUMNS",
    "SYSTEM_COLUMN_NAMES",
    "ChangelogSource",
    "SilverConfig",
    "build_config",
    "changelog_field_id_sql",
    "dimension_entities",
    "silver_config",
]
