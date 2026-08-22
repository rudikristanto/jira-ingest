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
`payload` VARIANT that bronze landed. One set of definitions therefore covers
both issue tables: `silver_issue_current` standardises the payloads as they
stream in, and `silver_issue_scd2` standardises every payload bronze ever held.

**Canonical columns** come from the environment's mapping file. Their SQL is a
`CASE` over `project_key` and, where the file bounds a rule with
`effective_from`/`effective_until`, over `_extracted_at` as well - because which
custom field backs `story_points` depends on the project, and on whether the
payload was read before or after the Jira admin moved the field. See
`fieldmap.column_sql`.

**`payload`** is the escape hatch: the verbatim Jira object bronze landed,
carried through unchanged. Everything the two groups above did not name is still
reachable from it - the ADF `description`, `environment`, the attachment list,
`workratio`, and the parts of a claimed custom field that a narrow `extract` did
not read::

    SELECT payload:fields.description,
           payload:fields.attachment[0].filename::string
    FROM   main.bronze.silver_issue_current;

Every silver dataset carries `payload` and the extraction stamps, so "there is
always a way back to what Jira sent" holds everywhere, and
`tests/test_child_projection.py` pins it - a reshape is exactly where a tail gets
forgotten, and nothing about the result looks wrong until somebody needs it.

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
    OBSERVED_AT,
    SCD2_TABLE,
    SEVERITY_ERROR,
    SEVERITY_INFO,
    FieldMap,
    MappingProblem,
    Resolution,
    column_sql,
    is_supported_type,
    load_field_map,
    read_sql,
    resolve,
    resolve_field_map_path,
)

# ---------------------------------------------------------------------------
# Dataset names
# ---------------------------------------------------------------------------

#: The issue tables, in the two flavours the layer exists to provide. The history
#: table takes its name from `fieldmap`, which is also where the mapping file's
#: `tracked_columns` block is keyed by it - one definition, so the block name in
#: `conf/<env>.yml` is always the table name.
ISSUE_CURRENT = "issue_current"
ISSUE_SCD2 = SCD2_TABLE

#: Internal: issue states after AUTO CDC SCD2, with the interval still spelled
#: `__START_AT` / `__END_AT` and typed as the sequence struct. Published because a
#: Lakeflow AUTO CDC target has to be a real streaming table, not because anybody
#: should query it - `ISSUE_SCD2` is the one to read, being the same rows with the
#: interval unwrapped into timestamps.
ISSUE_SCD2_STATES = "issue_scd2_states"

#: The per-issue child collections, at their own grain. Named for the row rather
#: than for the collection - one link, one watcher - because that is what a row
#: of each is. `ISSUE_LINK` is a reshaping (Jira's inward/outward pair becomes a
#: direction and a sentence); `ISSUE_WATCHER` is a straight projection, the grain
#: Jira returns already being the grain you want. Neither aggregates or scores;
#: that is gold's job, and keeping the line there is what stops silver
#: accumulating opinions everybody has to agree with.
ISSUE_LINK = "issue_link"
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
    ISSUE_LINK,
    ISSUE_WATCHER,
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
    # 'new' / 'indeterminate' / 'done' - the vocabulary silver_status_category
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

#: Carried through from bronze's envelope so a silver row can always be traced
#: back to the extractor run that produced it.
#:
#: `_extracted_at` does one more job than the other three. Where `conf/<env>.yml`
#: bounds a rule with `effective_from`/`effective_until`, the canonical column's
#: own `CASE` tests it - so for those columns this tuple is an *input* to the
#: value and not only a provenance tail. `standardise` refuses an `audit` that
#: drops it while such a column exists.
AUDIT_COLUMNS = ("_seq", "_row_seq", "_extracted_at", "_run_id")

#: The verbatim Jira object bronze landed, republished so nothing Jira sent is out
#: of reach from silver. Never part of the SCD2 change hash - see `_resolve_tracked`.
PAYLOAD_COLUMN = "payload"

#: The traceability tail every snapshot-based silver dataset ends with: the
#: verbatim payload, and the three stamps that trace the row back to the run that
#: produced it. Every dataset built by a projection over bronze carries it - the
#: 22 dimension views, the two per-issue children, the audit log - so it is
#: defined once here rather than re-typed per module. It was typed three times,
#: and two of the three agreed on the order.
#:
#: Deliberately **not** `AUDIT_COLUMNS`, which also carries `_row_seq`. That
#: column breaks ties inside one extractor run for the entity that goes through
#: an AUTO CDC flow, and the snapshot datasets never project it; reaching for the
#: four-column constant in one of them is an `AnalysisException` on a column the
#: projection above it dropped.
SNAPSHOT_TAIL: tuple[str, ...] = (PAYLOAD_COLUMN, "_seq", "_extracted_at", "_run_id")

#: Names the issue tables already occupy, and which a canonical field therefore
#: may not take. `standardise` concatenates the system aliases with the canonical
#: ones into a single `selectExpr`, so a collision is a column emitted twice - and
#: the failure is not a duplicate column, it is `Reference 'summary' is ambiguous`
#: raised by the *next* expression that names it. That is `state_hash` on a
#: streaming view feeding an AUTO CDC flow, so the whole silver update fails to
#: plan, including `silver_field_mapping_error`, which is the one dataset that
#: exists to report a mapping mistake like this one.
#:
#: `_parse_fields` cannot make this check: it validates a name's *shape* and its
#: uniqueness within the file, and `fieldmap` cannot import this module (the
#: dependency runs the other way). So it lives here, where both halves of the
#: column set are in scope.
#:
#: Wider than the two issue tables publish, on purpose. `_op` and `state_hash` are
#: added on the way through the CDC source views, and `valid_from_at`/`valid_to_at`
#: /`is_current` by the `issue_scd2` projection; each would collide just as hard,
#: one step further from the file that caused it. `issue_id` and the `_`-prefixed
#: audit columns cannot be spelled as canonical names anyway - the name pattern
#: rejects them - and are listed so this reads as the whole occupied namespace
#: rather than as the subset that happens to be reachable today.
RESERVED_COLUMN_NAMES: tuple[str, ...] = (
    "issue_id",
    *SYSTEM_COLUMN_NAMES,
    PAYLOAD_COLUMN,
    *AUDIT_COLUMNS,
    "_op",
    "state_hash",
    "valid_from_at",
    "valid_to_at",
    "is_current",
)

#: Published columns that `*` does not track, because they move without anything
#: about *this* issue's own fields changing:
#:
#: * `updated_at` is the issue's own last-modified stamp, so it moves on every
#:   transaction - including the ones below. Track it and every payload is a new
#:   version, which is the SCD2 table turned back into a copy of `bronze_issues`.
#: * `comment_count`, `watch_count` and `vote_count` move when somebody comments,
#:   watches or votes. None of those is an edit to the issue.
#: * `subtask_count` and the two `aggregate_*` rollups move when a *different*
#:   issue - a subtask - is created, deleted or worked on.
#:
#: This is the same argument `_resolve_tracked` gives for keeping `payload` out of
#: the digest, applied to the columns the rollups were projected into. Naming one
#: explicitly still works: it is then a decision somebody made, and it gets an
#: `info` row saying what it will cost.
SELF_MOVING_COLUMNS: tuple[str, ...] = (
    "updated_at",
    "comment_count",
    "watch_count",
    "vote_count",
    "subtask_count",
    "aggregate_time_spent_seconds",
    "aggregate_original_estimate_seconds",
)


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
    #: The resolved list: `"*"` expanded, every name checked against the columns
    #: the table actually has. `field_map.declared_tracked_columns` is what the
    #: file said; this is what the digest is built from.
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

    @property
    def time_scoped_names(self) -> tuple[str, ...]:
        """Canonical columns whose `CASE` tests `_extracted_at` as well as the project.

        Read off the resolution rather than off the SQL, so it says which columns
        the *file* bounded rather than which strings happen to contain a column
        name. Empty for a mapping with no `effective_from`/`effective_until`
        anywhere, which is every mapping written before those keys existed.
        """
        resolution = self.resolution
        scoped = set()
        for name in self.canonical_names:
            windows = [rule.window for rule in resolution.site_sources(name)]
            for project in resolution.by_project:
                windows += [rule.window for rule in resolution.project_sources(name, project)]
            for projects in resolution.shadowed.get(name, {}).values():
                windows += [shadow.window for shadow in projects]
            if any(window.is_bounded for window in windows):
                scoped.add(name)
        return tuple(name for name in self.canonical_names if name in scoped)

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

        It is also the reason for the check below. A time-scoped canonical column
        reads `_extracted_at` in its second-pass `CASE`, which only works because
        the audit tail is projected in the first - so narrowing `audit` past that
        column turns a mapping decision into an `AnalysisException` several frames
        away, naming a column nobody wrote. Said here instead, once, in terms of
        the file that caused it.
        """
        scoped = self.time_scoped_names
        if scoped and OBSERVED_AT not in audit:
            raise ValueError(
                f"standardise() was given audit={audit!r}, which omits {OBSERVED_AT!r}, "
                f"but {len(scoped)} canonical column(s) are scoped in time by "
                f"`effective_from`/`effective_until` in {self.field_map.path} and read "
                f"it: {', '.join(scoped)}. Keep {OBSERVED_AT!r} in the audit tail, or "
                "remove the bounds from the mapping."
            )
        system = [f"{sql} AS {name}" for name, sql, _kind in SYSTEM_COLUMNS]
        canonical = [f"{sql} AS {name}" for name, sql in self.canonical_columns]
        return source.selectExpr("issue_id", *system, "payload", *audit).selectExpr(
            "issue_id", *SYSTEM_COLUMN_NAMES, *canonical, "payload", *audit
        )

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
        """Whether the digest has to sort this column before hashing it.

        The question is what the column was *published* as, not what the file
        declared. `array<date>` matches the array pattern but its element type
        is not one `expression_for` can spell, so that column is published as
        `CAST(NULL AS STRING)` - and `array_sort` over a STRING is an
        AnalysisException on the streaming view, which would fail the whole
        update including `silver_field_mapping_error`, the one dataset that
        reports the bad type. `is_supported_type` is the same test
        `CanonicalField.spark_type` uses to decide that.

        One answer per column, not per window: `type` is declared on the
        canonical *field*, so every rule backing it - whatever its
        `effective_from`/`effective_until` - publishes the same Spark type, and
        the digest treats the column the same way either side of a cutover. That
        is also the limit on what a window can express: a migration that changes
        a field's shape as well as its id needs a second canonical name, because
        one `type` cannot be right on both sides.
        """
        for name, _sql, kind in SYSTEM_COLUMNS:
            if name == column:
                return kind
        field = next((f for f in self.field_map.fields if f.name == column), None)
        published_as_array = (
            field is not None and field.is_array and is_supported_type(field.type)
        )
        return "array" if published_as_array else "scalar"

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
    publishable, reserved = _drop_reserved_names(field_map)
    canonical = tuple(
        (field.name, column_sql(resolution, field)) for field in publishable
    )
    tracked, problems = _resolve_tracked(field_map, tuple(name for name, _ in canonical))
    return SilverConfig(
        field_map=field_map,
        resolution=resolution,
        canonical_columns=canonical,
        tracked_columns=tracked,
        problems=tuple(resolution.problems) + tuple(reserved) + tuple(problems),
    )


def _drop_reserved_names(
    field_map: FieldMap,
) -> tuple[tuple[Any, ...], list[MappingProblem]]:
    """Refuse a canonical field that would collide with a column already there.

    Dropped rather than renamed or published anyway. Publishing it emits the name
    twice and takes down the whole silver update on the first ambiguous
    reference - see `RESERVED_COLUMN_NAMES` - and the column the file was asking
    for is already in the table under that name, so dropping it loses nothing
    except the mapping the author meant to apply. The error row says which.
    """
    problems: list[MappingProblem] = []
    kept = []
    for field in field_map.fields:
        if field.name not in RESERVED_COLUMN_NAMES:
            kept.append(field)
            continue
        problems.append(
            MappingProblem(
                SEVERITY_ERROR,
                "reserved_canonical_name",
                f"{field.name!r} is already a column of the issue tables, so it "
                "cannot also be a canonical field: the name would be emitted twice "
                "and every later expression that reads it would fail as ambiguous, "
                "taking the silver update - and this table with it - down. The "
                "canonical field is dropped; the existing column is unaffected. "
                "Rename the canonical field if it means something different from "
                "the column that already has the name.",
                canonical_name=field.name,
            )
        )
    return tuple(kept), problems


def _resolve_tracked(
    field_map: FieldMap, canonical_names: tuple[str, ...]
) -> tuple[tuple[str, ...], list[MappingProblem]]:
    """Turn `issue_scd2.tracked_columns` into a concrete, validated column list.

    `*` means every standardised column - system and canonical - except two
    groups, and both exclusions are the same argument:

    * **`payload`**, which holds every field Jira returned, so hashing it would
      make almost every extraction a new version and turn the SCD2 table back
      into a copy of `bronze_issues`. Naming it explicitly is refused rather than
      silently ignored.
    * **`SELF_MOVING_COLUMNS`** - `updated_at` and the rollups that were
      *projected out of* that same payload. `updated_at` moves on every
      transaction, so with it in the digest the tracked list means nothing at
      all: every landed payload opens a version, each carrying a full copy of
      `payload`. Naming one of these explicitly is honoured, because at that
      point it is a decision rather than a default, and it gets an `info` row
      saying what it costs.

    So `*` reads as "every column that changes when *this issue* changes", which
    is the answer that cannot silently lose history without also being the answer
    that records history nobody asked for.
    """
    available = SYSTEM_COLUMN_NAMES + canonical_names
    default = tuple(c for c in available if c not in SELF_MOVING_COLUMNS)
    if field_map.tracks_everything:
        return default, []

    problems: list[MappingProblem] = []
    kept: list[str] = []
    for column in field_map.declared_tracked_columns:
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
                    "version. Canonical names available here: "
                    + (", ".join(canonical_names) or "(none)"),
                    canonical_name=column,
                )
            )
            continue
        if column in SELF_MOVING_COLUMNS:
            problems.append(
                MappingProblem(
                    SEVERITY_INFO,
                    "self_moving_tracked_column",
                    f"`{ISSUE_SCD2}.tracked_columns` names {column!r}, which moves "
                    "without this issue's own fields changing - it is either the "
                    "issue's own last-modified stamp or a count rolled up from "
                    "comments, watchers, votes or subtasks. It is tracked as asked, "
                    "and every move opens a version carrying a full copy of "
                    f"`{PAYLOAD_COLUMN}`. `'*'` leaves it out for that reason.",
                    canonical_name=column,
                )
            )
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
        return default, problems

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
    "AUDIT_RECORDS",
    "FIELD_MAPPING",
    "FIELD_MAPPING_ERROR",
    "ISSUE_CURRENT",
    "ISSUE_LINK",
    "ISSUE_SCD2",
    "ISSUE_SCD2_STATES",
    "ISSUE_WATCHER",
    "OBSERVED_AT",
    "PAYLOAD_COLUMN",
    "PROBLEM_SCHEMA",
    "RESERVED_COLUMN_NAMES",
    "SELF_MOVING_COLUMNS",
    "SILVER_FACTS",
    "SNAPSHOT_TAIL",
    "SYSTEM_COLUMNS",
    "SYSTEM_COLUMN_NAMES",
    "SilverConfig",
    "build_config",
    "dimension_entities",
    "silver_config",
]
