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
from datetime import datetime
from pathlib import Path
from typing import Any

from ..specs import FULL_REFRESH_ENTITIES

# Imported as a module, not name by name, because `restatement` spells three
# things the way `fieldmap` already spells them - a `Resolution`, a `resolve`, a
# `load` - and this module holds both files' worth. An unqualified `Resolution`
# here would be a silent choice about which file's rules were meant.
from . import restatement
from .fieldmap import (
    MAX_INSTANT,
    MIN_INSTANT,
    OBSERVED_AT,
    SCD2_TABLE,
    SEVERITY_ERROR,
    SEVERITY_INFO,
    FieldMap,
    MappingProblem,
    Resolution,
    boundaries,
    column_sql,
    element_type,
    instant_sql,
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

#: The mapping made visible: what it resolved to, and what is wrong with it. The
#: error table reports on the restatement file as well - one triage query rather
#: than two - and `mapping_path` on each row says which file it is about.
FIELD_MAPPING = "field_mapping"
FIELD_MAPPING_ERROR = "field_mapping_error"

#: Everything silver publishes that is not a dimension view. `RESTATEMENT` takes
#: its name from the module that owns the concept, the way `ISSUE_SCD2` takes its
#: from `fieldmap` - so the directory holding the file, the block it configures
#: and the table reporting on it cannot drift apart.
SILVER_FACTS = (
    FIELD_MAPPING,
    FIELD_MAPPING_ERROR,
    restatement.RESTATEMENT,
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


def _read(path: str, typ: str) -> str:
    """`try_variant_get` over the payload. SQL only - the builders below pair it
    with the type it produced, since the table wants both."""
    return f"try_variant_get(payload, '$.{path}', '{typ}')"


def _v(path: str, typ: str = "string") -> tuple[str, str]:
    return _read(path, typ), typ


def _ts(path: str) -> tuple[str, str]:
    return read_sql(f"$.{path}", "timestamp"), "timestamp"


def _date(path: str) -> tuple[str, str]:
    return read_sql(f"$.{path}", "date"), "date"


def _names(path: str) -> tuple[str, str]:
    """`name` off each element of an array-of-objects field (components, versions)."""
    return (
        (
            f"filter(transform({_read(path, 'array<variant>')}, "
            f"x -> try_variant_get(x, '$.name', 'string')), v -> v IS NOT NULL)"
        ),
        "array<string>",
    )


def _ids(path: str) -> tuple[str, str]:
    return (
        (
            f"filter(transform({_read(path, 'array<variant>')}, "
            f"x -> try_variant_get(x, '$.id', 'string')), v -> v IS NOT NULL)"
        ),
        "array<string>",
    )


def _count_of(path: str) -> tuple[str, str]:
    """How many elements an array-valued field has. `size` returns an `int`."""
    return f"size({_read(path, 'array<variant>')})", "int"


#: `(column, sql over payload, declared type)`, and the type does two jobs.
#:
#: It says whether the SCD2 change hash has to `array_sort` the column before
#: hashing it - an array has to be sorted or Jira handing back the same sprint
#: list in a different order invents a version that never happened - which is
#: what a hand-maintained `array`/`scalar` flag used to say, less precisely.
#:
#: And it is what `..restatement` casts a corrected value to. A `CASE` whose
#: branches disagree about type is resolved by Spark's coercion rules rather
#: than by anything written down here, and could widen the published column,
#: which is the contract every query downstream is written against. So the
#: literal is typed from the column, and the column's type is stated once, here,
#: by the same call that produced its SQL.
SYSTEM_COLUMNS: tuple[tuple[str, str, str], ...] = tuple(
    (name, sql, typ)
    for name, (sql, typ) in (
        ("issue_key", _v("key")),
        ("project_id", _v("fields.project.id")),
        ("project_key", _v("fields.project.key")),
        ("project_name", _v("fields.project.name")),
        ("issue_type_id", _v("fields.issuetype.id")),
        ("issue_type_name", _v("fields.issuetype.name")),
        ("issue_type_hierarchy_level", _v("fields.issuetype.hierarchyLevel", "int")),
        ("is_subtask", _v("fields.issuetype.subtask", "boolean")),
        ("parent_issue_id", _v("fields.parent.id")),
        ("parent_issue_key", _v("fields.parent.key")),
        ("summary", _v("fields.summary")),
        ("status_id", _v("fields.status.id")),
        ("status_name", _v("fields.status.name")),
        # 'new' / 'indeterminate' / 'done' - the vocabulary silver_status_category
        # uses, so it joins, and the only status attribute that is stable enough to
        # base a cycle-time definition on. Workflow names are not.
        ("status_category_key", _v("fields.status.statusCategory.key")),
        ("status_category_name", _v("fields.status.statusCategory.name")),
        ("priority_id", _v("fields.priority.id")),
        ("priority_name", _v("fields.priority.name")),
        ("resolution_id", _v("fields.resolution.id")),
        ("resolution_name", _v("fields.resolution.name")),
        ("assignee_account_id", _v("fields.assignee.accountId")),
        ("assignee_display_name", _v("fields.assignee.displayName")),
        ("reporter_account_id", _v("fields.reporter.accountId")),
        ("reporter_display_name", _v("fields.reporter.displayName")),
        ("creator_account_id", _v("fields.creator.accountId")),
        ("security_level_id", _v("fields.security.id")),
        ("labels", _v("fields.labels", "array<string>")),
        ("component_ids", _ids("fields.components")),
        ("component_names", _names("fields.components")),
        ("fix_version_ids", _ids("fields.fixVersions")),
        ("fix_version_names", _names("fields.fixVersions")),
        ("affects_version_names", _names("fields.versions")),
        ("created_at", _ts("fields.created")),
        ("updated_at", _ts("fields.updated")),
        ("resolved_at", _ts("fields.resolutiondate")),
        ("status_changed_at", _ts("fields.statuscategorychangedate")),
        # Date, not instant: Jira stores a due date with no time component, and
        # widening it to a timestamp invents a midnight in some timezone.
        ("due_date", _date("fields.duedate")),
        ("original_estimate_seconds", _v("fields.timeoriginalestimate", "bigint")),
        ("remaining_estimate_seconds", _v("fields.timeestimate", "bigint")),
        ("time_spent_seconds", _v("fields.timespent", "bigint")),
        ("aggregate_time_spent_seconds", _v("fields.aggregatetimespent", "bigint")),
        (
            "aggregate_original_estimate_seconds",
            _v("fields.aggregatetimeoriginalestimate", "bigint"),
        ),
        ("watch_count", _v("fields.watches.watchCount", "int")),
        ("comment_count", _v("fields.comment.total", "int")),
        ("vote_count", _v("fields.votes.votes", "int")),
        ("subtask_count", _count_of("fields.subtasks")),
    )
)

#: `column -> declared type`, for the two callers that want the lookup rather
#: than the table: the change hash, and the restatement literal.
SYSTEM_COLUMN_TYPES: dict[str, str] = {
    name: typ for name, _sql, typ in SYSTEM_COLUMNS
}

SYSTEM_COLUMN_NAMES = tuple(name for name, _sql, _type in SYSTEM_COLUMNS)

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

#: The issue's own last-modified stamp: business time, and what an SCD2 interval
#: is published from. Named because two things read it that are not a projection
#: of the payload - `SELF_MOVING_COLUMNS` below, which keeps it *out* of the
#: digest, and `SilverConfig.state_dated_at_sql`, which dates a version from it.
UPDATED_AT = "updated_at"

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
    #: `restatement/<env>.yml`, resolved against the columns above. Empty - and
    #: costing nothing, not even a projection - for an environment where no value
    #: has been corrected, which is most of them most of the time.
    corrections: restatement.Resolution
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

    @property
    def reads_observed_at(self) -> bool:
        """Is `_extracted_at` an *input* to a published value, rather than a stamp?

        True when the mapping bounds a rule with `effective_from`/`effective_until`,
        and true when a restatement does. The two are one question wherever the
        answer is acted on: both compile to a predicate over the same column, and
        a payload that arrives without it takes the wrong branch of both, silently.
        """
        return bool(self.time_scoped_names) or self.corrections.reads_observed_at

    @property
    def restated_columns(self) -> tuple[str, ...]:
        """The columns a restatement rewrites, in the order the tables publish them."""
        restated = set(self.corrections.restated_columns)
        return tuple(name for name in self.standard_columns if name in restated)

    # ---------------------------------------------------------------- shaping

    def standardise(self, source: Any, audit: tuple[str, ...] = AUDIT_COLUMNS) -> Any:
        """`(issue_id, payload, audit...)` -> the full standardised column set.

        Up to three passes, and each boundary is forced by SQL rather than
        chosen. A canonical column's `CASE` tests `project_key`, and SQL cannot
        reference an alias defined in the same `SELECT`, so the system columns
        have to land first. A restatement's `CASE` tests the standardised value
        it is correcting - and `issue_key`, and `project_key` - so it cannot be
        in the same `SELECT` as either group, and comes last. `payload` survives
        all three because it is published: it is the last column before the audit
        tail on every issue table that carries it, and a restatement deliberately
        leaves it holding whatever Jira sent.

        The third pass is skipped entirely when nothing is restated, which is the
        normal case, so the plan is unchanged for a deployment with no
        `restatement/<env>.yml`.

        `audit` is a parameter rather than a constant because
        `silver_issue_current` standardises a *stream* on its way into an AUTO CDC
        flow, and that needs `_op` to ride along beside the audit tail so the flow
        can read it. `except_column_list` drops it again before it reaches the
        table, so the published column set is the same either way.

        It is also the reason for the check below. A time-scoped canonical column
        reads `_extracted_at` in its second-pass `CASE`, and a time-scoped
        restatement reads it in the third - both of which only work because the
        audit tail is projected in the first. So narrowing `audit` past that
        column turns a configuration decision into an `AnalysisException` several
        frames away, naming a column nobody wrote. Said here instead, once, in
        terms of the file that caused it.
        """
        self._require_observed_at(audit)
        system = [f"{sql} AS {name}" for name, sql, _type in SYSTEM_COLUMNS]
        canonical = [f"{sql} AS {name}" for name, sql in self.canonical_columns]
        standardised = source.selectExpr("issue_id", *system, "payload", *audit).selectExpr(
            "issue_id", *SYSTEM_COLUMN_NAMES, *canonical, "payload", *audit
        )
        if self.corrections.is_empty:
            return standardised
        return standardised.selectExpr(
            "issue_id", *self._restated_columns(), "payload", *audit
        )

    def _restated_columns(self) -> list[str]:
        """Every published column, restated where a correction claims it.

        An untouched column is projected by *name* rather than re-derived, so the
        third pass is a rename-free passthrough for the forty-odd columns no
        correction mentions and the plan says as much.
        """
        return [
            f"{sql} AS {name}" if (sql := self.corrections.sql_for(name)) else name
            for name in self.standard_columns
        ]

    def _require_observed_at(self, audit: tuple[str, ...]) -> None:
        """Refuse an audit tail that drops a column a published value is computed from."""
        if OBSERVED_AT in audit or not self.reads_observed_at:
            return
        reasons = []
        if self.time_scoped_names:
            reasons.append(
                f"{len(self.time_scoped_names)} canonical column(s) are scoped in time "
                f"by `effective_from`/`effective_until` in {self.field_map.path} "
                f"({', '.join(self.time_scoped_names)})"
            )
        if self.corrections.reads_observed_at:
            bounded = sorted(
                {
                    resolved.entry.id
                    for resolved in self.corrections.entries
                    if resolved.entry.window.is_bounded
                }
            )
            reasons.append(
                f"{len(bounded)} restatement(s) in {self.corrections.path} "
                f"are bounded in time ({', '.join(bounded)})"
            )
        raise ValueError(
            f"standardise() was given audit={audit!r}, which omits {OBSERVED_AT!r}, but "
            + "; and ".join(reasons)
            + f", and they read it. Keep {OBSERVED_AT!r} in the audit tail, or remove "
            "the bounds."
        )

    # ------------------------------------------------------------------- scd2

    @property
    def state_boundaries(self) -> tuple[tuple[datetime, str], ...]:
        """Every instant a *tracked* column can start resolving differently, and where.

        `(instant, scope_sql)` pairs, sorted, deduplicated, from both
        configuration files at once - `conf/<env>.yml`'s `effective_from` /
        `effective_until` and `restatement/<env>.yml`'s, which are the same two
        keys over the same `_extracted_at` and mean the same thing. Empty for a
        deployment that bounds nothing, which is the normal case and pays nothing
        for the feature.

        **Tracked only.** A boundary on a column outside `issue_scd2
        .tracked_columns` cannot open a version, because the digest never reads
        that column - so counting it here would re-date versions opened for
        entirely unrelated reasons. Same test, and the same reason, as
        `ResolvedEntry.is_tracked`.

        **Scoped as narrowly as the rule is.** A mapping rule contributes
        `project_key IN (...)` or nothing; a restatement contributes its
        `identity_sql`, which is the issue and project scope *without* the value
        guard. The guard is deliberately left out: whether a row matched `match`
        depends on the value, and the value is what the boundary changes, so a
        guard on either side of it would be answering a different question in
        each epoch. The cost is that an entry's window bounds every row of the
        issues it names rather than only the ones it corrected - which reaches
        further than it strictly must, and never reaches a row the entry could
        not have touched.
        """
        tracked = set(self.tracked_columns)
        found: set[tuple[datetime, str]] = set()
        for name in self.canonical_names:
            if name in tracked:
                for boundary in boundaries(self.resolution, name):
                    found.add((boundary.at, boundary.scope_sql))
        for resolved in self.corrections.entries:
            if not resolved.is_tracked:
                continue
            window = resolved.entry.window
            for instant in (window.start, window.end):
                if instant != MIN_INSTANT and instant != MAX_INSTANT:
                    found.add((instant, resolved.identity_sql))
        return tuple(sorted(found))

    @property
    def state_dated_at_sql(self) -> str:
        """When a state began: business time, unless we could not have seen it then.

        The `at` field of the SCD2 `sequence_by` struct, and therefore
        `valid_from_at` / `valid_to_at` on `silver_issue_scd2`. With nothing
        bounded it is `coalesce(updated_at, _extracted_at)` and this property is a
        string constant - the expression the table always had, and the same query
        plan.

        A boundary changes that, and has to. Crossing one is a change in what
        *we* read, not in the issue: the payload is a re-observation, its
        `updated` has not moved, and the version the new digest opens would
        therefore start at the same instant the version it closes started. The
        interval would have zero width - a state valid at no point in time, which
        no `as of` query can ever return and which nothing in the table's shape
        would explain.

        So: a state is dated from business time while business time is *inside*
        the epoch that produced it, and from `_extracted_at` when it is not::

            CASE WHEN coalesce(coalesce(updated_at, _extracted_at) >= floor, true)
                 THEN coalesce(updated_at, _extracted_at)
                 ELSE _extracted_at END

        where `floor` is the latest boundary at or before this payload's
        `_extracted_at` - `greatest` over one `CASE` per boundary, every one of
        them a literal folded at plan time, so the whole thing stays row-local
        and the projection stays a projection.

        Two properties make it work, and both are worth stating:

        * **The interval can no longer be empty at a boundary.** A payload in the
          epoch before the boundary was observed before it, and Jira cannot
          report an `updated` later than the instant we read it, so that version's
          `at` is strictly below the boundary. The version the crossing payload
          opens is dated from an `_extracted_at` at or after it. Strictly greater,
          always.
        * **Business time comes straight back.** The floor is a comparison, not a
          replacement: the first payload after the cutover that carries a *real*
          edit has `updated` past the boundary, takes the `THEN`, and dates from
          Jira's own stamp like every other version on the table.

        `coalesce(..., true)` rather than a second reference to `floor`: outside
        every window `greatest` returns NULL, `NULL >= NULL` is NULL, and a plain
        `CASE` would fall to the `ELSE` and quietly re-date the whole table in
        extraction coordinates. Spelling the unbounded case as "no floor, so keep
        business time" is the one branch that must not be got wrong, and it is
        also every row of every deployment that bounds nothing.
        """
        business = f"coalesce({UPDATED_AT}, {OBSERVED_AT})"
        bounds = self.state_boundaries
        if not bounds:
            return business
        floors = [
            "CASE WHEN "
            + (f"{scope} AND " if scope else "")
            + f"{OBSERVED_AT} >= {instant_sql(at)} THEN {instant_sql(at)} END"
            for at, scope in bounds
        ]
        floor = floors[0] if len(floors) == 1 else f"greatest({', '.join(floors)})"
        return (
            f"CASE WHEN coalesce({business} >= {floor}, true) "
            f"THEN {business} ELSE {OBSERVED_AT} END"
        )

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
        declared = SYSTEM_COLUMN_TYPES.get(column)
        if declared is not None:
            return "array" if element_type(declared) else "scalar"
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
                problem.source_path,
            )
            for problem in self.problems
        ]


#: `source_path` is which configuration file the problem is in, and is NULL for
#: everything raised against `conf/<env>.yml` - the pipeline fills that path in,
#: so the mapping checks need no opinion about where they live. A restatement
#: problem carries `restatement/<env>.yml`, which is how one error table reports
#: on two files without a reader having to guess.
PROBLEM_SCHEMA = (
    "severity string, check_name string, canonical_name string, "
    "project_key string, field_id string, message string, source_path string"
)


def build_config(field_map: FieldMap, corrections: Any = None) -> SilverConfig:
    """One environment's two configuration files, resolved into column definitions.

    `corrections` is optional and defaults to "nothing has been corrected here",
    so every caller written before restatements existed - the tests, mostly -
    still gets the same config it always did.

    Order matters between the two: a restatement names a *published* column, and
    which columns are published is the mapping's answer. So the mapping resolves
    first, and the restatement is checked against what came out of it - including
    the canonical fields that were dropped for taking a reserved name, which are
    then not restatable either, and say so.
    """
    resolution = resolve(field_map)
    publishable, reserved = _drop_reserved_names(field_map)
    canonical = tuple(
        (field.name, column_sql(resolution, field)) for field in publishable
    )
    tracked, problems = _resolve_tracked(field_map, tuple(name for name, _ in canonical))
    restated = restatement.resolve(
        corrections
        if corrections is not None
        else restatement.empty(field_map.environment),
        _restatable_columns(publishable),
        _unrestatable_columns(publishable),
        tracked,
    )
    return SilverConfig(
        field_map=field_map,
        resolution=resolution,
        canonical_columns=canonical,
        tracked_columns=tracked,
        corrections=restated,
        problems=(
            tuple(resolution.problems)
            + tuple(reserved)
            + tuple(problems)
            + tuple(restated.problems)
        ),
    )


def _restatable_columns(publishable: tuple[Any, ...]) -> dict[str, str]:
    """`column -> declared type`, for every column a restatement may correct.

    The system columns and the canonical ones - which is everything the issue
    tables publish except `payload` and the audit tail.

    A canonical field whose declared `type` is not one this layer can spell is
    published as `CAST(NULL AS STRING)`, so `string` is what it is offered as
    here. Typing the literal from the *declared* type instead would emit a cast
    the column cannot hold, and the reason it cannot is already an error row of
    its own.
    """
    columns = dict(SYSTEM_COLUMN_TYPES)
    for field in publishable:
        columns[field.name] = field.type if is_supported_type(field.type) else "string"
    return columns


def _unrestatable_columns(publishable: tuple[Any, ...]) -> tuple[str, ...]:
    """Columns that exist on the issue tables and may not be corrected.

    `RESERVED_COLUMN_NAMES` is the whole occupied namespace; take the restatable
    half out of it and what is left is the key both AUTO CDC flows merge on, the
    verbatim payload, the extraction stamps, and the three columns the SCD2
    projection adds on top. Named rather than inferred so the error message can
    say which of "no such column" and "not that one" applies.
    """
    restatable = _restatable_columns(publishable)
    return tuple(name for name in RESERVED_COLUMN_NAMES if name not in restatable)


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

_CACHE: dict[tuple[str, str], SilverConfig] = {}


def silver_config(spark: Any, module_file: str | None = None) -> SilverConfig:
    """Load this environment's `conf/<env>.yml`, and its `restatement/<env>.yml`.

    One environment name - `jira.field_map_env` - picks both files, because they
    describe the same Jira site and a deployment reading one site's field ids
    with another site's corrections is not a configuration anybody wants to be
    able to express.

    The mapping is required and the restatement is not. A missing mapping means
    silver has no standardised columns and there is nothing to run, so
    `resolve_field_map_path` raises; a missing restatement means nothing has been
    corrected, which is the healthy state, so it resolves to `None` and an `info`
    row naming the paths it looked in.

    `module_file` is only the off-platform fallback, for when neither
    `jira.field_map_path` nor `jira.restatement_path` is configured: pass
    `globals().get("__file__")` rather than `__file__`, because the pipeline runs
    these modules as notebooks and a notebook has no `__file__` to reference.

    Cached per resolved *pair* of paths: the pipeline loads each silver module
    separately, all of them need the same answer, and a cache keyed on the
    mapping alone would hand the second module the first module's corrections if
    the two ever resolved differently.
    """
    environment = spark.conf.get("jira.field_map_env", "dev")
    path = resolve_field_map_path(
        spark.conf.get("jira.field_map_path", ""), environment, module_file
    )
    configured = spark.conf.get("jira.restatement_path", "")
    tried = restatement.candidate_paths(configured, environment, module_file)
    corrections = restatement.resolve_restatement_path(configured, environment, module_file)

    key = (str(Path(path).resolve()), str(corrections.resolve()) if corrections else "")
    if key not in _CACHE:
        _CACHE[key] = build_config(
            load_field_map(path, environment),
            restatement.load(corrections, environment, tried=tried),
        )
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
    "SYSTEM_COLUMN_TYPES",
    "SilverConfig",
    "build_config",
    "dimension_entities",
    "silver_config",
]
