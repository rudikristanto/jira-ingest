"""The canonical custom-field mapping: `conf/<env>.yml`.

Jira custom fields have no stable identity across sites. The field a team calls
"Story Points" is `customfield_11016` in one instance and `customfield_10554` in
the next, because the number is a per-site auto-increment assigned in whatever
order somebody happened to create fields. Nothing in the payload tells you the
two are the same thing, and nothing warns you when a projection written against
UAT silently returns NULL in production.

So the mapping is **configuration, per environment**, not code::

    conf/dev.yml   conf/uat.yml   conf/prd.yml

Each file declares *canonical* names - `story_points`, `sprint_ids`, `epic_key` -
and says which Jira field id backs each one, for which projects. Silver publishes
the canonical names, so every query downstream is written once and survives a
promotion from UAT to production.

Lives in the wheel rather than beside the pipeline sources for the same reason
`jira_lakehouse.naming` does: those sources need a live `spark` at import time,
this does not, so the precedence rules and the expression grammar are
unit-testable without Databricks. See `tests/test_fieldmap.py`.

The file
--------
::

    mapping_version: 1
    environment: dev

    issue_scd2:                     # which columns open a new version there
      tracked_columns: ["*"]        # or an explicit list of that table's columns

    canonical_fields:
      - name: story_points
        type: double
        description: "Estimate in story points."
        sources:
          - projects: ["*"]
            field_id: customfield_11016
          - projects: ["IOS", "AND"]
            field_id: customfield_11230
            effective_until: "2026-08-20T00:00:00Z"

      - name: sprint_ids
        type: array<bigint>
        sources:
          - projects: ["*"]
            field_id: customfield_11020
            extract: "$[*].id"

`type` and `extract` together say which *part* of a field's value the column
reads, and as what - a Jira custom field is rarely a scalar. `expression_for`
below is the whole grammar; `docs/extract-syntax.md` is the same thing as prose,
with a worked example per Jira value shape and what each one does with a NULL or
an absent key.

`effective_from` and `effective_until` say *when* a rule applies, as a half-open
interval over the payload's `_extracted_at` - see rule 4 below and `OBSERVED_AT`.

Four rules decide what a canonical column actually resolves to, and they are the
whole reason this module exists rather than a dict literal:

**1. A named project beats `*`.** `story_points` above is `customfield_11016`
everywhere except IOS and AND, which migrated to `customfield_11230` and never
backfilled the old field. A single global rule would return NULL for every mobile
issue and look like missing data rather than a mapping problem.

**2. A named project also beats another canonical field's `*`.** This is the
subtle one. If `tshirt_size` claims `customfield_11016` for OPS only - because in
OPS that field holds `M`/`L`/`XL`, not a number - then `story_points` must *not*
also read it there, or every OPS issue gets a NULL double parsed out of a T-shirt
size. `story_points` is **shadowed** in OPS: its column is explicitly NULL there,
and the mapping table says which canonical field took the field id and why.

**3. Two canonical names may share a field id, as long as they read different
parts of it.** `sprint_ids` (`$[*].id`) and `sprint_names` (`$[*].name`) both read
the sprint field and are both correct - they are complementary projections, not a
conflict. Shadowing only applies when two canonical fields want the *same
sub-path* of the same field, which is genuine ambiguity.

**4. Every rule above is also scoped in time**, by `effective_from` and
`effective_until` - a half-open interval `[from, until)` over the payload's
`_extracted_at`, defaulting to all of time. Rules 1 to 3 then read "at that
instant": two rules on the same scope are a duplicate only if they are ever in
force together, and a named claim shadows a `*` rule only while both apply.

The case it exists for is a Jira admin *fixing* a field discrepancy. Once every
project keeps story points in `customfield_11016`, the honest file says so - but
bronze still holds thirty days of payloads in which the mobile projects kept
theirs somewhere else, and silver rebuilds from those payloads. Delete the mobile
rule and the next full refresh reads `customfield_11016` out of payloads that
never had it: `story_points` is NULL across the whole pre-migration history, and
since the canonical columns feed `state_hash`, `silver_issue_scd2` loses the
*versions* too, not just the values. Bounding the old rule instead keeps every
payload resolving the way it resolved when it was read, so the history survives
the simplification::

    sources:
      - projects: ["*"]
        field_id: customfield_11016
      - projects: ["IOS", "AND"]
        field_id: customfield_11230
        effective_until: "2026-08-20T00:00:00Z"

The same two keys express a site-wide migration with no per-project exception -
two `*` rules whose windows meet at the cutover - which before would have been a
`duplicate_site_source` warning with the second rule ignored. Two rules that
*fail* to meet are still reported, as `uncovered_window`: a band of observation
time with a rule either side and none inside it is two dates that were meant to
be one, and the column is NULL for exactly that band.

What a window cannot express: a canonical field declares one `type` for all of
its windows, so a migration that also changes the field's *shape* - an option
read as `string` replaced by a Jira number - is not two windows of one name. The
type would be wrong on one side of the cutover whichever way it is declared.
Declare a second canonical field instead, and let a gold view coalesce the two.

Nothing here raises on a bad rule. A configuration mistake produces a
`MappingProblem`, the affected column resolves to NULL, and the problem is
published as a row in the silver mapping-error table - because the failure this
guards against is "somebody promoted to prod and six dashboards went blank", and
a pipeline that refuses to start tells you far less than a pipeline that runs and
names the twelve fields that did not resolve. Only an unreadable or structurally
empty file raises, since there is nothing to run at all in that case.
"""

from __future__ import annotations

import difflib
import re
from collections import defaultdict
from dataclasses import dataclass, replace
from dataclasses import field as dataclass_field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import yaml

#: The environments the repository ships a `conf/<env>.yml` for. Not a
#: constraint - `field_map_env` may name any file that exists - but these are
#: what the bundle targets are wired to.
KNOWN_ENVIRONMENTS = ("dev", "uat", "prd")

#: The history table, and the top-level key it is configured under.
#: `schema.ISSUE_SCD2` is this same string - assigned from here, since `schema`
#: imports this module and not the reverse - so the name in the file and the name
#: of the table cannot drift apart.
SCD2_TABLE = "issue_scd2"

#: How a `MappingProblem` is triaged. `error` means a column will not resolve,
#: `warning` that it resolves but probably not to what was meant, `info` that
#: the resolver made a decision worth knowing about. Declared here rather than
#: beside `MappingProblem` because the tables below are written in terms of them.
SEVERITY_ERROR = "error"
SEVERITY_WARNING = "warning"
SEVERITY_INFO = "info"

#: `top-level key -> (severity, message)` for a setting this file used to read.
#:
#: A retired key is not an unknown one, and saying so is the whole point. Every
#: conf file written before the change still carries it and still parses, so the
#: generic `unknown_setting` row is both true and useless: it is `info`, which the
#: triage query the conf files themselves recommend (`WHERE severity = 'error'`)
#: filters out, and it does not say what happened to the setting or what to do
#: instead. Both entries here were a *working* configuration in files that are
#: still deployed.
#:
#: Add a line whenever a key stops being read. That is cheap; the alternative is
#: an operator reading a silently-changed table and having nothing to go on.
RETIRED_SETTINGS: dict[str, tuple[str, str]] = {
    "scd2": (
        SEVERITY_INFO,
        (
            "`scd2.tracked_columns` is no longer read. The setting lives under the "
            f"table it configures, as `{SCD2_TABLE}.tracked_columns`. Until you move "
            "it, the default applies and every column that changes with the issue "
            "is tracked."
        ),
    ),
    "issue_scd2_changelog": (
        SEVERITY_WARNING,
        (
            "`issue_scd2_changelog` configures a table that no longer exists: the "
            "changelog history table was removed, and with it the second, per-entry "
            "history the block was for. Nothing replaces it - `silver_issue_scd2` is "
            "history at extraction granularity, not at changelog granularity - so "
            "delete the block, and check that nothing downstream was reading the "
            "table. This key is otherwise ignored."
        ),
    ),
}

#: Jira renders timestamps in the API user's timezone with a +HHMM offset, e.g.
#: 2026-07-30T09:15:22.123+0800. Same constant as the bronze projections: parse
#: the offset instead of dropping it, or every timestamp is silently shifted.
JIRA_TS = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"

#: The bronze column a `sources:` window is tested against: when the extractor
#: *observed* the payload, not when Jira last changed the issue.
#:
#: The distinction is the whole of the feature. A payload is a snapshot of the
#: site's field layout at read time, so an issue last edited in January and
#: extracted today carries its value wherever the field lives *today* - and
#: `updated_at`, being January, would route it to the field that was retired in
#: between and return NULL. `_extracted_at` is also replay-safe: it is written
#: into the landed JSONL line by `extract.landing.LandingWriter` and re-parsed
#: verbatim by the bronze projection, so a full refresh off the Volume puts every
#: payload back in the same window it was in the first time.
#:
#: `SilverConfig.standardise` selects the audit tail in its first pass, which is
#: what makes this column legal to reference from a canonical column's SQL in the
#: second - no join, no shuffle, and the same expression over the streaming
#: snapshot and over every historical payload in the SCD2 build.
OBSERVED_AT = "_extracted_at"

#: The bounds of time, so a window is always a pair of real instants and the
#: comparisons below need no `None` handling. Converted back to `None` at the
#: edges - parsing, and the published mapping table - where "unbounded" is the
#: honest thing to show.
MIN_INSTANT = datetime.min.replace(tzinfo=UTC)
MAX_INSTANT = datetime.max.replace(tzinfo=UTC)

#: The two keys that bound a `sources:` entry, as a half-open interval
#: `[effective_from, effective_until)`. Half-open so two rules can name the same
#: cutover instant and neither overlap nor leave a gap - which is exactly how a
#: migration is written.
BOUND_KEYS = ("effective_from", "effective_until")

#: Every key a `sources:` entry understands. Checked, unlike before these two
#: bounds existed, because the cost of a misspelling changed. A typo in `extract`
#: reads the whole field instead of one key, which is visibly the wrong value in
#: the first row anybody looks at; a typo in `effective_until` leaves the rule
#: unbounded, which looks *exactly* like a correct file and only shows up as a
#: column that goes NULL from the migration onward - the promoted-to-prod-and-six-
#: dashboards-went-blank failure this layer is built to report rather than suffer.
SOURCE_KEYS = ("projects", "field_id", "extract", *BOUND_KEYS)

#: Types a canonical field may declare. Deliberately small: every one of these
#: has an unambiguous `try_variant_get` spelling, and a type nobody can spell
#: wrong is worth more than a type system that covers every Jira shape.
SCALAR_TYPES = frozenset({"string", "bigint", "int", "double", "boolean"})
TEMPORAL_TYPES = frozenset({"date", "timestamp"})
ELEMENT_TYPES = SCALAR_TYPES  # what may appear inside array<...>

_ARRAY_TYPE = re.compile(r"^array<([a-z]+)>$")
_FIELD_ID = re.compile(r"^[A-Za-z0-9_]+$")
_CANONICAL_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_PROJECT_KEY = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")
#: One step of an `extract` path: an object key, one array element by position,
#: or the wildcard that reads across every element. A path is `$` followed by any
#: number of these - `$.value`, `$[*].id`, `$.content.content[0].text`.
_PATH_SEGMENT = re.compile(r"\.[A-Za-z0-9_]+|\[[0-9]+\]|\[\*\]")
_WILDCARD = "[*]"
#: `adf_text($)`, `adf_text($.content)` - flatten an Atlassian Document Format
#: value to the prose inside it. The one form that is not a path, because no path
#: expresses "every text node, however deeply nested".
_ADF_TEXT = re.compile(r"^adf_text\(\s*(\$.*?)\s*\)$")

#: How deep `adf_text` descends before it stops. ADF nests one level per
#: structural element, so 8 covers a text node inside a paragraph inside a table
#: cell inside a row inside a table (5) with room to spare. Text below the floor
#: is not collected - a bound is unavoidable, since SQL has no recursion, and a
#: generous one costs only expression size.
ADF_MAX_DEPTH = 8



# ---------------------------------------------------------------------------
# Windows: when a rule is in force
# ---------------------------------------------------------------------------


@dataclass(frozen=True, order=True)
class Window:
    """A half-open interval of observation time, `[start, end)`.

    Always a pair of real instants - `MIN_INSTANT` and `MAX_INSTANT` stand in for
    the open ends - so intersection and overlap are plain comparisons and there
    is no `None` arithmetic anywhere. `start`/`end` come back out as `None` at
    the edges, where "this rule has always applied" is what a reader wants to
    see rather than year 1.

    Ordered, so a chain of rules sorts chronologically without a key function.
    """

    start: datetime = MIN_INSTANT
    end: datetime = MAX_INSTANT

    @property
    def is_bounded(self) -> bool:
        return self.start != MIN_INSTANT or self.end != MAX_INSTANT

    @property
    def is_empty(self) -> bool:
        return self.start >= self.end

    @property
    def from_or_none(self) -> datetime | None:
        return None if self.start == MIN_INSTANT else self.start

    @property
    def until_or_none(self) -> datetime | None:
        return None if self.end == MAX_INSTANT else self.end

    def overlaps(self, other: Window) -> bool:
        """Do the two rules ever apply at the same instant?

        The question every duplicate check now asks. Two rules on the same field
        and the same scope are a mistake only if there is an instant where both
        claim it; disjoint windows are a migration, which is the point.
        """
        return self.start < other.end and other.start < self.end

    def intersect(self, other: Window) -> Window:
        """The window where both are in force. `is_empty` when there is none."""
        return Window(max(self.start, other.start), min(self.end, other.end))

    def subtract(self, other: Window) -> tuple[Window, ...]:
        """This window minus `other` - nothing, one piece, or two.

        Two when `other` sits strictly inside: a rule scoped to the middle of
        another rule's life leaves a head and a tail, and dropping either would
        publish a shadow over a stretch where nothing shadows anything.
        """
        if not self.overlaps(other):
            return (self,)
        pieces = []
        if self.start < other.start:
            pieces.append(Window(self.start, other.start))
        if other.end < self.end:
            pieces.append(Window(other.end, self.end))
        return tuple(pieces)

    def describe(self) -> str:
        """The window in prose, for a `MappingProblem` message."""
        if not self.is_bounded:
            return "at every instant"
        if self.start == MIN_INSTANT:
            return f"before {_iso(self.end)}"
        if self.end == MAX_INSTANT:
            return f"from {_iso(self.start)}"
        return f"from {_iso(self.start)} until {_iso(self.end)}"


#: The whole of time. The default window, and what every rule written before
#: `effective_from`/`effective_until` existed still means.
ALWAYS = Window()


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def subtract_all(window: Window, others: tuple[Window, ...]) -> tuple[Window, ...]:
    """`window` minus every one of `others`, as a set of disjoint pieces."""
    pieces = (window,)
    for other in others:
        pieces = tuple(p for piece in pieces for p in piece.subtract(other))
    return tuple(p for p in pieces if not p.is_empty)


def parse_instant(value: Any) -> datetime | None:
    """One `effective_from`/`effective_until` value as a UTC instant.

    Three spellings reach here, because YAML resolves two of them before this
    module ever sees them: a quoted `"2026-08-20T00:00:00Z"` arrives as `str`,
    an unquoted one as `datetime`, and an unquoted `2026-08-20` as `date`. All
    three are accepted and mean the same thing, so a file is not silently
    sensitive to a pair of quotes.

    A bare date is midnight UTC. A naive instant - no offset at all - is read as
    UTC too rather than as the machine's local time, because the pipeline runs on
    serverless compute whose local time is not the author's and a rule that moved
    by a timezone between two deploys is the least debuggable outcome available.

    `None` when the value is not a time at all; the caller reports that.
    """
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=UTC)
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    # `fromisoformat` reads `Z` only from 3.11 on, and the repo targets 3.12.
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def instant_sql(moment: datetime) -> str:
    """A window bound as SQL, with its offset carried in the string.

    `TIMESTAMP '...'` would be read in the *session* timezone, so the same
    mapping would cut over at a different instant on a cluster configured
    differently - and being consistently wrong by a fixed offset is the failure
    mode this repo already avoids for Jira's own timestamps. So the bound goes
    through `try_to_timestamp` with `JIRA_TS`, the same offset-carrying pattern
    `read_sql` uses, and means one instant everywhere. Spark folds it to a
    constant, so it costs nothing per row.
    """
    text = moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "+0000"
    return f"try_to_timestamp('{text}', \"{JIRA_TS}\")"


def window_sql(window: Window, column: str = OBSERVED_AT) -> str:
    """The predicate that says "this payload was observed inside the window".

    `''` for an unbounded window, which the callers read as "no test needed" -
    the branch is then exactly what it was before windows existed.
    """
    tests = []
    if window.start != MIN_INSTANT:
        tests.append(f"{column} >= {instant_sql(window.start)}")
    if window.end != MAX_INSTANT:
        tests.append(f"{column} < {instant_sql(window.end)}")
    return " AND ".join(tests)


# ---------------------------------------------------------------------------
# The parsed file
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class MappingProblem:
    """One thing wrong with - or worth knowing about - the mapping.

    Published as a row in the silver mapping-error table. `severity` is the
    triage axis: `error` means a column will not resolve, `warning` means it
    resolves but probably not to what was intended, `info` records a decision the
    resolver made that is easy to be surprised by (a shadowed field, mostly).

    `source_path` is which configuration file the problem is *in*. It exists
    because the error table now reports on two files: `conf/<env>.yml`, and
    `restatement/<env>.yml` beside it (see `..restatement`). Left `None` by the
    checks in this module, which is read as "the mapping file" - the pipeline
    stamps that path on, so a problem raised here needs no opinion about where
    the mapping lives.
    """

    severity: str
    check: str
    message: str
    canonical_name: str | None = None
    project_key: str | None = None
    field_id: str | None = None
    source_path: str | None = None


@dataclass(frozen=True)
class Source:
    """One `sources:` entry: which field id backs a canonical name, where - and when."""

    projects: tuple[str, ...]
    field_id: str
    extract: str | None = None
    #: `[effective_from, effective_until)` over the payload's `_extracted_at`.
    #: `ALWAYS` for a rule that names neither, which is every rule written before
    #: the keys existed.
    window: Window = ALWAYS
    #: Position in the file. Only used to break ties deterministically, so two
    #: runs of the same configuration always resolve the same way.
    ordinal: int = 0

    @property
    def is_site_wide(self) -> bool:
        return "*" in self.projects


@dataclass(frozen=True)
class CanonicalField:
    name: str
    type: str
    description: str = ""
    sources: tuple[Source, ...] = ()
    ordinal: int = 0

    @property
    def element_type(self) -> str | None:
        return element_type(self.type)

    @property
    def is_array(self) -> bool:
        return self.element_type is not None

    @property
    def spark_type(self) -> str:
        """The type to `CAST(NULL AS ...)` when the field does not resolve.

        A canonical column exists whether or not it resolves anywhere, so that a
        query written against silver keeps working when a project has no mapping
        for it. Typed NULL rather than untyped, so the column's type does not
        depend on which environment you deployed to.
        """
        return self.type.upper() if is_supported_type(self.type) else "STRING"


@dataclass(frozen=True)
class FieldMap:
    """A parsed, validated `conf/<env>.yml`."""

    environment: str
    version: int
    path: str
    fields: tuple[CanonicalField, ...] = ()
    #: `issue_scd2.tracked_columns` **as the file declares it**: `("*",)` or an
    #: explicit list of column names, neither of them validated against the table
    #: yet. Always set, whatever the file said - an unusable block falls back to
    #: `("*",)`.
    #:
    #: Named for the declaration rather than for the result, because
    #: `SilverConfig.tracked_columns` is the *resolved* list - `"*"` expanded,
    #: names checked against the columns the table has, self-moving columns left
    #: out - and the two are routinely different. One name for both invites
    #: reading `config.field_map.declared_tracked_columns` as the answer to "what
    #: does this table version on", which it is not.
    declared_tracked_columns: tuple[str, ...] = ("*",)
    problems: tuple[MappingProblem, ...] = ()

    @property
    def tracks_everything(self) -> bool:
        return "*" in self.declared_tracked_columns


def element_type(declared: str) -> str | None:
    """The `T` of `array<T>`; `None` for a scalar type, or for anything else.

    A free function as well as a `CanonicalField` property because the same
    question is asked of a *system* column's type - which is a plain string, not
    a canonical field - when `..restatement` renders a literal for it.
    """
    match = _ARRAY_TYPE.match(declared or "")
    return match.group(1) if match else None


def is_supported_type(declared: str) -> bool:
    if declared in SCALAR_TYPES or declared in TEMPORAL_TYPES:
        return True
    element = element_type(declared)
    return element is not None and element in ELEMENT_TYPES


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------


def _walk_up_to_conf(module_file: str, environment: str) -> list[Path]:
    """`conf/<env>.yml` in the nearest ancestor of `module_file` holding a `conf/`.

    A search rather than a fixed `parents[n]`: the silver pipeline sources sit
    four directories below the repository root, the tests import from a fifth,
    and a hard-coded depth is one directory move away from resolving to nothing.
    Which would be a quiet failure - "no mapping found" is precisely what this
    fallback exists to prevent.
    """
    for parent in Path(module_file).resolve().parents:
        if (parent / "conf").is_dir():
            return [
                parent / "conf" / f"{environment}.yml",
                parent / "conf" / f"{environment}.yaml",
            ]
    return []


def resolve_field_map_path(
    configured: str | None, environment: str, module_file: str | None = None
) -> Path:
    """Find `conf/<env>.yml`, from the pipeline configuration or by convention.

    Two routes, because the pipeline and the tests reach the file differently.
    The bundle sets `jira.field_map_path` to `${workspace.file_path}/conf`, which
    is where a deploy syncs the repository. Off-platform - the stubbed pipeline
    tests, or anyone reading the mapping from a notebook - there is no such
    setting, so we walk up from the calling module looking for a `conf/`.

    `module_file` is optional because that walk-up is not always available. A
    declarative pipeline loads its source files as notebooks, and a notebook has
    no `__file__`, so the caller has nothing to hand us and the configured path
    is the only route. Callers pass whatever `__file__` they have, or `None`.

    `configured` may name either the directory or the file itself; a directory is
    the useful form, since one setting then covers every environment.
    """
    candidates: list[Path] = []
    if configured:
        given = Path(configured)
        # A file, or a directory that we complete with the environment name.
        candidates += [given] if given.suffix in (".yml", ".yaml") else []
        candidates += [given / f"{environment}.yml", given / f"{environment}.yaml"]
    if module_file:
        candidates += _walk_up_to_conf(module_file, environment)

    for candidate in candidates:
        if candidate.is_file():
            return candidate
    tried = ", ".join(str(c) for c in candidates) if candidates else "nothing"
    raise FileNotFoundError(
        f"no field mapping for environment {environment!r}. Tried, in order: "
        + tried
        + ". Set `jira.field_map_path` in the pipeline configuration to the "
        "directory holding the conf files, or add the missing file."
        + (
            " There is no `__file__` to resolve the mapping relative to - a "
            "notebook-loaded module has none - so `jira.field_map_path` is the "
            "only route here."
            if not module_file
            else ""
        )
    )


def load_field_map(path: str | Path, environment: str | None = None) -> FieldMap:
    """Parse and validate one `conf/<env>.yml`.

    Raises only when there is nothing to run: an unreadable file, or one with no
    `canonical_fields` at all. Every other problem becomes a `MappingProblem` on
    the returned map, because a silver layer that publishes eleven of twelve
    canonical columns and *says which one is broken* is far more useful than one
    that refuses to start.
    """
    path = Path(path)
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except OSError as exc:  # unreadable, missing, permission
        raise FileNotFoundError(f"cannot read the field mapping {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise ValueError(f"{path} is not valid YAML: {exc}") from exc

    if not isinstance(raw, dict):
        raise ValueError(f"{path} must be a YAML mapping, got {type(raw).__name__}")

    problems: list[MappingProblem] = []
    env = str(raw.get("environment") or environment or "unknown")
    if environment and raw.get("environment") and str(raw["environment"]) != environment:
        # The file says one thing and the deployment says another. Almost always
        # a copy-paste when a new environment was added, and it is the single
        # cheapest way to catch "prod is running the UAT mapping".
        problems.append(
            MappingProblem(
                SEVERITY_ERROR,
                "environment_mismatch",
                f"{path.name} declares environment {raw['environment']!r} but the "
                f"pipeline is configured for {environment!r}. One of the two is wrong, "
                "and the custom field ids almost certainly differ between them.",
            )
        )
        env = environment

    version = raw.get("mapping_version")
    if not isinstance(version, int):
        problems.append(
            MappingProblem(
                SEVERITY_WARNING,
                "missing_mapping_version",
                "`mapping_version` is absent or not an integer. It is what tells you "
                "which revision of the mapping produced a given silver table.",
            )
        )
        version = 0

    known_keys = {"mapping_version", "environment", "canonical_fields", SCD2_TABLE}
    for unknown in sorted(set(raw) - known_keys):
        if unknown in RETIRED_SETTINGS:
            problems.append(
                MappingProblem(
                    RETIRED_SETTINGS[unknown][0],
                    "retired_setting",
                    RETIRED_SETTINGS[unknown][1],
                )
            )
            continue
        problems.append(
            MappingProblem(
                SEVERITY_INFO,
                "unknown_setting",
                f"top-level key {unknown!r} is not understood and was ignored.",
            )
        )

    entries = raw.get("canonical_fields")
    if not isinstance(entries, list) or not entries:
        raise ValueError(
            f"{path} declares no `canonical_fields`. A mapping with no fields would "
            "publish a silver layer with no standardised columns, which is never what "
            "was meant - delete the file or add at least one field."
        )

    fields, field_problems = _parse_fields(entries)
    problems.extend(field_problems)

    tracked, tracked_problems = _parse_tracked_columns(raw.get(SCD2_TABLE), SCD2_TABLE)
    problems.extend(tracked_problems)

    return FieldMap(
        environment=env,
        version=version,
        path=str(path),
        fields=fields,
        declared_tracked_columns=tracked,
        problems=tuple(problems),
    )


def _parse_fields(
    entries: list[Any],
) -> tuple[tuple[CanonicalField, ...], list[MappingProblem]]:
    problems: list[MappingProblem] = []
    fields: list[CanonicalField] = []
    seen: set[str] = set()

    for ordinal, entry in enumerate(entries):
        if not isinstance(entry, dict):
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "malformed_field",
                    f"canonical_fields[{ordinal}] is a {type(entry).__name__}, not a mapping.",
                )
            )
            continue

        name = str(entry.get("name") or "").strip()
        if not _CANONICAL_NAME.match(name):
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "invalid_canonical_name",
                    f"canonical_fields[{ordinal}] has name {entry.get('name')!r}. Names "
                    "become silver column names, so they must be lower_snake_case.",
                    canonical_name=name or None,
                )
            )
            continue
        if name in seen:
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "duplicate_canonical_name",
                    f"{name!r} is declared more than once; only the first declaration "
                    "is used. Two columns cannot share a name.",
                    canonical_name=name,
                )
            )
            continue
        seen.add(name)

        declared = str(entry.get("type") or "").strip().lower()
        if not is_supported_type(declared):
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "unsupported_type",
                    f"{name!r} declares type {entry.get('type')!r}. Supported: "
                    + ", ".join(sorted(SCALAR_TYPES | TEMPORAL_TYPES))
                    + ", array<"
                    + "|".join(sorted(ELEMENT_TYPES))
                    + f">. The column is published as NULL {CanonicalField(name, declared).spark_type}.",
                    canonical_name=name,
                )
            )

        sources, source_problems = _parse_sources(name, entry.get("sources"))
        problems.extend(source_problems)
        fields.append(
            CanonicalField(
                name=name,
                type=declared,
                description=str(entry.get("description") or ""),
                sources=sources,
                ordinal=ordinal,
            )
        )

    return tuple(fields), problems


def _parse_sources(
    name: str, raw_sources: Any
) -> tuple[tuple[Source, ...], list[MappingProblem]]:
    problems: list[MappingProblem] = []
    if not isinstance(raw_sources, list) or not raw_sources:
        problems.append(
            MappingProblem(
                SEVERITY_ERROR,
                "no_sources",
                f"{name!r} has no `sources`, so it resolves to NULL everywhere.",
                canonical_name=name,
            )
        )
        return (), problems

    sources: list[Source] = []
    for ordinal, entry in enumerate(raw_sources):
        if not isinstance(entry, dict):
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "malformed_source",
                    f"{name!r} source {ordinal} is a {type(entry).__name__}, not a mapping.",
                    canonical_name=name,
                )
            )
            continue

        field_id = str(entry.get("field_id") or "").strip()
        if not _FIELD_ID.match(field_id):
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "invalid_field_id",
                    f"{name!r} source {ordinal} has field_id {entry.get('field_id')!r}. "
                    "Expected a Jira field id such as `customfield_11016` or `duedate`.",
                    canonical_name=name,
                    field_id=field_id or None,
                )
            )
            continue

        raw_projects = entry.get("projects", ["*"])
        if isinstance(raw_projects, str):
            raw_projects = [raw_projects]
        if not isinstance(raw_projects, list) or not raw_projects:
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "invalid_projects",
                    f"{name!r} source {ordinal} has projects {entry.get('projects')!r}. "
                    'Expected a list of project keys, or ["*"] for every project.',
                    canonical_name=name,
                    field_id=field_id,
                )
            )
            continue

        projects: list[str] = []
        for project in raw_projects:
            key = str(project).strip()
            if key == "*" or _PROJECT_KEY.match(key):
                projects.append(key)
            else:
                problems.append(
                    MappingProblem(
                        SEVERITY_ERROR,
                        "invalid_project_key",
                        f"{name!r} source {ordinal} names project {project!r}, which is "
                        "not a Jira project key.",
                        canonical_name=name,
                        field_id=field_id,
                    )
                )
        if not projects:
            continue
        if "*" in projects and len(projects) > 1:
            problems.append(
                MappingProblem(
                    SEVERITY_WARNING,
                    "redundant_projects",
                    f"{name!r} source {ordinal} mixes '*' with named projects; '*' "
                    "already covers them, so the names are ignored.",
                    canonical_name=name,
                    field_id=field_id,
                )
            )
            projects = ["*"]

        problems.extend(_unknown_source_keys(name, ordinal, field_id, entry))

        window, window_problems = _parse_window(name, ordinal, field_id, entry)
        problems.extend(window_problems)

        extract = entry.get("extract")
        sources.append(
            Source(
                projects=tuple(dict.fromkeys(projects)),
                field_id=field_id,
                extract=str(extract).strip() if extract else None,
                window=window,
                ordinal=ordinal,
            )
        )

    return tuple(sources), problems


def _unknown_source_keys(
    name: str, ordinal: int, field_id: str, entry: dict[str, Any]
) -> list[MappingProblem]:
    """A key on a `sources:` entry that this module does not read.

    `warning`, not `info`: an ignored key means the rule is doing something other
    than what the file says, and `info` is filtered out by the triage query the
    conf files themselves recommend. Not `error` either - the column still
    resolves, just not to what was meant - so the severity contract holds.

    The suggestion is the useful half. `effective_untill` is the misspelling this
    check exists for, and "did you mean `effective_until`" is the difference
    between a row somebody reads and a row somebody skims.
    """
    problems = []
    for unknown in sorted(set(entry) - set(SOURCE_KEYS)):
        near = difflib.get_close_matches(str(unknown), SOURCE_KEYS, n=1, cutoff=0.7)
        hint = f" Did you mean {near[0]!r}?" if near else ""
        problems.append(
            MappingProblem(
                SEVERITY_WARNING,
                "unknown_source_key",
                f"{name!r} source {ordinal} has a key {unknown!r}, which is not read "
                f"and was ignored.{hint} A `sources:` entry takes "
                + ", ".join(f"`{key}`" for key in SOURCE_KEYS)
                + ".",
                canonical_name=name,
                field_id=field_id or None,
            )
        )
    return problems


def parse_window(
    subject: str,
    entry: dict[str, Any],
    dead_tail: str,
    canonical_name: str | None = None,
    field_id: str | None = None,
) -> tuple[Window, list[MappingProblem]]:
    """`effective_from` / `effective_until` on one entry of any windowed block.

    An unreadable bound is dropped rather than guessed at, and the entry keeps the
    end of the window that did parse. That is the conservative half: a dropped
    `effective_until` widens the entry to "still in force", so a `sources:` rule
    keeps reading the field it was reading and a restatement keeps applying -
    wrong-but-unchanged rather than silently switching off at deploy.

    `subject` and `dead_tail` are prose the caller owns, because the same two
    checks now serve two blocks that fail differently. A `sources:` rule with an
    empty window stops reading a field id; a restatement with one stops asserting
    a value. Naming the wrong consequence is worse than naming none.
    """
    problems: list[MappingProblem] = []
    bounds: dict[str, datetime] = {}

    for key in BOUND_KEYS:
        if key not in entry or entry[key] is None:
            continue
        moment = parse_instant(entry[key])
        if moment is None:
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "invalid_effective_bound",
                    f"{subject} has {key} {entry[key]!r}, which is not a "
                    "date or an instant. Expected ISO-8601 - `2026-08-20`, "
                    "`2026-08-20T00:00:00Z` or `2026-08-20T09:15:00+08:00`. The bound is "
                    "ignored, so the rule stays in force on that side.",
                    canonical_name=canonical_name,
                    field_id=field_id,
                )
            )
            continue
        bounds[key] = moment

    window = Window(
        bounds.get("effective_from", MIN_INSTANT),
        bounds.get("effective_until", MAX_INSTANT),
    )
    if window.is_empty:
        problems.append(
            MappingProblem(
                SEVERITY_ERROR,
                "empty_effective_window",
                f"{subject} is in force from {_iso(window.start)} until "
                f"{_iso(window.end)}, which is no time at all, so {dead_tail}. "
                "The bounds are half-open - "
                "`[effective_from, effective_until)` - so they may name the same "
                "instant only if that is meant to select nothing.",
                canonical_name=canonical_name,
                field_id=field_id,
            )
        )
    return window, problems


def _parse_window(
    name: str, ordinal: int, field_id: str, entry: dict[str, Any]
) -> tuple[Window, list[MappingProblem]]:
    """`parse_window` for one `sources:` entry, which is where it started."""
    return parse_window(
        f"{name!r} source {ordinal}",
        entry,
        f"{field_id} is never read and the rule is dead",
        canonical_name=name,
        field_id=field_id,
    )


def _parse_tracked_columns(
    raw: Any, table: str
) -> tuple[tuple[str, ...], list[MappingProblem]]:
    """The `<table>.tracked_columns` block. Anything unusable falls back to `*`.

    Written under the table it configures rather than as a bare top-level key, so
    a name the table has no column for reads as a mistake in that table's list
    rather than as something to reinterpret.

    Defaults to `["*"]` - track everything - because that is the answer that
    cannot silently lose history. Narrowing it is an optimisation you make on
    purpose once you know which columns you care about.
    """
    if raw is None:
        return ("*",), []
    if not isinstance(raw, dict):
        return ("*",), [
            MappingProblem(
                SEVERITY_WARNING,
                "malformed_table_settings",
                f"`{table}` is a {type(raw).__name__}, not a mapping; tracking every "
                f"column of {table}. It takes one key, `tracked_columns`.",
            )
        ]

    problems = [
        MappingProblem(
            SEVERITY_INFO,
            "unknown_setting",
            f"`{table}.{unknown}` is not understood and was ignored.",
        )
        for unknown in sorted(set(raw) - {"tracked_columns"})
    ]

    tracked = raw.get("tracked_columns", ["*"])
    if isinstance(tracked, str):
        tracked = [tracked]
    if not isinstance(tracked, list) or not tracked:
        problems.append(
            MappingProblem(
                SEVERITY_WARNING,
                "malformed_tracked_columns",
                f"`{table}.tracked_columns` is empty or not a list; tracking every "
                f"column of {table}.",
            )
        )
        return ("*",), problems

    names = tuple(dict.fromkeys(str(t).strip() for t in tracked if str(t).strip()))
    if "*" in names and len(names) > 1:
        problems.append(
            MappingProblem(
                SEVERITY_WARNING,
                "redundant_tracked_columns",
                f"`{table}.tracked_columns` mixes '*' with explicit names; '*' already "
                "covers them, so the names are ignored.",
            )
        )
        return ("*",), problems
    return names or ("*",), problems


# ---------------------------------------------------------------------------
# Resolution: which field id wins, where
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ResolvedSource:
    canonical_name: str
    field_id: str
    extract: str | None
    sql: str
    #: `site` for a `*` rule, `project` for a named one.
    scope: str
    #: When this rule is in force, over the payload's `_extracted_at`.
    window: Window = ALWAYS
    project_key: str | None = None


@dataclass(frozen=True)
class Shadow:
    """A stretch of time where another canonical field took the field id here.

    Carries a window for the same reason a source does: a claim that expires
    stops shadowing when it expires, and the displaced column starts resolving
    again from that instant. A shadow without a window - the ordinary case - is
    `ALWAYS` and behaves exactly as it did before windows existed.
    """

    canonical_name: str
    project_key: str
    shadowed_by: str
    field_id: str
    window: Window = ALWAYS


@dataclass(frozen=True)
class ResolvedWindow:
    """One stretch of a canonical column's life in one project, and what it reads.

    The gap-free timeline `silver_field_mapping` publishes: consecutive windows,
    each labelled with why it resolves the way it does, covering all of time. A
    stretch nothing claims is `unmapped` and published as such rather than left
    out, because "the column is NULL between March and June" is the question this
    table exists to answer and an absent row answers nothing.
    """

    canonical_name: str
    project_key: str | None
    window: Window
    source: ResolvedSource | None
    #: `project` | `site` | `shadowed` | `unmapped`
    resolution: str
    shadowed_by: str | None = None


@dataclass(frozen=True)
class Resolution:
    """What the mapping resolves to, before any project list is known.

    `*` cannot be expanded here - the project list lives in Jira, not in the
    file - so this keeps the two levels apart: `site` is the fallback for any
    project, `by_project` overrides it for named ones, and `shadowed` records the
    projects where a site-wide rule was displaced by another canonical field's
    named rule.

    Each of the three is a *chain* rather than a single entry, because a rule now
    carries a window and a canonical name may therefore be backed by one field id
    for one stretch of observation time and another for the next. The chains are
    sorted chronologically and, within a scope, are guaranteed non-overlapping:
    two rules that would both claim the same instant are a `duplicate_*` problem
    and the later one is dropped.
    """

    field_map: FieldMap
    #: project key -> canonical name -> the named rules in force there, in order
    by_project: dict[str, dict[str, tuple[ResolvedSource, ...]]] = dataclass_field(
        default_factory=dict
    )
    #: canonical name -> the `*` rules, in order
    site: dict[str, tuple[ResolvedSource, ...]] = dataclass_field(default_factory=dict)
    #: canonical name -> project key -> when another field took the field id
    shadowed: dict[str, dict[str, tuple[Shadow, ...]]] = dataclass_field(default_factory=dict)
    problems: tuple[MappingProblem, ...] = ()

    @property
    def named_projects(self) -> tuple[str, ...]:
        """Every project key the file mentions explicitly."""
        keys = set(self.by_project)
        for projects in self.shadowed.values():
            keys.update(projects)
        return tuple(sorted(keys))

    def site_sources(self, canonical: str) -> tuple[ResolvedSource, ...]:
        return self.site.get(canonical, ())

    def project_sources(self, canonical: str, project: str) -> tuple[ResolvedSource, ...]:
        return self.by_project.get(project, {}).get(canonical, ())

    def shadows(self, canonical: str, project: str) -> tuple[Shadow, ...]:
        return self.shadowed.get(canonical, {}).get(project, ())

    def source_for(self, canonical: str, project: str, at: datetime) -> ResolvedSource | None:
        """The rule backing `canonical` in `project` for a payload observed at `at`.

        `at` is required, and deliberately: with windows in the file there is no
        longer one answer to "what does this resolve to", and a default would pick
        an instant on the caller's behalf - either the wall clock, making the
        function non-deterministic in a module whose whole contract is that the
        same file always resolves the same way, or the end of time, quietly
        hiding every rule that has already expired.
        """
        for source in self.project_sources(canonical, project):
            if source.window.start <= at < source.window.end:
                return source
        for shadow in self.shadows(canonical, project):
            if shadow.window.start <= at < shadow.window.end:
                return None
        for source in self.site_sources(canonical):
            if source.window.start <= at < source.window.end:
                return source
        return None

    def timeline(self, canonical: str, project: str | None) -> tuple[ResolvedWindow, ...]:
        """Every stretch of time and what `canonical` reads during it, in order.

        `project=None` asks the same question of the `*` rules alone, which is
        what a project the file never names resolves to.

        Built by subtraction, in precedence order: a named rule owns its window
        outright, a shadow takes what is left of its own window, the `*` rules
        take what neither claimed, and whatever nothing claims is `unmapped`. So
        the windows are disjoint and cover all of time - the same guarantee the
        `CASE` in `column_sql` relies on, arrived at the same way.
        """
        claimed: list[Window] = []
        windows: list[ResolvedWindow] = []

        if project is not None:
            for source in self.project_sources(canonical, project):
                windows.append(
                    ResolvedWindow(canonical, project, source.window, source, "project")
                )
                claimed.append(source.window)
            for shadow in self.shadows(canonical, project):
                for piece in subtract_all(shadow.window, tuple(claimed)):
                    windows.append(
                        ResolvedWindow(
                            canonical, project, piece, None, "shadowed", shadow.shadowed_by
                        )
                    )
                    claimed.append(piece)

        for source in self.site_sources(canonical):
            for piece in subtract_all(source.window, tuple(claimed)):
                windows.append(ResolvedWindow(canonical, project, piece, source, "site"))
                claimed.append(piece)

        for gap in subtract_all(ALWAYS, tuple(claimed)):
            windows.append(ResolvedWindow(canonical, project, gap, None, "unmapped"))

        return tuple(sorted(windows, key=lambda w: w.window))


def _normalised_extract(extract: str | None) -> str:
    """`None`, `$` and `$[*]` all mean "the whole value", for conflict purposes."""
    if not extract or extract in ("$", "$[*]"):
        return ""
    return extract


def resolve(field_map: FieldMap) -> Resolution:
    """Apply the four precedence rules to a parsed mapping.

    Everything is sorted or ordinal-keyed, so the same file always resolves to
    the same expressions - a pipeline whose column definitions depended on dict
    iteration order would rebuild tables for no reason.
    """
    problems = list(field_map.problems)
    site: dict[str, list[ResolvedSource]] = defaultdict(list)
    by_project: dict[str, dict[str, list[ResolvedSource]]] = defaultdict(
        lambda: defaultdict(list)
    )

    for field in field_map.fields:
        for source in field.sources:
            sql, error = expression_for(field, source)
            if error is not None:
                problems.append(error)
                continue
            if source.window.is_empty:
                continue  # reported at parse time; a dead rule earns no branch

            if source.is_site_wide:
                clash = _overlapping(site[field.name], source.window)
                if clash is not None:
                    problems.append(
                        MappingProblem(
                            SEVERITY_WARNING,
                            "duplicate_site_source",
                            f"{field.name!r} has two '*' sources in force at the same "
                            f"time - {clash.field_id} {clash.window.describe()} and "
                            f"{source.field_id} {source.window.describe()}. "
                            f"{clash.field_id} is used and {source.field_id} is ignored. "
                            "Scope one of them to the projects it applies to, or give "
                            "them `effective_from`/`effective_until` bounds that do not "
                            "overlap.",
                            canonical_name=field.name,
                            field_id=source.field_id,
                        )
                    )
                    continue
                site[field.name].append(
                    ResolvedSource(
                        field.name, source.field_id, source.extract, sql, "site", source.window
                    )
                )
                continue

            for project in source.projects:
                clash = _overlapping(by_project[project][field.name], source.window)
                if clash is not None:
                    problems.append(
                        MappingProblem(
                            SEVERITY_WARNING,
                            "duplicate_project_scope",
                            f"{field.name!r} is mapped twice for project {project} in "
                            f"force at the same time - {clash.field_id} "
                            f"{clash.window.describe()} and {source.field_id} "
                            f"{source.window.describe()}. {clash.field_id} is used and "
                            f"{source.field_id} is ignored. Give them "
                            "`effective_from`/`effective_until` bounds that do not "
                            "overlap if this was a migration.",
                            canonical_name=field.name,
                            project_key=project,
                            field_id=source.field_id,
                        )
                    )
                    continue
                by_project[project][field.name].append(
                    ResolvedSource(
                        field.name,
                        source.field_id,
                        source.extract,
                        sql,
                        "project",
                        source.window,
                        project,
                    )
                )

    ordered_site = {name: _chain(rules) for name, rules in sorted(site.items())}
    ordered_projects = {
        project: {name: _chain(rules) for name, rules in sorted(fields.items())}
        for project, fields in sorted(by_project.items())
    }

    shadowed = _shadowing(field_map, ordered_site, ordered_projects, problems)
    _report_equal_specificity_claims(field_map, ordered_site, ordered_projects, problems)

    resolution = Resolution(
        field_map=field_map,
        by_project=ordered_projects,
        site=ordered_site,
        shadowed=shadowed,
        problems=tuple(problems),
    )
    # Last, because it is the only check phrased over the resolved timelines
    # rather than over the rules that built them.
    return replace(
        resolution,
        problems=resolution.problems + tuple(_report_uncovered_windows(resolution)),
    )


def _report_uncovered_windows(resolution: Resolution) -> list[MappingProblem]:
    """A stretch between two rules that neither of them covers.

    The other half of making disjoint windows legal. Two rules that overlap are
    still a `duplicate_*` warning; two that were *meant* to meet and do not leave
    a band of observation time where the column is NULL, and before this check
    that band had no diagnostic at all - which is the failure the mapping-error
    table exists to prevent, arrived at from the other direction.

    Only **interior** gaps. A timeline that starts or ends unmapped is a rule
    introduced or retired, which is ordinary: a custom field created last March
    has no rule covering the payloads from February, and `effective_until` with
    nothing after it is how a field is decommissioned. Neither is distinguishable
    from intent, and warning about them would put a standing row on every correct
    file. A hole with a rule on *both* sides is not ambiguous - it is two dates
    that were supposed to be one.
    """
    problems: list[MappingProblem] = []
    seen: set[tuple[str, Window]] = set()

    for field in resolution.field_map.fields:
        for project in (None, *resolution.named_projects):
            timeline = resolution.timeline(field.name, project)
            for index, resolved in enumerate(timeline):
                if resolved.resolution != "unmapped":
                    continue
                if index == 0 or index == len(timeline) - 1:
                    continue
                # A named project falling back to the `*` rules inherits the site
                # timeline's holes; report each hole once, where it is defined.
                key = (field.name, resolved.window)
                if key in seen:
                    continue
                seen.add(key)
                where = f"project {project}" if project else "every project"
                problems.append(
                    MappingProblem(
                        SEVERITY_WARNING,
                        "uncovered_window",
                        f"{field.name!r} has no rule in force {resolved.window.describe()} "
                        f"in {where}, but has one on either side of it - so the column is "
                        "NULL for every payload bronze observed in that band, and only "
                        "that band. Two windows that were meant to hand over should name "
                        "the same instant: the bounds are half-open, so "
                        "`effective_until: X` and `effective_from: X` meet exactly.",
                        canonical_name=field.name,
                        project_key=project,
                    )
                )
    return problems


def _chain(rules: list[ResolvedSource]) -> tuple[ResolvedSource, ...]:
    """One scope's rules, chronologically. Guaranteed non-overlapping by `resolve`."""
    return tuple(sorted(rules, key=lambda r: r.window))


def _overlapping(rules: list[ResolvedSource], window: Window) -> ResolvedSource | None:
    """The already-accepted rule this window collides with, if any.

    The check that turns "a canonical name may have one rule per scope" into "one
    rule per scope *per instant*" - which is what makes a cutover expressible at
    all, and still refuses the case the old rule existed for: two rules that are
    both in force, where nothing decides between them.
    """
    return next((rule for rule in rules if rule.window.overlaps(window)), None)


def _shadowing(
    field_map: FieldMap,
    site: dict[str, tuple[ResolvedSource, ...]],
    by_project: dict[str, dict[str, tuple[ResolvedSource, ...]]],
    problems: list[MappingProblem],
) -> dict[str, dict[str, tuple[Shadow, ...]]]:
    """Rule 2: a named claim on a field id displaces another field's `*` claim.

    Only when both want the *same sub-path* - `story_points` and `tshirt_size`
    both reading the whole of `customfield_11016` is a genuine conflict, while
    `sprint_ids` (`$[*].id`) and `sprint_names` (`$[*].name`) are not.

    **And only while both are in force.** A shadow is the intersection of the two
    windows, minus any stretch where the displaced field has a named rule of its
    own here - it is not falling back to `*` then, so there is nothing to
    displace. A claim that expires stops shadowing at that instant and the
    displaced column starts resolving again, which is what makes a per-project
    field migration expressible without also freezing every other field the
    project claims.

    An `info` row goes out for every displacement, and names the window when
    there is one. It is not an error - it is usually exactly what the file
    intended - but "story_points is NULL in OPS" is otherwise indistinguishable
    from a broken mapping, and this is the row that tells you which it is.
    """
    shadowed: dict[str, dict[str, list[Shadow]]] = defaultdict(lambda: defaultdict(list))
    order = {f.name: f.ordinal for f in field_map.fields}

    for project in sorted(by_project):
        overrides = by_project[project]
        for winner in sorted(overrides, key=lambda n: order.get(n, 0)):
            for claim in overrides[winner]:
                claimed = (claim.field_id, _normalised_extract(claim.extract))
                for loser in sorted(site, key=lambda n: order.get(n, 0)):
                    if loser == winner:
                        continue
                    own = tuple(rule.window for rule in overrides.get(loser, ()))
                    for site_source in site[loser]:
                        if (
                            site_source.field_id,
                            _normalised_extract(site_source.extract),
                        ) != claimed:
                            continue
                        overlap = claim.window.intersect(site_source.window)
                        if overlap.is_empty:
                            continue
                        for piece in subtract_all(overlap, own):
                            shadowed[loser][project].append(
                                Shadow(loser, project, winner, site_source.field_id, piece)
                            )
                            problems.append(
                                MappingProblem(
                                    SEVERITY_INFO,
                                    "shadowed_by_project_rule",
                                    f"{loser!r} is NULL in project {project} "
                                    f"{piece.describe()}: its '*' rule reads "
                                    f"{site_source.field_id}, which {winner!r} claims "
                                    f"for {project} specifically. This is the precedence "
                                    "rule working as intended - remove the "
                                    f"{winner!r} rule if it was not.",
                                    canonical_name=loser,
                                    project_key=project,
                                    field_id=site_source.field_id,
                                )
                            )
    return {
        name: {
            project: tuple(sorted(shadows, key=lambda s: s.window))
            for project, shadows in sorted(projects.items())
        }
        for name, projects in sorted(shadowed.items())
    }


def _report_equal_specificity_claims(
    field_map: FieldMap,
    site: dict[str, tuple[ResolvedSource, ...]],
    by_project: dict[str, dict[str, tuple[ResolvedSource, ...]]],
    problems: list[MappingProblem],
) -> None:
    """Two canonical fields wanting the same sub-path at the *same* specificity.

    Nothing decides between them - both columns are published and both read the
    same bytes, which is well-defined but almost never intended. A warning rather
    than an error: the pipeline still runs, and the row says which two names to
    look at.

    Windows narrow it the same way they narrow shadowing: two names reading one
    field id in windows that never overlap are a handover, not an ambiguity, and
    reporting it would put a standing warning on the file that describes a
    migration correctly.
    """

    order = {f.name: f.ordinal for f in field_map.fields}

    def check(claims: dict[str, tuple[ResolvedSource, ...]], project: str | None) -> None:
        grouped: dict[tuple[str, str], list[ResolvedSource]] = defaultdict(list)
        for rules in claims.values():
            for rule in rules:
                grouped[(rule.field_id, _normalised_extract(rule.extract))].append(rule)
        for (field_id, extract), rules in sorted(grouped.items()):
            clashing = {
                rule.canonical_name: rule
                for rule in rules
                for other in rules
                if other.canonical_name != rule.canonical_name
                and rule.window.overlaps(other.window)
            }
            if len(clashing) < 2:
                continue
            ordered = sorted(clashing, key=lambda n: order.get(n, 0))
            where = f"project {project}" if project else "every project"
            when = clashing[ordered[0]].window
            at_once = f" at once {when.describe()}" if when.is_bounded else ""
            problems.append(
                MappingProblem(
                    SEVERITY_WARNING,
                    "ambiguous_claim",
                    f"{', '.join(repr(n) for n in ordered)} all read "
                    f"{field_id}{extract or ''} in {where}{at_once}. Both columns are "
                    "published and both hold the same value; scope one of them, give "
                    "them different `extract` paths if they were meant to read different "
                    "parts, or bound them with `effective_from`/`effective_until` if one "
                    "replaced the other.",
                    canonical_name=ordered[0],
                    project_key=project,
                    field_id=field_id,
                )
            )

    check(site, None)
    for project in sorted(by_project):
        check(by_project[project], project)


# ---------------------------------------------------------------------------
# The expression grammar
# ---------------------------------------------------------------------------


def parse_path(extract: str) -> tuple[str, ...] | None:
    """`$.a[0].b` -> `('.a', '[0]', '.b')`. `None` when it is not a path at all.

    Segment-wise rather than one regular expression per shape, because the useful
    paths are combinations - `$.content.content[0].text` walks two keys, an index
    and a key - and enumerating the combinations is how a grammar ends up
    rejecting the one shape somebody's field actually has.
    """
    if not extract.startswith("$"):
        return None
    segments: list[str] = []
    position = 1
    while position < len(extract):
        segment = _PATH_SEGMENT.match(extract, position)
        if segment is None:
            return None
        segments.append(segment.group(0))
        position = segment.end()
    return tuple(segments)


#: The whole grammar in one sentence, for the error message that rejects
#: everything else. Kept beside the parser so the two cannot drift.
_GRAMMAR_HINT = (
    "omit it to read the field itself, or give a path built from `.key`, `[0]` and "
    "at most one `[*]` - `$.value`, `$.content.content[0].text`, `$[*]`, `$[*].id` - "
    "or `adf_text($.path)` for an Atlassian Document Format value"
)


def expression_for(
    field: CanonicalField, source: Source
) -> tuple[str, MappingProblem | None]:
    """Turn (field id, extract, type) into SQL over the issue `payload` VARIANT.

    The whole supported grammar, and nothing else - an `extract` this does not
    recognise is a configuration error rather than something to pass through to
    Spark and find out at runtime:

    ==================  =========================  ============================
    type                extract                    reads
    ==================  =========================  ============================
    scalar / temporal   (none)                     the field's value
    scalar / temporal   ``$.value``                one key of an object
    scalar / temporal   ``$.a.b[0].c``             any path with no ``[*]``
    ``array<T>``        (none), ``$``, ``$[*]``    an array-valued field
    ``array<T>``        ``$[*].id``                one key per element
    ``array<T>``        ``$.a.b[*].c``             the same, nested
    ``string``          ``adf_text($.content)``    the prose in a rich-text field
    ==================  =========================  ============================

    A path selects *one* value unless it crosses an array with ``[*]``, and then
    it selects one per element - which is the whole of the type rule: exactly one
    ``[*]`` needs ``array<T>``, no ``[*]`` needs a scalar.
    """
    if not is_supported_type(field.type):
        return f"CAST(NULL AS {field.spark_type})", None  # already reported at parse time

    path = f"$.fields.{source.field_id}"
    extract = source.extract

    if extract is None:
        return read_sql(path, field.type), None

    document = _ADF_TEXT.match(extract)
    if document:
        return _adf_expression(field, source, path, document.group(1))

    segments = parse_path(extract)
    if segments is None:
        return f"CAST(NULL AS {field.spark_type})", MappingProblem(
            SEVERITY_ERROR,
            "unsupported_extract",
            f"{field.name!r} has extract {extract!r}, which is not a supported form: "
            + _GRAMMAR_HINT
            + ".",
            canonical_name=field.name,
            field_id=source.field_id,
        )

    wildcards = [index for index, segment in enumerate(segments) if segment == _WILDCARD]
    if len(wildcards) > 1:
        # Two wildcards mean an array of arrays flattened into one column, and
        # the only Jira shape that wants it is a document - which `adf_text`
        # already does properly, to any depth, rather than to exactly two.
        return f"CAST(NULL AS {field.spark_type})", MappingProblem(
            SEVERITY_ERROR,
            "multiple_array_wildcards",
            f"{field.name!r} has extract {extract!r}, which crosses "
            f"{len(wildcards)} arrays. One `[*]` per extract: it is what makes the "
            "column an array of the values under it. For a rich-text field, use "
            "`adf_text($)`.",
            canonical_name=field.name,
            field_id=source.field_id,
        )

    if not wildcards:
        return read_sql(f"{path}{''.join(segments)}", field.type), None

    if not field.is_array:
        return read_sql(path, field.type), MappingProblem(
            SEVERITY_ERROR,
            "extract_returns_array",
            f"{field.name!r} declares type {field.type!r} but its extract "
            f"{extract!r} reads across an array. Declare array<{field.type}>, or "
            "select one element with `[0]` instead of `[*]`.",
            canonical_name=field.name,
            field_id=source.field_id,
        )

    at = wildcards[0]
    array_path = f"{path}{''.join(segments[:at])}"
    pluck = "".join(segments[at + 1 :])
    if not pluck:
        return read_sql(array_path, field.type), None
    return pluck_sql(array_path, pluck, field.element_type or "string"), None


def _adf_expression(
    field: CanonicalField, source: Source, path: str, inner: str
) -> tuple[str, MappingProblem | None]:
    """`adf_text($.content)`: the argument is an ordinary path to the document."""
    segments = parse_path(inner)
    if segments is None or _WILDCARD in segments:
        return f"CAST(NULL AS {field.spark_type})", MappingProblem(
            SEVERITY_ERROR,
            "unsupported_extract",
            f"{field.name!r} has extract {source.extract!r}. `adf_text` takes a plain "
            f"path to the document - `adf_text($)` or `adf_text($.content)` - and "
            f"{inner!r} is not one: it must select a single value, so no `[*]`.",
            canonical_name=field.name,
            field_id=source.field_id,
        )
    if field.type != "string":
        return f"CAST(NULL AS {field.spark_type})", MappingProblem(
            SEVERITY_ERROR,
            "adf_text_needs_string",
            f"{field.name!r} declares type {field.type!r} and reads {source.extract!r}. "
            "Flattening a document yields prose, so the column has to be `string`.",
            canonical_name=field.name,
            field_id=source.field_id,
        )
    return adf_text_sql(f"{path}{''.join(segments)}"), None


def _variant(path: str, typ: str) -> str:
    return f"try_variant_get(payload, '{path}', '{typ}')"


def read_sql(path: str, typ: str) -> str:
    """One value out of the payload, cast to the declared type.

    Dates and timestamps go through the string form on purpose. Jira writes
    date-only fields as `2026-07-30` and datetime fields as
    `2026-07-30T09:15:22.123+0800`; casting the VARIANT straight to TIMESTAMP
    drops the offset on the second form, which is wrong by the token owner's UTC
    offset and - because it is *consistently* wrong - looks fine.
    """
    if typ == "date":
        return f"try_to_date({_variant(path, 'string')})"
    if typ == "timestamp":
        text = _variant(path, "string")
        return f'coalesce(try_to_timestamp({text}, "{JIRA_TS}"), try_to_timestamp({text}))'
    return _variant(path, typ)


def pluck_sql(path: str, key_path: str, element_type: str) -> str:
    """`$[*].id` over an array of objects, e.g. the sprint field.

    `key_path` is whatever the wildcard left behind - `.id`, `.child.value`,
    `[0].text` - so the same builder serves `$[*].id` and `$.a.b[*].c.d`.

    NULL in, NULL out - `transform` over a NULL array is NULL, which keeps "the
    field is not set" distinct from "the field is set to an empty list". Elements
    that lack the key are dropped rather than becoming NULL holes in the array.
    """
    array = _variant(path, "array<variant>")
    element = f"try_variant_get(x, '${key_path}', '{element_type}')"
    return f"filter(transform({array}, x -> {element}), v -> v IS NOT NULL)"


#: An empty `array<string>`, spelled so its type is not inferred from context:
#: it is what a node with no children contributes, and `concat` needs both sides
#: to agree on an element type.
_NO_WORDS = "CAST(array() AS ARRAY<STRING>)"


def adf_text_sql(path: str, depth: int = ADF_MAX_DEPTH) -> str:
    """The prose inside an Atlassian Document Format value, as one string.

    ADF is a tree - `doc` holds paragraphs and lists and tables, and the words
    are in leaves somewhere below - so `::string` on one of these gives you JSON
    rather than prose, and `$.content[0].content[0].text` gives you the first
    fragment of the first paragraph and silently drops the rest. Any formatting
    at all splits a sentence into several text nodes: one bolded word in the
    middle of a line makes three.

    So this walks the tree instead, and joins every leaf in document order. SQL
    has no recursion, so the walk is unrolled to `depth` levels at build time
    (`ADF_MAX_DEPTH`); text below that is not collected.

    Fragments are trimmed and empties dropped before the join, because ADF
    carries no significant whitespace between nodes - without it, that bolded
    word shows up surrounded by double spaces. An empty document yields NULL
    rather than `''`, so it reads like every other unset field in the layer.
    """
    words = _adf_words(f"try_variant_get(payload, '{path}')", depth)
    trimmed = f"filter(transform({words}, w -> trim(w)), w -> w <> '')"
    return f"nullif(concat_ws(' ', {trimmed}), '')"


def _adf_words(node: str, depth: int, level: int = 0) -> str:
    """One level of the walk: this node's own words, then its children's.

    `concat` rather than a branch, because "does this node have text" and "does
    it have children" are independent questions and a node answering neither -
    a horizontal rule, an image - has to contribute an empty list rather than a
    NULL. `coalesce` on the descent is the same argument one level up: `flatten`
    over an array holding a single NULL is NULL, so one childless node would
    otherwise erase every word beside it.

    `attrs.text` is read alongside `text` because the inline nodes that are not
    text nodes still render as words - a mention is `@Fred`, an emoji `:warning:`,
    a status lozenge `In Progress` - and losing them silently mid-sentence is
    exactly the kind of quiet wrongness the rest of this layer avoids.
    """
    text = (
        f"coalesce(try_variant_get({node}, '$.text', 'string'), "
        f"try_variant_get({node}, '$.attrs.text', 'string'))"
    )
    words = f"array_compact(array({text}))"
    if depth <= 0:
        return words
    child = f"n{level}"
    children = f"try_variant_get({node}, '$.content', 'array<variant>')"
    below = _adf_words(child, depth - 1, level + 1)
    descend = f"coalesce(flatten(transform({children}, {child} -> {below})), {_NO_WORDS})"
    return f"concat({words}, {descend})"


# ---------------------------------------------------------------------------
# From resolution to column definitions
# ---------------------------------------------------------------------------


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _in_list(values: list[str] | tuple[str, ...]) -> str:
    return ", ".join(_sql_literal(v) for v in values)


def _when(projects: tuple[str, ...] | None, window: Window, then: str) -> str:
    """One `WHEN` of a canonical column's `CASE`, over project and observation time.

    Both tests are optional and both are literals, so a branch narrows on
    whichever of the two the rule actually scoped. Nothing here reads
    `current_timestamp()`: a window is a fixed instant baked into the expression
    at graph-build time, which is what keeps the column definition stable between
    pipeline updates - a definition that changed with the wall clock would look
    to Lakeflow like an edited graph on every run.
    """
    tests = []
    if projects:
        tests.append(f"project_key IN ({_in_list(projects)})")
    predicate = window_sql(window)
    if predicate:
        tests.append(predicate)
    return f"WHEN {' AND '.join(tests)} THEN {then}"


def column_sql(resolution: Resolution, field: CanonicalField) -> str:
    """The single expression that resolves one canonical column, everywhere and always.

    Project scoping is a `CASE` on `project_key` rather than a join, because the
    branches are known when the graph is built - the file names the projects, and
    `*` is the `ELSE`. That keeps the standardisation a projection: no shuffle, no
    dependency on the project dimension, and the same expression works over the
    current issue snapshot and over historical payloads in the SCD2 build.

    A rule's window is tested in the same `CASE`, against `_extracted_at`, and for
    the same reason: it is a literal at build time, so scoping a rule *in time*
    costs a comparison and buys the one thing this layer cannot otherwise do -
    re-read a payload landed before a Jira field migration and resolve it the way
    it resolved then. Without it, simplifying the file after the migration
    silently rewrites history on the next full refresh: the old field is no longer
    read, every pre-migration payload standardises to NULL, and because the digest
    is built from these columns the SCD2 **row set** changes and not just a column.

    Branch order is precedence order - named rules, then shadows, then the `*`
    rules - and within each group the windows are disjoint, so at most one branch
    can match and the `CASE` is a lookup rather than a sequence of overrides.

    A tombstone still standardises to NULL on every branch, which is what
    `apply_as_deletes` needs, and it is worth knowing *why* now that a branch can
    be taken without a project test. It carries no payload, so `project_key` is
    NULL and a project branch is skipped; a purely temporal branch **is** taken,
    since `_extracted_at` is set on a tombstone, but its `THEN` reads the payload
    and yields NULL anyway, and a shadow branch is already a typed NULL. That held
    by accident before and holds by construction now: every `THEN` this builder
    emits is either a read of `payload` or `CAST(NULL AS ...)`.
    """
    branches: list[str] = []

    # Named-project rules first, grouped so N projects sharing an expression *and*
    # a window produce one branch rather than N.
    per_claim: dict[tuple[str, Window], list[str]] = defaultdict(list)
    for project in sorted(resolution.by_project):
        for source in resolution.project_sources(field.name, project):
            per_claim[(source.sql, source.window)].append(project)
    for (sql, window), projects in sorted(per_claim.items(), key=lambda kv: (kv[1], kv[0][1])):
        branches.append(_when(tuple(projects), window, sql))

    # Then the projects where another canonical field took the field id, grouped
    # the same way: one branch per window, however many projects share it.
    per_shadow: dict[Window, list[str]] = defaultdict(list)
    for project, shadows in sorted(resolution.shadowed.get(field.name, {}).items()):
        for shadow in shadows:
            per_shadow[shadow.window].append(project)
    for window, projects in sorted(per_shadow.items(), key=lambda kv: (sorted(kv[1]), kv[0])):
        branches.append(_when(tuple(sorted(projects)), window, f"CAST(NULL AS {field.spark_type})"))

    # Finally the `*` rules. At most one of them can be unbounded - an unbounded
    # window overlaps every other, so a second would have been dropped as a
    # duplicate - and that one is the `ELSE`. When every `*` rule is bounded the
    # `ELSE` is a typed NULL, which is also what a payload with no `_extracted_at`
    # at all lands on: outside every window is genuinely "no rule said".
    default = f"CAST(NULL AS {field.spark_type})"
    for source in resolution.site_sources(field.name):
        if source.window.is_bounded:
            branches.append(_when(None, source.window, source.sql))
        else:
            default = source.sql

    if not branches:
        return default
    return "CASE " + " ".join(branches) + f" ELSE {default} END"


def _floor_then(window: Window) -> str:
    """The `THEN` of one branch of a column's floor `CASE`.

    `instant_sql(window.start)` where the rule actually names a start, and a typed
    NULL where it does not - which is the whole subtlety, because
    `Window.is_bounded` is true when *either* bound is set. A rule written with
    only `effective_until` is a branch like any other and its `.start` is
    `MIN_INSTANT`, the year-1 sentinel. Rendered literally that is not a crash and
    not a NULL: it is a non-NULL year-1 constant, which survives a `greatest(...)`
    whenever it is the only non-NULL input and dates every pre-cutover payload to
    0001-01-01. `window_sql` guards the same sentinel the same way, at the top of
    this module.
    """
    if window.start == MIN_INSTANT:
        return "CAST(NULL AS TIMESTAMP)"
    return instant_sql(window.start)


def column_effective_from_sql(resolution: Resolution, field: CanonicalField) -> str:
    """When the rule that supplies this column *started* applying, per row.

    A branch-for-branch mirror of `column_sql`: same three loops, same grouping,
    same order, same predicates - only the `THEN` differs. That is not tidiness,
    it is the correctness condition. The two `CASE`s have to select the same
    branch for every row, or a payload is dated from a window that did not supply
    its value.

    Which is also why no branch is ever *omitted*, however uninteresting its
    floor. Drop the branch a row would have matched and the row does not stop
    matching - it falls through to a later branch whose predicate it also
    satisfies, and takes that rule's start instead. A named-project rule open at
    the start, sitting in front of a `*` rule with an `effective_from`, is exactly
    that shape. So every branch is emitted and the ones with nothing to say say
    `NULL`, which `greatest` skips.

    The value is a floor rather than a date in its own right: a version opened
    because a *rule* changed did not begin when Jira last touched the issue - the
    issue was not touched - it began at the cutover. See `SilverConfig.floor_sql`,
    which is where this is combined with the payload's own business time and
    where it is kept away from tombstones.
    """
    branches: list[str] = []

    per_claim: dict[tuple[str, Window], list[str]] = defaultdict(list)
    for project in sorted(resolution.by_project):
        for source in resolution.project_sources(field.name, project):
            per_claim[(source.sql, source.window)].append(project)
    for (_sql, window), projects in sorted(
        per_claim.items(), key=lambda kv: (kv[1], kv[0][1])
    ):
        branches.append(_when(tuple(projects), window, _floor_then(window)))

    per_shadow: dict[Window, list[str]] = defaultdict(list)
    for project, shadows in sorted(resolution.shadowed.get(field.name, {}).items()):
        for shadow in shadows:
            per_shadow[shadow.window].append(project)
    for window, projects in sorted(per_shadow.items(), key=lambda kv: (sorted(kv[1]), kv[0])):
        branches.append(_when(tuple(sorted(projects)), window, _floor_then(window)))

    # The unbounded `*` rule is the `ELSE` in `column_sql` and has no start, so the
    # `ELSE` here is NULL either way - both for it and for "no rule said".
    for source in resolution.site_sources(field.name):
        if source.window.is_bounded:
            branches.append(_when(None, source.window, _floor_then(source.window)))

    if not branches:
        return "CAST(NULL AS TIMESTAMP)"
    return "CASE " + " ".join(branches) + " ELSE CAST(NULL AS TIMESTAMP) END"


#: `spark.createDataFrame` takes these as-is. Three frames rather than the two
#: there used to be, because a window splits what was one answer per (field,
#: project) into a *timeline* - consecutive, non-overlapping stretches covering
#: all of time - and the field's own name, type and description do not repeat per
#: stretch. So: one catalogue frame at field grain, and two window frames.
#:
#: A mapping with no `effective_*` bound anywhere emits exactly one window per
#: scope, and the timeline grain collapses back to the old one.
MappingRow = tuple[Any, ...]

#: The Spark schemas, beside the builders that fill them so a column added to one
#: cannot be forgotten in the other. Same argument as `schema.PROBLEM_SCHEMA`: a
#: schema string is not Spark, and this module stays importable without it.
FIELD_SCHEMA = "canonical_name string, canonical_type string, description string"

#: What a canonical column reads over one stretch of observation time, and why.
#: Shared by both window frames; the project one prefixes `project_key`.
_WINDOW_COLUMNS = (
    "canonical_name string, field_id string, extract string, sql_expression string, "
    "effective_from timestamp, effective_until timestamp, "
    "resolution string, shadowed_by string"
)
SITE_SCHEMA = _WINDOW_COLUMNS
PROJECT_SCHEMA = _WINDOW_COLUMNS.replace(
    "canonical_name string,", "canonical_name string, project_key string,", 1
)


def _window_row(resolved: ResolvedWindow) -> tuple[Any, ...]:
    """One stretch: what is read, when, and why. `None` where nothing resolves.

    The window comes back out with its open ends as NULL rather than as year 1
    and year 9999 - "this rule has always applied" is what a reader of the table
    is asking, and a sentinel date makes them work it out.
    """
    source = resolved.source
    return (
        source.field_id if source else None,
        source.extract if source else None,
        source.sql if source else None,
        resolved.window.from_or_none,
        resolved.window.until_or_none,
        resolved.resolution,
        resolved.shadowed_by,
    )


def mapping_field_rows(resolution: Resolution) -> list[MappingRow]:
    """One row per canonical field: the name, the type and what it means.

    Everything about a canonical column that does not change with the project or
    with the calendar, so it is stated once and joined on rather than repeated
    across every window of every project.
    """
    return [
        (field.name, field.type, field.description) for field in resolution.field_map.fields
    ]


def mapping_site_rows(resolution: Resolution) -> list[MappingRow]:
    """The `*` timeline of each canonical field.

    The answer for every project the file does *not* name - which is what the
    mapping table cross-joins it against. Named projects get
    `mapping_project_rows` instead, which already carries their whole answer
    including the stretches where they fall back to these same `*` rules.
    """
    rows: list[MappingRow] = []
    for field in resolution.field_map.fields:
        for resolved in resolution.timeline(field.name, None):
            rows.append((field.name, *_window_row(resolved)))
    return rows


def mapping_project_rows(resolution: Resolution) -> list[MappingRow]:
    """The complete timeline of every canonical field in every project the file names.

    Every window, not only the overridden ones: a project that overrides
    `story_points` until a cutover and falls back to the `*` rule afterwards has
    both stretches here, labelled `project` and `site`, because "which field backs
    this column in IOS" stopped having one answer the moment a window appeared.
    A `shadowed` window carries no field id - that is the point, the column is
    NULL then - and names the canonical field that took it instead.
    """
    rows: list[MappingRow] = []
    for project in resolution.named_projects:
        for field in resolution.field_map.fields:
            for resolved in resolution.timeline(field.name, project):
                rows.append((field.name, project, *_window_row(resolved)))
    return rows


__all__ = [
    "ADF_MAX_DEPTH",
    "ALWAYS",
    "BOUND_KEYS",
    "FIELD_SCHEMA",
    "KNOWN_ENVIRONMENTS",
    "MAX_INSTANT",
    "MIN_INSTANT",
    "OBSERVED_AT",
    "column_effective_from_sql",
    "PROJECT_SCHEMA",
    "SCD2_TABLE",
    "SEVERITY_ERROR",
    "SEVERITY_INFO",
    "SEVERITY_WARNING",
    "SITE_SCHEMA",
    "SOURCE_KEYS",
    "CanonicalField",
    "FieldMap",
    "MappingProblem",
    "Resolution",
    "ResolvedSource",
    "ResolvedWindow",
    "Shadow",
    "Source",
    "Window",
    "adf_text_sql",
    "column_sql",
    "element_type",
    "expression_for",
    "instant_sql",
    "is_supported_type",
    "load_field_map",
    "mapping_field_rows",
    "mapping_project_rows",
    "mapping_site_rows",
    "parse_instant",
    "parse_path",
    "pluck_sql",
    "read_sql",
    "resolve",
    "resolve_field_map_path",
    "subtract_all",
    "window_sql",
]
