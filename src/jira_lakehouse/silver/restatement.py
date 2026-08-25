"""Correcting a value Jira got wrong, in the history as well as in the present:
`restatement/<env>.yml`.

The case
--------
An issue is created with the team name misspelled. Thirty daily extractions land
thirty payloads carrying the typo. Somebody notices, an admin fixes the field in
Jira, and the next run repairs `silver_issue_current` - because that table
publishes the newest payload, and the newest payload is now right.

`silver_issue_scd2` is not repaired, and cannot be. It is a record of *what we
observed*, and what we observed for thirty days was the wrong name. The fix
lands there as one more version: the history still says the issue was on team
`Platfrom` for a month, every point-in-time query over that month still returns
it, and there is a version boundary at the moment of the correction that
describes a Jira edit rather than anything the business did.

Bronze cannot fix it either. Bronze is the archive of what Jira said, and what
Jira said was wrong. Editing it would destroy the only evidence of that.

So the correction is a third thing: a **restatement**. A declared, reviewable
assertion that a standardised column held a different value from the one the
payload carried, scoped to the rows it applies to and - optionally - to a window
of observation time. It is configuration, per environment, exactly like the
custom-field mapping next to it::

    conf/dev.yml          which Jira field backs each canonical column
    restatement/dev.yml   which values we assert were wrong, and what they were

The file
--------
::

    restatement_version: 1
    environment: prd

    restatements:
      - id: rst-1234-team-name
        column: team_name
        reason: "PROJ-1234 was created with team 'Platfrom'. The admin fixed it
          on 2026-08-24; bronze holds 30 days of payloads carrying the typo."
        issues: ["PROJ-1234"]
        match: "Platfrom"
        value: "Platform"
        effective_until: "2026-08-24T00:00:00Z"

Every key but `id`, `column` and `value` is optional, and the optional ones are
**ANDed**: an entry applies to a row when the row is inside every scope the entry
names. Which is what makes one shape cover both of the cases people bring:

* Name `issues` and you have corrected one issue - the case above.
* Omit `issues`, keep `match`, and you have a site-wide value remap: *wherever
  this column read `D-0042`, it should have read `D-4200`*. That is the
  division-code case, and it needs no list of issue keys at all.

`projects` narrows either one further. The two bounds scope the entry in
observation time, the same half-open `[from, until)` interval over
`_extracted_at` that a `sources:` rule takes - and for the same reason, so that
"this was wrong until the admin fixed it" is expressible without also asserting
something about every payload landed since.

How it is applied, and why the SCD2 versions merge
--------------------------------------------------
A restatement is one more pass of `selectExpr` in `schema.SilverConfig
.standardise`, after the system and canonical columns exist and before anything
reads them::

    CASE WHEN payload IS NOT NULL
              AND (issue_id IN ('10234') OR issue_key IN ('PROJ-1234'))
              AND team_name <=> CAST('Platfrom' AS STRING)
         THEN CAST('Platform' AS STRING)
         ELSE team_name END AS team_name

Row-local, so it costs a projection and no shuffle, and it is the *same*
expression over the streaming snapshot and over every historical payload the
SCD2 build replays. Both issue tables standardise through that one method, so
neither can be corrected without the other.

The consequence worth understanding is what it does to `silver_issue_scd2`. The
state digest is computed from the standardised columns, *after* this pass. So on
a full refresh the thirty pre-fix payloads now resolve `team_name` to `Platform`,
their digest equals the digest of the payload that came after the Jira fix, and
`AUTO CDC`'s `track_history_column_list=["state_hash"]` opens no version at the
boundary. The two intervals **merge into one**, keeping the earlier
`valid_from_at`. Nothing here writes to the SCD2 table: the merge is what falls
out of replaying corrected states through a flow that versions on the digest.

A restatement therefore needs a **full refresh of the silver pipeline** to reach
history, exactly like an edit to `conf/<env>.yml`, and for exactly the same
reason - see `..pipelines.silver.10_issue_tables`.

What it does not do
-------------------
**It does not touch `payload`.** The verbatim Jira object is republished
unchanged, so `payload:fields.customfield_11101.value` still reads `Platfrom`
while `team_name` reads `Platform`. That disagreement is deliberate and it is the
audit trail: it is how you prove the correction was ours rather than Jira's, and
it is what lets a restatement be withdrawn by deleting four lines from a file.
Bronze is untouched for the same reason, one layer further down.

**It does not restate `issue_id` or `payload`**, which are refused: `issue_id` is
the key both `AUTO CDC` flows merge on, and `payload` is the evidence. Restating
`issue_key` or `project_key` is allowed but warned about, because the canonical
columns have already resolved against the original `project_key` by the time this
pass runs - the published column moves and which custom field was read does not.

**It does not reach the per-issue children, the dimension views or the audit
log.** Those are projections over bronze that never call `standardise`.

**It is not cross-checked between environments.** `conf/dev.yml`, `uat.yml` and
`prd.yml` are held to the same canonical names by `tests/test_fieldmap.py`,
because a column that appears and disappears with the deploy target is the
failure that design exists to prevent. A restatement is the opposite kind of
fact: *this issue, on this site, was wrong*. Requiring the three files to agree
would be requiring the same typo in three Jira instances.

Nothing here raises. An unusable entry is dropped and reported as a row in
`silver_field_mapping_error` - the same table the mapping reports to, told apart
by its `mapping_path` column - because a restatement that silently does nothing
is the whole failure mode this file has. A missing `restatement/<env>.yml` is not
a problem at all: most environments have none, and that is the healthy state.
"""

from __future__ import annotations

import difflib
import re
from collections.abc import Container, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import yaml

from .fieldmap import (
    ALWAYS,
    BOUND_KEYS,
    MIN_INSTANT,
    OBSERVED_AT,
    SEVERITY_ERROR,
    SEVERITY_INFO,
    SEVERITY_WARNING,
    MappingProblem,
    Window,
    element_type,
    instant_sql,
    parse_instant,
    parse_window,
    window_sql,
)

#: The directory the per-environment files live in, beside `conf/`. Named as a
#: constant because three places have to agree on it: the pipeline configuration
#: (`jira.restatement_path`), the off-platform walk-up below, and the docs.
DIRECTORY = "restatement"

#: The entity name of the table that publishes what this file resolved to, so
#: `silver_name(RESTATEMENT)` composes it the way every other silver dataset is
#: named. Lives here rather than in `schema` for the same reason `SCD2_TABLE`
#: lives in `fieldmap`: the module that owns the concept owns the name.
RESTATEMENT = "restatement"

#: Top-level keys the file understands. Anything else is reported, not ignored -
#: same argument as `fieldmap.SOURCE_KEYS`: a key nobody reads looks exactly like
#: a key that works.
TOP_LEVEL_KEYS = ("restatement_version", "environment", "restatements")

#: Every key one `restatements:` entry understands.
ENTRY_KEYS = (
    "id",
    "column",
    "value",
    "match",
    "issues",
    "projects",
    "reason",
    *BOUND_KEYS,
)

#: The columns this module writes into the predicates it builds. They are system
#: columns of both issue tables, and naming them here - rather than importing
#: them from `schema`, which imports *this* module - keeps the dependency running
#: one way. `fieldmap` spells `payload` into its own SQL for the same reason.
ISSUE_ID = "issue_id"
ISSUE_KEY = "issue_key"
PROJECT_KEY = "project_key"
PAYLOAD = "payload"

#: The two identity columns a restatement may name but probably should not - see
#: the module docstring. Warned about rather than refused, because "this issue
#: was created in the wrong project and we moved it" is a real correction.
IDENTITY_COLUMNS = (ISSUE_KEY, PROJECT_KEY)

#: A restatement id: the handle every error message, every audit conversation and
#: the observability table refer to. Deliberately permissive about punctuation
#: and deliberately not about whitespace, since it is quoted into SQL literals.
_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@:-]*$")

#: How `issues:` tells a numeric issue id from an issue key. Jira ids are digits
#: and Jira keys never are, so the entry takes both spellings in one list and the
#: predicate tests whichever column each one belongs to. Ids are the durable
#: identifier - a key moves when an issue is moved between projects - but nobody
#: knows an issue by its id, so refusing keys would make the file unwritable.
_NUMERIC = re.compile(r"^[0-9]+$")

_TRUE = frozenset({"true", "t", "yes", "y", "1"})
_FALSE = frozenset({"false", "f", "no", "n", "0"})


# ---------------------------------------------------------------------------
# The parsed file
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RestatementEntry:
    """One `restatements:` entry, parsed but not yet checked against the columns.

    `has_value` and `has_match` are separate from `value` and `match` because
    `value: null` and no `value:` key at all are different statements. The first
    asserts the column should have been NULL - a real correction, and the way you
    blank a field somebody filled in by mistake. The second is an entry that
    forgot to say what it asserts, and is dropped.
    """

    id: str
    column: str
    value: Any = None
    has_value: bool = False
    match: Any = None
    has_match: bool = False
    #: The `issues:` list, split by shape. A key-scoped and an id-scoped entry
    #: can name the same issue; the predicate ORs the two tests, so an entry may
    #: use either spelling or both.
    issue_keys: tuple[str, ...] = ()
    issue_ids: tuple[str, ...] = ()
    projects: tuple[str, ...] = ()
    window: Window = ALWAYS
    reason: str = ""
    ordinal: int = 0

    @property
    def scopes_issues(self) -> bool:
        return bool(self.issue_keys or self.issue_ids)

    @property
    def issue_tokens(self) -> frozenset[str]:
        """The `issues:` list as written, for the overlap check below."""
        return frozenset(self.issue_keys) | frozenset(self.issue_ids)

    @property
    def is_unscoped(self) -> bool:
        """Does this entry assert a value over the whole site, for all time?

        The one shape that is almost always a mistake, and the one this file can
        do the most damage with - it overwrites a column on every issue, forever,
        including issues that land years from now.
        """
        return not (
            self.scopes_issues or self.projects or self.has_match or self.window.is_bounded
        )


@dataclass(frozen=True)
class Restatement:
    """A parsed `restatement/<env>.yml`, or the empty one when there is no file."""

    environment: str
    version: int
    #: The file this came from, or `None` when no file was found. Stamped onto
    #: every problem row so one error table can carry two files' worth.
    path: str | None = None
    entries: tuple[RestatementEntry, ...] = ()
    problems: tuple[MappingProblem, ...] = ()

    @property
    def is_empty(self) -> bool:
        return not self.entries


def empty(environment: str, problems: tuple[MappingProblem, ...] = ()) -> Restatement:
    """What every environment without a `restatement/<env>.yml` gets.

    A real object rather than `None`, so `SilverConfig` and the observability
    table have the same shape whether or not the file exists - and so the column
    set of the issue tables does not move when somebody adds one.
    """
    return Restatement(environment=environment, version=0, problems=problems)


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------


def _walk_up(module_file: str, environment: str) -> list[Path]:
    """`restatement/<env>.yml` in the nearest ancestor holding a `restatement/`.

    The same search `fieldmap._walk_up_to_conf` does, for the same reason: a
    hard-coded number of `parents` is one directory move away from resolving to
    nothing, and the pipeline sources sit four levels below the repository root
    while the tests import from a fifth.
    """
    for parent in Path(module_file).resolve().parents:
        if (parent / DIRECTORY).is_dir():
            return [
                parent / DIRECTORY / f"{environment}.yml",
                parent / DIRECTORY / f"{environment}.yaml",
            ]
    return []


def candidate_paths(
    configured: str | None, environment: str, module_file: str | None = None
) -> list[Path]:
    """Everywhere `restatement/<env>.yml` might be, in the order they are tried.

    Returned rather than resolved so the caller can say what it looked for when
    it found nothing - which is the healthy case here, and the one question an
    operator asks when a restatement they wrote is not being applied.
    """
    candidates: list[Path] = []
    if configured:
        given = Path(configured)
        candidates += [given] if given.suffix in (".yml", ".yaml") else []
        candidates += [given / f"{environment}.yml", given / f"{environment}.yaml"]
    if module_file:
        candidates += _walk_up(module_file, environment)
    return candidates


def resolve_restatement_path(
    configured: str | None, environment: str, module_file: str | None = None
) -> Path | None:
    """The file, or `None` when this environment has no restatements.

    Deliberately **not** `fieldmap.resolve_field_map_path`, which raises. A
    missing mapping means silver has no columns and there is nothing to run; a
    missing restatement file means nothing has been corrected, which is what most
    deployments look like most of the time.
    """
    for candidate in candidate_paths(configured, environment, module_file):
        if candidate.is_file():
            return candidate
    return None


def load(path: str | Path | None, environment: str, *, tried: list[Path] | None = None) -> Restatement:
    """Parse and validate one `restatement/<env>.yml`.

    Raises only when the file exists and cannot be read or parsed at all - at
    which point silence would mean applying no corrections while looking
    healthy, which is the failure this file exists to avoid. Everything else is a
    `MappingProblem`: an entry that cannot be used is dropped, the rest still
    apply, and the error table names the one that broke.
    """
    if path is None:
        return empty(
            environment,
            (
                MappingProblem(
                    SEVERITY_INFO,
                    "no_restatement_file",
                    f"no {DIRECTORY}/{environment}.yml, so no value is being restated. "
                    "That is the healthy state for an environment nothing has been "
                    "corrected in. Looked in, in order: "
                    + (", ".join(str(c) for c in (tried or [])) or "nothing")
                    + f". Set `jira.restatement_path` to the directory holding the "
                    f"{DIRECTORY} files if that list is not where you put it.",
                ),
            ),
        )

    path = Path(path)
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise FileNotFoundError(f"cannot read the restatement file {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise ValueError(f"{path} is not valid YAML: {exc}") from exc

    if raw is None:
        # An empty file is a legal way to say "nothing is restated here", and is
        # what an operator is left with after withdrawing the last correction.
        return empty(environment)
    if not isinstance(raw, dict):
        raise ValueError(f"{path} must be a YAML mapping, got {type(raw).__name__}")

    problems: list[MappingProblem] = []
    source = str(path)
    env = str(raw.get("environment") or environment or "unknown")
    if environment and raw.get("environment") and str(raw["environment"]) != environment:
        problems.append(
            MappingProblem(
                SEVERITY_ERROR,
                "environment_mismatch",
                f"{path.name} declares environment {raw['environment']!r} but the "
                f"pipeline is configured for {environment!r}. A restatement names "
                "issues on one Jira site; applied to another it corrects whatever "
                "issue happens to hold that key there.",
                source_path=source,
            )
        )
        env = environment

    version = raw.get("restatement_version")
    if not isinstance(version, int):
        problems.append(
            MappingProblem(
                SEVERITY_WARNING,
                "missing_restatement_version",
                "`restatement_version` is absent or not an integer. It is what tells "
                "you which revision of the corrections produced a given silver table.",
                source_path=source,
            )
        )
        version = 0

    for unknown in sorted(set(raw) - set(TOP_LEVEL_KEYS)):
        problems.append(
            MappingProblem(
                SEVERITY_INFO,
                "unknown_setting",
                f"top-level key {unknown!r} is not understood and was ignored.",
                source_path=source,
            )
        )

    entries, entry_problems = _parse_entries(raw.get("restatements"), source)
    problems.extend(entry_problems)

    return Restatement(
        environment=env,
        version=version,
        path=source,
        entries=entries,
        problems=tuple(problems),
    )


def _parse_entries(
    raw: Any, source: str
) -> tuple[tuple[RestatementEntry, ...], list[MappingProblem]]:
    problems: list[MappingProblem] = []
    if raw is None or (isinstance(raw, list) and not raw):
        return (), problems
    if not isinstance(raw, list):
        return (), [
            MappingProblem(
                SEVERITY_ERROR,
                "malformed_restatements",
                f"`restatements` is a {type(raw).__name__}, not a list, so nothing in "
                "this file is applied. It takes a list of entries, each naming an "
                "`id`, a `column` and a `value`.",
                source_path=source,
            )
        ]

    entries: list[RestatementEntry] = []
    seen: set[str] = set()
    for ordinal, entry in enumerate(raw):
        parsed, entry_problems = _parse_entry(entry, ordinal, source, seen)
        problems.extend(entry_problems)
        if parsed is not None:
            seen.add(parsed.id)
            entries.append(parsed)
    return tuple(entries), problems


def _parse_entry(
    entry: Any, ordinal: int, source: str, seen: set[str]
) -> tuple[RestatementEntry | None, list[MappingProblem]]:
    """One entry. `None` when it cannot be used at all, with a row saying why."""
    problems: list[MappingProblem] = []
    where = f"restatement {ordinal}"

    if not isinstance(entry, dict):
        return None, [
            MappingProblem(
                SEVERITY_ERROR,
                "malformed_restatement",
                f"{where} is a {type(entry).__name__}, not a mapping, and is dropped.",
                source_path=source,
            )
        ]

    identifier = str(entry.get("id") or "").strip()
    if not identifier or not _ID.match(identifier):
        return None, [
            MappingProblem(
                SEVERITY_ERROR,
                "invalid_restatement_id",
                f"{where} has id {entry.get('id')!r}, which is missing or not a plain "
                "identifier, and is dropped. The id is how this correction is referred "
                "to in silver_restatement, in the error table and in the conversation "
                "six months from now about why a value differs from Jira, so it has to "
                "be nameable: letters, digits, and `.`, `_`, `-`, `:`, `@`.",
                source_path=source,
            )
        ]
    where = f"restatement {identifier!r}"

    if identifier in seen:
        return None, [
            MappingProblem(
                SEVERITY_ERROR,
                "duplicate_restatement_id",
                f"{where} is declared twice; the second is dropped. Two corrections "
                "sharing an id cannot be told apart in silver_restatement or in an "
                "error row, which is the only place either of them is visible.",
                source_path=source,
            )
        ]

    for unknown in sorted(set(entry) - set(ENTRY_KEYS)):
        suggestion = difflib.get_close_matches(unknown, ENTRY_KEYS, n=1, cutoff=0.6)
        problems.append(
            MappingProblem(
                SEVERITY_WARNING,
                "unknown_restatement_key",
                f"{where} has key {unknown!r}, which is not understood and was ignored"
                + (f" - did you mean {suggestion[0]!r}?" if suggestion else "")
                + ". An ignored `match` asserts the value unconditionally and an "
                "ignored `effective_until` never stops asserting it, and neither looks "
                "any different from a correct file.",
                source_path=source,
            )
        )

    column = str(entry.get("column") or "").strip()
    if not column:
        return None, [
            *problems,
            MappingProblem(
                SEVERITY_ERROR,
                "missing_restated_column",
                f"{where} names no `column`, so there is nothing to correct, and it is "
                "dropped.",
                source_path=source,
            ),
        ]

    if "value" not in entry:
        return None, [
            *problems,
            MappingProblem(
                SEVERITY_ERROR,
                "missing_restated_value",
                f"{where} has no `value`, so it does not say what {column} should have "
                "been, and is dropped. Write `value: null` if the correction is that "
                "the column should have been empty - that is a different statement "
                "from leaving the key out.",
                source_path=source,
            ),
        ]

    issue_keys, issue_ids, issue_problems = _parse_issues(entry.get("issues"), where, source)
    problems.extend(issue_problems)
    projects, project_problems = _parse_projects(entry.get("projects"), where, source)
    problems.extend(project_problems)

    window, window_problems = parse_window(
        where,
        entry,
        f"{column} is never restated and the correction is dead",
    )
    for problem in window_problems:
        problems.append(
            MappingProblem(
                problem.severity,
                problem.check,
                problem.message,
                canonical_name=column,
                source_path=source,
            )
        )
    if any(p.check == "empty_effective_window" for p in window_problems):
        return None, problems

    reason = str(entry.get("reason") or "").strip()
    if not reason:
        problems.append(
            MappingProblem(
                SEVERITY_WARNING,
                "missing_restatement_reason",
                f"{where} has no `reason`. It is applied anyway, but a correction is "
                "the one thing in silver that a query cannot be traced back to Jira "
                "for - the payload still holds the old value on purpose - so the "
                "sentence saying why is the whole record of it.",
                canonical_name=column,
                source_path=source,
            )
        )

    return (
        RestatementEntry(
            id=identifier,
            column=column,
            value=entry.get("value"),
            has_value=True,
            match=entry.get("match"),
            has_match="match" in entry,
            issue_keys=issue_keys,
            issue_ids=issue_ids,
            projects=projects,
            window=window,
            reason=reason,
            ordinal=ordinal,
        ),
        problems,
    )


def _parse_issues(
    raw: Any, where: str, source: str
) -> tuple[tuple[str, ...], tuple[str, ...], list[MappingProblem]]:
    """`issues:` split into keys and numeric ids, both accepted in one list."""
    if raw is None:
        return (), (), []
    if isinstance(raw, (str, int)):
        raw = [raw]
    if not isinstance(raw, list):
        return (), (), [
            MappingProblem(
                SEVERITY_ERROR,
                "malformed_restatement_scope",
                f"{where} has `issues` as a {type(raw).__name__}, not a list; the scope "
                "is ignored, which widens the correction to every issue it otherwise "
                "matches.",
                source_path=source,
            )
        ]

    keys: list[str] = []
    ids: list[str] = []
    problems: list[MappingProblem] = []
    for item in raw:
        text = str(item).strip()
        if not text:
            continue
        if "'" in text or '"' in text:
            problems.append(
                MappingProblem(
                    SEVERITY_ERROR,
                    "malformed_restatement_scope",
                    f"{where} names issue {text!r}, which carries a quote and is "
                    "dropped from the scope. An issue key is letters, digits and a "
                    "hyphen; an id is digits.",
                    source_path=source,
                )
            )
            continue
        (ids if _NUMERIC.match(text) else keys).append(text)
    return tuple(dict.fromkeys(keys)), tuple(dict.fromkeys(ids)), problems


def _parse_projects(
    raw: Any, where: str, source: str
) -> tuple[tuple[str, ...], list[MappingProblem]]:
    if raw is None:
        return (), []
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, list):
        return (), [
            MappingProblem(
                SEVERITY_ERROR,
                "malformed_restatement_scope",
                f"{where} has `projects` as a {type(raw).__name__}, not a list; the "
                "scope is ignored, which widens the correction to every project.",
                source_path=source,
            )
        ]
    keys = [str(item).strip() for item in raw if str(item).strip()]
    # `"*"` is how a `sources:` rule spells "every project", so somebody will
    # write it here. It means the same thing as leaving the key out, and saying
    # so is cheaper than letting it match a project literally called `*`.
    keys = [key for key in keys if key != "*"]
    return tuple(dict.fromkeys(keys)), []


# ---------------------------------------------------------------------------
# Literals: a YAML value as SQL of the column's own type
# ---------------------------------------------------------------------------


def literal_sql(value: Any, declared: str) -> str | None:
    """One YAML value as a typed SQL literal, or `None` if it is not one.

    Typed, and typed *from the column* rather than from the YAML. A `CASE` whose
    branches disagree about type is resolved by Spark's own coercion, which would
    make `value: 8` on a `string` column depend on rules nobody deploying a
    mapping file has read - and could widen the published column's type, which is
    the contract every query downstream is written against.

    `None` in, typed NULL out: restating a column to NULL is a correction like
    any other, and the way you empty a field somebody filled in by mistake.
    """
    upper = declared.upper()
    if value is None:
        return f"CAST(NULL AS {upper})"

    element = element_type(declared)
    if element is not None:
        if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
            return None
        parts = [_scalar_sql(item, element) for item in value]
        if any(part is None for part in parts):
            return None
        return f"CAST(array({', '.join(parts)}) AS {upper})"

    return _scalar_sql(value, declared)


def _scalar_sql(value: Any, declared: str) -> str | None:
    """One scalar. Deliberately strict: a value that has to be guessed at is refused.

    The spellings accepted are the ones YAML resolves on its own - `2026-08-20`
    arrives as a `date`, `8` as an `int`, `true` as a `bool` - plus the quoted
    string form of each, because whether a value is quoted in YAML is not a
    decision anybody makes on purpose.
    """
    if value is None:
        return f"CAST(NULL AS {declared.upper()})"
    if isinstance(value, (list, tuple, dict)):
        return None

    if declared == "string":
        if isinstance(value, bool) or not isinstance(value, (str, int, float)):
            return None
        return f"CAST({_quote(str(value))} AS STRING)"

    if declared == "boolean":
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        text = str(value).strip().lower()
        if text in _TRUE:
            return "TRUE"
        if text in _FALSE:
            return "FALSE"
        return None

    if declared in ("bigint", "int"):
        number = _as_int(value)
        return None if number is None else f"CAST({number} AS {declared.upper()})"

    if declared == "double":
        number = _as_float(value)
        return None if number is None else f"CAST({number!r} AS DOUBLE)"

    if declared == "date":
        moment = _as_date(value)
        return None if moment is None else f"CAST('{moment.isoformat()}' AS DATE)"

    if declared == "timestamp":
        # `parse_instant` already reads all three spellings YAML can hand over -
        # a quoted instant, an unquoted one, and a bare date as midnight UTC -
        # and is the same function `effective_from` goes through, so a literal
        # and a window bound cannot disagree about what a date means.
        moment = parse_instant(value)
        return None if moment is None else instant_sql(moment)

    return None


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def _as_float(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        return None


def _as_date(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    moment = parse_instant(value)
    return None if moment is None else moment.date()


def _quote(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "''") + "'"


def _in_list(values: tuple[str, ...]) -> str:
    return ", ".join(_quote(value) for value in values)


# ---------------------------------------------------------------------------
# Resolution: which entries survive, and the SQL they become
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ResolvedEntry:
    """One usable entry, with the three pieces of SQL it turns into.

    `scope_sql` and `guard_sql` are kept apart because only one of them survives
    the correction. Once a restatement has been applied the column no longer
    holds the value `match` names, so anything asking "what did this touch"
    afterwards - `silver_restatement`, and the empty-scope check that reads it -
    can only ask about the scope.
    """

    entry: RestatementEntry
    column_type: str
    #: Which rows the entry can reach as the payloads stream past: the tombstone
    #: test, the issue and project scopes, and the window. Never the value guard.
    scope_sql: str
    #: The same, minus the window - *which issues is this about*.
    #:
    #: The half that survives the correction, and so the only one that may be
    #: asked of `silver_issue_scd2`. A state row carries the audit tail of the
    #: newest payload that produced it, because an untracked change updates the
    #: open row in place - so on an interval a correction merged, `_extracted_at`
    #: is from *after* the window that produced the merge. Counting the history
    #: through `scope_sql` would therefore return zero for exactly the entries
    #: that worked best, which is the reading the count exists to give.
    identity_sql: str
    #: The value guard, or `""` when the entry has no `match`.
    guard_sql: str
    #: `scope_sql AND guard_sql` - the `WHEN` of the column's `CASE`.
    predicate_sql: str
    value_sql: str
    is_tracked: bool

    @property
    def asserts_sql(self) -> str:
        """"the column now holds what this entry asserts", as a predicate.

        The only question about a correction that can still be asked *after* it
        has been applied, and so the one `silver_restatement` counts on. Built
        here rather than at the call site because it has to compare the way the
        guard compares - an array sorted on both sides, since Jira returns a
        multi-select in whatever order it likes - and a count that quietly
        disagreed with the guard about that would report a complete correction as
        a partial one.
        """
        return _equals_sql(self.entry.column, self.value_sql, self.column_type)


@dataclass(frozen=True)
class Resolution:
    """Everything the pipeline needs from `restatement/<env>.yml`."""

    restatement: Restatement
    entries: tuple[ResolvedEntry, ...] = ()
    #: `column -> the expression that replaces it`. Only the restated columns are
    #: here; `standardise` passes every other column through by name.
    columns: tuple[tuple[str, str], ...] = ()
    problems: tuple[MappingProblem, ...] = ()

    @property
    def is_empty(self) -> bool:
        return not self.entries

    @property
    def version(self) -> int:
        """`restatement_version` from the file, or 0 when there is no file."""
        return self.restatement.version

    @property
    def path(self) -> str | None:
        """The file, or `None` when this environment has no corrections."""
        return self.restatement.path

    @property
    def restated_columns(self) -> tuple[str, ...]:
        return tuple(column for column, _sql in self.columns)

    def effective_from_sql(self, columns: tuple[str, ...]) -> tuple[str, ...]:
        """One expression per bounded entry correcting one of `columns`.

        A correction with an `effective_from` moves a value partway through the
        observed history, exactly as a bounded mapping rule does, so it can open a
        version on a payload that merely re-observes an unedited issue. That
        version began at the correction's start, not at the issue's last edit.

        Only bounded entries, and only ones with a real start - an entry with no
        window at all is the ordinary shape, and it carries no deploy instant
        anywhere in the file, so there is nothing to date it from. That entry
        needs nothing: applying uniformly to every payload, it moves no boundary
        and *merges* versions rather than opening one.

        `scope_sql`, not `guard_sql`: the floor is about which rows the entry
        reaches, not about whether the value it names is the one it found. A
        payload the correction did not change is a payload whose digest the
        correction did not move.
        """
        wanted = set(columns)
        out: list[str] = []
        for resolved in self.entries:
            if resolved.entry.column not in wanted:
                continue
            if resolved.entry.window.start == MIN_INSTANT:
                continue
            out.append(
                f"CASE WHEN {resolved.scope_sql} "
                f"THEN {instant_sql(resolved.entry.window.start)} "
                f"ELSE CAST(NULL AS TIMESTAMP) END"
            )
        return tuple(out)

    @property
    def reads_observed_at(self) -> bool:
        """Does any surviving entry test `_extracted_at`?

        The same question `SilverConfig.time_scoped_names` answers for the
        mapping, and it has the same consequence: a payload that arrives without
        `_extracted_at` makes every window predicate NULL, so a bounded entry
        silently does not apply to it.
        """
        return any(resolved.entry.window.is_bounded for resolved in self.entries)

    def sql_for(self, column: str) -> str | None:
        for name, sql in self.columns:
            if name == column:
                return sql
        return None


def resolve(
    restatement: Restatement,
    columns: Mapping[str, str],
    reserved: Container[str] = (),
    tracked: Container[str] = (),
) -> Resolution:
    """Check every entry against the columns the issue tables actually have.

    `columns` maps a restatable column to its declared type - the system columns
    and the canonical ones, which is everything `standardise` publishes except
    `payload` and the audit tail. `reserved` is the rest of the occupied
    namespace, so a column that exists but must not be corrected gets a message
    saying which of those two it is rather than "no such column".

    Passed in rather than imported because `schema` imports this module: the
    column set is assembled there, out of `SYSTEM_COLUMNS` and the mapping, and
    this module never needs to know how.
    """
    problems: list[MappingProblem] = list(restatement.problems)
    source = restatement.path
    kept: list[ResolvedEntry] = []

    for entry in restatement.entries:
        resolved, entry_problems = _resolve_entry(entry, columns, reserved, tracked, source)
        problems.extend(entry_problems)
        if resolved is not None:
            kept.append(resolved)

    problems.extend(_report_overlaps(kept, source))

    by_column: dict[str, list[ResolvedEntry]] = {}
    for resolved in kept:
        by_column.setdefault(resolved.entry.column, []).append(resolved)

    return Resolution(
        restatement=restatement,
        entries=tuple(kept),
        columns=tuple(
            (column, _case_sql(column, entries)) for column, entries in by_column.items()
        ),
        problems=tuple(problems),
    )


def _resolve_entry(
    entry: RestatementEntry,
    columns: Mapping[str, str],
    reserved: Container[str],
    tracked: Container[str],
    source: str | None,
) -> tuple[ResolvedEntry | None, list[MappingProblem]]:
    problems: list[MappingProblem] = []
    where = f"restatement {entry.id!r}"

    if entry.column not in columns:
        # Both are errors: either way nothing is corrected. The check name is
        # what separates "you named a column that does not exist" from "you
        # named one this file is not allowed to touch", which want different
        # fixes.
        return None, [
            MappingProblem(
                SEVERITY_ERROR,
                "untouchable_restated_column"
                if entry.column in reserved
                else "unknown_restated_column",
                _no_such_column(where, entry.column, columns, reserved),
                canonical_name=entry.column,
                source_path=source,
            )
        ]

    declared = columns[entry.column]
    value_sql = literal_sql(entry.value, declared)
    if value_sql is None:
        return None, [
            MappingProblem(
                SEVERITY_ERROR,
                "invalid_restated_value",
                f"{where} sets {entry.column} to {entry.value!r}, which is not a "
                f"{declared}, and is dropped. The literal is typed from the column so "
                "the published column keeps its type - a value Spark would have to "
                "coerce is refused rather than guessed at.",
                canonical_name=entry.column,
                source_path=source,
            )
        ]

    guard_sql = ""
    if entry.has_match:
        match_sql = literal_sql(entry.match, declared)
        if match_sql is None:
            return None, [
                MappingProblem(
                    SEVERITY_ERROR,
                    "invalid_restated_value",
                    f"{where} guards on match {entry.match!r}, which is not a "
                    f"{declared}, and is dropped. Without the guard the correction "
                    "would apply unconditionally within its scope, which is not what "
                    "the entry asks for.",
                    canonical_name=entry.column,
                    source_path=source,
                )
            ]
        guard_sql = _equals_sql(entry.column, match_sql, declared)

    if entry.column in IDENTITY_COLUMNS:
        problems.append(
            MappingProblem(
                SEVERITY_WARNING,
                "restated_identity_column",
                f"{where} restates {entry.column}, which the canonical columns have "
                "already been resolved against by the time the correction is applied. "
                f"So the published {entry.column} moves and which custom field backed "
                "each canonical column does not - a project-scoped mapping rule still "
                "uses the value the payload carried. It is applied as asked; check "
                "silver_field_mapping if any canonical column is scoped to a project.",
                canonical_name=entry.column,
                source_path=source,
            )
        )

    is_tracked = entry.column in tracked
    if not is_tracked:
        problems.append(
            MappingProblem(
                SEVERITY_INFO,
                "untracked_restated_column",
                f"{where} restates {entry.column}, which is not in "
                "`issue_scd2.tracked_columns`. The value is corrected on both issue "
                "tables, but the state digest does not read it - so no version opens "
                "or closes over the correction, and in particular the two versions "
                "either side of the Jira fix do not merge. Track the column if that "
                "merge is what you are after.",
                canonical_name=entry.column,
                source_path=source,
            )
        )

    if entry.is_unscoped:
        problems.append(
            MappingProblem(
                SEVERITY_WARNING,
                "unscoped_restatement",
                f"{where} names no issues, no projects, no `match` and no window, so "
                f"it overwrites {entry.column} on every issue on this site, for every "
                "payload bronze holds and every payload it will ever hold. That is "
                "almost always wider than intended: add `match` to correct one wrong "
                "value, `issues` to correct one issue, or `effective_until` to stop "
                "correcting once Jira itself was fixed.",
                canonical_name=entry.column,
                source_path=source,
            )
        )

    scope_sql = _scope_sql(entry)
    predicate = scope_sql if not guard_sql else f"{scope_sql} AND {guard_sql}"
    return (
        ResolvedEntry(
            entry=entry,
            column_type=declared,
            scope_sql=scope_sql,
            identity_sql=_identity_sql(entry),
            guard_sql=guard_sql,
            predicate_sql=predicate,
            value_sql=value_sql,
            is_tracked=is_tracked,
        ),
        problems,
    )


def _no_such_column(
    where: str, column: str, columns: Mapping[str, str], reserved: Container[str]
) -> str:
    if column in reserved:
        return (
            f"{where} restates {column!r}, which is a column of the issue tables but "
            "not one that may be corrected, and is dropped. `issue_id` is the key both "
            "AUTO CDC flows merge on, so moving it would move rows between issues; "
            "`payload` is the verbatim record of what Jira sent, which is what makes a "
            "correction provable; the `_`-prefixed columns are the extraction stamps, "
            "and a window is tested against one of them."
        )
    suggestion = difflib.get_close_matches(column, sorted(columns), n=1, cutoff=0.6)
    return (
        f"{where} restates {column!r}, which is not a column of the issue tables, and "
        "is dropped - nothing is corrected"
        + (f". Did you mean {suggestion[0]!r}?" if suggestion else ".")
        + " A canonical column has to be declared in the environment's mapping file "
        "before it can be restated."
    )


def _identity_sql(entry: RestatementEntry) -> str:
    """*Which issues* the entry is about, with no reference to time.

    `payload IS NOT NULL` leads, and it is the tombstone test. A delete lands as a
    row with `_op = 'D'` and no payload at all, so every business column on it is
    NULL - which is exactly what `apply_as_deletes` reads, and what a correction
    must not fill in. It matters most for the shape a correction is most likely
    to take by accident: `match: null` on an unscoped entry would otherwise match
    every tombstone on the site.

    Separate from the window because the two are asked at different times and of
    different tables. This half is the only one that can be asked of the *result*
    - see `ResolvedEntry.identity_sql`.
    """
    tests = [f"{PAYLOAD} IS NOT NULL"]

    identity = []
    if entry.issue_ids:
        identity.append(f"{ISSUE_ID} IN ({_in_list(entry.issue_ids)})")
    if entry.issue_keys:
        identity.append(f"{ISSUE_KEY} IN ({_in_list(entry.issue_keys)})")
    if identity:
        tests.append(identity[0] if len(identity) == 1 else f"({' OR '.join(identity)})")

    if entry.projects:
        tests.append(f"{PROJECT_KEY} IN ({_in_list(entry.projects)})")

    return " AND ".join(tests)


def _scope_sql(entry: RestatementEntry) -> str:
    """Which rows the entry reaches: the issues it is about, while its window is open."""
    predicate = window_sql(entry.window, OBSERVED_AT)
    identity = _identity_sql(entry)
    return f"{identity} AND {predicate}" if predicate else identity


def _equals_sql(column: str, literal: str, declared: str) -> str:
    """The `match` test. Null-safe, and order-insensitive on an array column.

    `<=>` rather than `=` because `match: null` is a legitimate guard - "the
    column was empty and should not have been" is a correction - and `= NULL`
    is NULL, so the branch would never be taken.

    Arrays are sorted on both sides, the same way `SilverConfig.state_hash_sql`
    sorts them: Jira hands back a multi-select in whatever order it likes, and a
    guard that depended on that order would apply to some payloads of an issue
    and not others.
    """
    if element_type(declared) is not None:
        return f"array_sort({column}) <=> array_sort({literal})"
    return f"{column} <=> {literal}"


def _case_sql(column: str, entries: list[ResolvedEntry]) -> str:
    """Every entry on one column, as one `CASE`. File order, first match wins.

    One `CASE` rather than nested expressions, so each guard reads the value as
    the payload standardised it rather than as the previous entry left it. Two
    corrections on one column are then independent statements about the same
    original value, in a fixed order, instead of a chain whose result depends on
    where in the file each one sits.
    """
    branches = " ".join(
        f"WHEN {resolved.predicate_sql} THEN {resolved.value_sql}" for resolved in entries
    )
    return f"CASE {branches} ELSE {column} END"


def _report_overlaps(entries: list[ResolvedEntry], source: str | None) -> list[MappingProblem]:
    """Two corrections on one column that could both claim the same row.

    Only reported, never resolved: the `CASE` takes the first in file order, which
    is deterministic and is the answer somebody reading the file top to bottom
    expects. What they cannot see is that the second one is unreachable for the
    rows they had in mind.

    Issue scopes are compared **as written**. An entry scoped by key and one
    scoped by numeric id can name the same issue, and nothing in the file says
    which id belongs to which key, so that pair is not detected here.
    """
    problems: list[MappingProblem] = []
    for index, first in enumerate(entries):
        for second in entries[index + 1 :]:
            if first.entry.column != second.entry.column:
                continue
            if not _may_collide(first.entry, second.entry):
                continue
            problems.append(
                MappingProblem(
                    SEVERITY_WARNING,
                    "overlapping_restatement",
                    f"restatements {first.entry.id!r} and {second.entry.id!r} both "
                    f"restate {first.entry.column} and can apply to the same row "
                    f"({first.entry.window.describe()} and "
                    f"{second.entry.window.describe()}). The first in file order wins, "
                    f"so {second.entry.id!r} is unreachable wherever they overlap. "
                    "Narrow one of them, or delete it if it has been superseded.",
                    canonical_name=first.entry.column,
                    source_path=source,
                )
            )
    return problems


def _may_collide(first: RestatementEntry, second: RestatementEntry) -> bool:
    """Could one row satisfy both entries?

    Each test is "these two scopes are provably disjoint". An entry that does not
    scope on an axis at all is unbounded on it and so intersects everything, which
    is why every clause requires *both* sides to have named something.
    """
    if not first.window.overlaps(second.window):
        return False
    scoped_apart = first.scopes_issues and second.scopes_issues
    if scoped_apart and not (first.issue_tokens & second.issue_tokens):
        return False
    if first.projects and second.projects and not (set(first.projects) & set(second.projects)):
        return False
    return not (first.has_match and second.has_match and first.match != second.match)


# ---------------------------------------------------------------------------
# The published view of it
# ---------------------------------------------------------------------------

#: `spark.createDataFrame` takes these as-is. `ordinal` leads so the counts the
#: pipeline computes in one pass over the SCD2 table can be joined back on
#: without matching on the id string.
RESTATEMENT_SCHEMA = (
    "ordinal int, restatement_id string, column_name string, column_type string, "
    "reason string, issue_keys array<string>, issue_ids array<string>, "
    "project_keys array<string>, match_is_set boolean, match_value string, "
    "restated_value string, effective_from timestamp, effective_until timestamp, "
    "is_tracked_column boolean, identity_sql string, scope_sql string, "
    "predicate_sql string, value_sql string"
)


def _display(value: Any) -> str | None:
    """A YAML value as the string the table shows.

    `None` stays NULL, which is ambiguous between "restated to NULL" and "no
    guard" for exactly one column - `match_value` - so `match_is_set` sits beside
    it and answers that. `restated_value` has no such ambiguity: every entry
    that survives has a value, and `value_sql` spells out what it became.
    """
    if value is None:
        return None
    if isinstance(value, (list, tuple)):
        return ", ".join(str(item) for item in value)
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


def restatement_rows(resolution: Resolution) -> list[tuple[Any, ...]]:
    """One row per surviving correction: what it asserts, where, when and why."""
    return [
        (
            index,
            resolved.entry.id,
            resolved.entry.column,
            resolved.column_type,
            resolved.entry.reason or None,
            list(resolved.entry.issue_keys),
            list(resolved.entry.issue_ids),
            list(resolved.entry.projects),
            resolved.entry.has_match,
            _display(resolved.entry.match),
            _display(resolved.entry.value),
            resolved.entry.window.from_or_none,
            resolved.entry.window.until_or_none,
            resolved.is_tracked,
            resolved.identity_sql,
            resolved.scope_sql,
            resolved.predicate_sql,
            resolved.value_sql,
        )
        for index, resolved in enumerate(resolution.entries)
    ]


__all__ = [
    "DIRECTORY",
    "ENTRY_KEYS",
    "IDENTITY_COLUMNS",
    "RESTATEMENT",
    "RESTATEMENT_SCHEMA",
    "TOP_LEVEL_KEYS",
    "Resolution",
    "ResolvedEntry",
    "Restatement",
    "RestatementEntry",
    "candidate_paths",
    "empty",
    "literal_sql",
    "load",
    "resolve",
    "resolve_restatement_path",
    "restatement_rows",
]
