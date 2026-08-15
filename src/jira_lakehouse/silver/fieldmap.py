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

    issue_scd2:                     # one block per history table, independently
      tracked_columns: ["*"]        # or an explicit list of that table's columns
    issue_scd2_changelog:
      tracked_columns: ["*"]

    canonical_fields:
      - name: story_points
        type: double
        description: "Estimate in story points."
        sources:
          - projects: ["*"]
            field_id: customfield_11016
          - projects: ["IOS", "AND"]
            field_id: customfield_11230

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

Three rules decide what a canonical column actually resolves to, and they are the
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

Nothing here raises on a bad rule. A configuration mistake produces a
`MappingProblem`, the affected column resolves to NULL, and the problem is
published as a row in the silver mapping-error table - because the failure this
guards against is "somebody promoted to prod and six dashboards went blank", and
a pipeline that refuses to start tells you far less than a pipeline that runs and
names the twelve fields that did not resolve. Only an unreadable or structurally
empty file raises, since there is nothing to run at all in that case.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from pathlib import Path
from typing import Any

import yaml

#: The environments the repository ships a `conf/<env>.yml` for. Not a
#: constraint - `field_map_env` may name any file that exists - but these are
#: what the bundle targets are wired to.
KNOWN_ENVIRONMENTS = ("dev", "uat", "prd")

#: The two history tables, and the top-level key each one is configured under.
#: `schema.ISSUE_SCD2` and `schema.ISSUE_SCD2_CHANGELOG` are these same strings -
#: assigned from here, since `schema` imports this module and not the reverse -
#: so the name in the file and the name of the table cannot drift apart.
SCD2_TABLE = "issue_scd2"
SCD2_CHANGELOG_TABLE = "issue_scd2_changelog"
HISTORY_TABLES = (SCD2_TABLE, SCD2_CHANGELOG_TABLE)

#: Jira renders timestamps in the API user's timezone with a +HHMM offset, e.g.
#: 2026-07-30T09:15:22.123+0800. Same constant as the bronze projections: parse
#: the offset instead of dropping it, or every timestamp is silently shifted.
JIRA_TS = "yyyy-MM-dd'T'HH:mm:ss.SSSZ"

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

SEVERITY_ERROR = "error"
SEVERITY_WARNING = "warning"
SEVERITY_INFO = "info"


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
    """

    severity: str
    check: str
    message: str
    canonical_name: str | None = None
    project_key: str | None = None
    field_id: str | None = None


@dataclass(frozen=True)
class Source:
    """One `sources:` entry: which field id backs a canonical name, where."""

    projects: tuple[str, ...]
    field_id: str
    extract: str | None = None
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
        match = _ARRAY_TYPE.match(self.type)
        return match.group(1) if match else None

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


def _default_tracked() -> dict[str, tuple[str, ...]]:
    return {table: ("*",) for table in HISTORY_TABLES}


@dataclass(frozen=True)
class FieldMap:
    """A parsed, validated `conf/<env>.yml`."""

    environment: str
    version: int
    path: str
    fields: tuple[CanonicalField, ...] = ()
    #: table name -> `("*",)` or an explicit list of that table's column names.
    #: Every table in `HISTORY_TABLES` has an entry, whatever the file said.
    tracked_columns: dict[str, tuple[str, ...]] = dataclass_field(
        default_factory=_default_tracked
    )
    problems: tuple[MappingProblem, ...] = ()

    def tracked_for(self, table: str) -> tuple[str, ...]:
        return self.tracked_columns.get(table, ("*",))

    def tracks_everything(self, table: str) -> bool:
        return "*" in self.tracked_for(table)


def is_supported_type(declared: str) -> bool:
    if declared in SCALAR_TYPES or declared in TEMPORAL_TYPES:
        return True
    match = _ARRAY_TYPE.match(declared or "")
    return bool(match) and match.group(1) in ELEMENT_TYPES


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

    known_keys = {"mapping_version", "environment", "canonical_fields", *HISTORY_TABLES}
    for unknown in sorted(set(raw) - known_keys):
        if unknown == "scd2":
            # The one rename worth naming, because the old key is a *working*
            # setting in every file written before the split, and dropping it
            # silently reverts both tables to tracking every column - which
            # looks like the history tables getting slower for no reason.
            problems.append(
                MappingProblem(
                    SEVERITY_INFO,
                    "retired_setting",
                    "`scd2.tracked_columns` was one list for both history tables and "
                    "is no longer read. Each table now has its own top-level block - "
                    + " and ".join(f"`{table}.tracked_columns`" for table in HISTORY_TABLES)
                    + " - so that a name one of them cannot honour is a mistake in that "
                    "table's list rather than something to reinterpret. Until you split "
                    "it, both tables track every column.",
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

    tracked, tracked_problems = _parse_history_tables(raw)
    problems.extend(tracked_problems)

    return FieldMap(
        environment=env,
        version=version,
        path=str(path),
        fields=fields,
        tracked_columns=tracked,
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

        extract = entry.get("extract")
        sources.append(
            Source(
                projects=tuple(dict.fromkeys(projects)),
                field_id=field_id,
                extract=str(extract).strip() if extract else None,
                ordinal=ordinal,
            )
        )

    return tuple(sources), problems


def _parse_history_tables(raw: dict) -> tuple[dict[str, tuple[str, ...]], list[MappingProblem]]:
    """`<table>.tracked_columns` for each history table, independently.

    One block per table rather than one shared list, because the two tables
    publish different column sets and answer different questions. Sharing the
    setting meant the changelog table silently reinterpreting names it could not
    honour, and "why did `comment_count` never open a version there" having no
    answer short of reading the resolver.

    Defaults to `["*"]` per table - track everything - because that is the answer
    that cannot silently lose history. Narrowing it is an optimisation you make
    on purpose once you know which columns you care about.
    """
    tracked = _default_tracked()
    problems: list[MappingProblem] = []
    for table in HISTORY_TABLES:
        names, table_problems = _parse_tracked_columns(raw.get(table), table)
        tracked[table] = names
        problems.extend(table_problems)
    return tracked, problems


def _parse_tracked_columns(
    raw: Any, table: str
) -> tuple[tuple[str, ...], list[MappingProblem]]:
    """One table's block. Anything unusable falls back to `*` and says so."""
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
    project_key: str | None = None


@dataclass(frozen=True)
class Resolution:
    """What the mapping resolves to, before any project list is known.

    `*` cannot be expanded here - the project list lives in Jira, not in the
    file - so this keeps the two levels apart: `site` is the fallback for any
    project, `by_project` overrides it for named ones, and `shadowed` records the
    projects where a site-wide rule was displaced by another canonical field's
    named rule.
    """

    field_map: FieldMap
    #: project key -> canonical name -> the source in force there
    by_project: dict[str, dict[str, ResolvedSource]] = dataclass_field(default_factory=dict)
    #: canonical name -> the `*` source
    site: dict[str, ResolvedSource] = dataclass_field(default_factory=dict)
    #: canonical name -> project key -> the canonical field that took the field id
    shadowed: dict[str, dict[str, str]] = dataclass_field(default_factory=dict)
    #: field ids claimed for every project
    claimed_site: frozenset[str] = frozenset()
    #: (project key, field id) claimed for one project
    claimed_project: frozenset[tuple[str, str]] = frozenset()
    problems: tuple[MappingProblem, ...] = ()

    @property
    def named_projects(self) -> tuple[str, ...]:
        """Every project key the file mentions explicitly."""
        keys = set(self.by_project)
        for projects in self.shadowed.values():
            keys.update(projects)
        return tuple(sorted(keys))

    def source_for(self, canonical: str, project: str) -> ResolvedSource | None:
        override = self.by_project.get(project, {}).get(canonical)
        if override is not None:
            return override
        if project in self.shadowed.get(canonical, {}):
            return None
        return self.site.get(canonical)


def _normalised_extract(extract: str | None) -> str:
    """`None`, `$` and `$[*]` all mean "the whole value", for conflict purposes."""
    if not extract or extract in ("$", "$[*]"):
        return ""
    return extract


def resolve(field_map: FieldMap) -> Resolution:
    """Apply the three precedence rules to a parsed mapping.

    Everything is sorted or ordinal-keyed, so the same file always resolves to
    the same expressions - a pipeline whose column definitions depended on dict
    iteration order would rebuild tables for no reason.
    """
    problems = list(field_map.problems)
    site: dict[str, ResolvedSource] = {}
    by_project: dict[str, dict[str, ResolvedSource]] = defaultdict(dict)

    for field in field_map.fields:
        for source in field.sources:
            sql, error = expression_for(field, source)
            if error is not None:
                problems.append(error)
                continue

            if source.is_site_wide:
                if field.name in site:
                    problems.append(
                        MappingProblem(
                            SEVERITY_WARNING,
                            "duplicate_site_source",
                            f"{field.name!r} has more than one '*' source; "
                            f"{site[field.name].field_id} is used and {source.field_id} "
                            "is ignored. Scope one of them to the projects it applies to.",
                            canonical_name=field.name,
                            field_id=source.field_id,
                        )
                    )
                    continue
                site[field.name] = ResolvedSource(
                    field.name, source.field_id, source.extract, sql, "site"
                )
                continue

            for project in source.projects:
                existing = by_project[project].get(field.name)
                if existing is not None:
                    problems.append(
                        MappingProblem(
                            SEVERITY_WARNING,
                            "duplicate_project_scope",
                            f"{field.name!r} is mapped twice for project {project}; "
                            f"{existing.field_id} is used and {source.field_id} is ignored.",
                            canonical_name=field.name,
                            project_key=project,
                            field_id=source.field_id,
                        )
                    )
                    continue
                by_project[project][field.name] = ResolvedSource(
                    field.name, source.field_id, source.extract, sql, "project", project
                )

    shadowed = _shadowing(field_map, site, by_project, problems)
    _report_equal_specificity_claims(field_map, site, by_project, problems)

    return Resolution(
        field_map=field_map,
        by_project={p: dict(sorted(m.items())) for p, m in sorted(by_project.items())},
        site=dict(sorted(site.items())),
        shadowed=shadowed,
        claimed_site=frozenset(s.field_id for s in site.values()),
        claimed_project=frozenset(
            (project, source.field_id)
            for project, sources in by_project.items()
            for source in sources.values()
        ),
        problems=tuple(problems),
    )


def _shadowing(
    field_map: FieldMap,
    site: dict[str, ResolvedSource],
    by_project: dict[str, dict[str, ResolvedSource]],
    problems: list[MappingProblem],
) -> dict[str, dict[str, str]]:
    """Rule 2: a named claim on a field id displaces another field's `*` claim.

    Only when both want the *same sub-path* - `story_points` and `tshirt_size`
    both reading the whole of `customfield_11016` is a genuine conflict, while
    `sprint_ids` (`$[*].id`) and `sprint_names` (`$[*].name`) are not.

    An `info` row goes out for every displacement. It is not an error - it is
    usually exactly what the file intended - but "story_points is NULL in OPS"
    is otherwise indistinguishable from a broken mapping, and this is the row
    that tells you which it is.
    """
    shadowed: dict[str, dict[str, str]] = defaultdict(dict)
    order = {f.name: f.ordinal for f in field_map.fields}

    for project in sorted(by_project):
        overrides = by_project[project]
        for winner in sorted(overrides, key=lambda n: order.get(n, 0)):
            claim = (overrides[winner].field_id, _normalised_extract(overrides[winner].extract))
            for loser, site_source in sorted(site.items(), key=lambda kv: order.get(kv[0], 0)):
                if loser == winner or loser in overrides:
                    # A canonical field with its own named rule here is not
                    # falling back to its '*' rule, so there is nothing to shadow.
                    continue
                if (site_source.field_id, _normalised_extract(site_source.extract)) != claim:
                    continue
                shadowed[loser][project] = winner
                problems.append(
                    MappingProblem(
                        SEVERITY_INFO,
                        "shadowed_by_project_rule",
                        f"{loser!r} is NULL in project {project}: its '*' rule reads "
                        f"{site_source.field_id}, which {winner!r} claims for {project} "
                        "specifically. This is the precedence rule working as intended - "
                        f"remove the {winner!r} rule if it was not.",
                        canonical_name=loser,
                        project_key=project,
                        field_id=site_source.field_id,
                    )
                )
    return {name: dict(sorted(projects.items())) for name, projects in sorted(shadowed.items())}


def _report_equal_specificity_claims(
    field_map: FieldMap,
    site: dict[str, ResolvedSource],
    by_project: dict[str, dict[str, ResolvedSource]],
    problems: list[MappingProblem],
) -> None:
    """Two canonical fields wanting the same sub-path at the *same* specificity.

    Nothing decides between them - both columns are published and both read the
    same bytes, which is well-defined but almost never intended. A warning rather
    than an error: the pipeline still runs, and the row says which two names to
    look at.
    """

    order = {f.name: f.ordinal for f in field_map.fields}

    def check(claims: dict[str, ResolvedSource], project: str | None) -> None:
        grouped: dict[tuple[str, str], list[str]] = defaultdict(list)
        for name, source in claims.items():
            grouped[(source.field_id, _normalised_extract(source.extract))].append(name)
        for (field_id, extract), names in sorted(grouped.items()):
            if len(names) < 2:
                continue
            ordered = sorted(names, key=lambda n: order.get(n, 0))
            where = f"project {project}" if project else "every project"
            problems.append(
                MappingProblem(
                    SEVERITY_WARNING,
                    "ambiguous_claim",
                    f"{', '.join(repr(n) for n in ordered)} all read "
                    f"{field_id}{extract or ''} in {where}. Both columns are published "
                    "and both hold the same value; scope one of them, or give them "
                    "different `extract` paths if they were meant to read different parts.",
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


def column_sql(resolution: Resolution, field: CanonicalField) -> str:
    """The single expression that resolves one canonical column, for all projects.

    Project scoping is a `CASE` on `project_key` rather than a join, because the
    branches are known when the graph is built - the file names the projects, and
    `*` is the `ELSE`. That keeps the standardisation a projection: no shuffle, no
    dependency on the project dimension, and the same expression works over the
    current issue snapshot and over historical payloads in the SCD2 build.
    """
    branches: list[str] = []

    # Named-project rules first, grouped so N projects sharing an expression
    # produce one branch rather than N.
    per_expression: dict[str, list[str]] = defaultdict(list)
    for project in sorted(resolution.by_project):
        source = resolution.by_project[project].get(field.name)
        if source is not None:
            per_expression[source.sql].append(project)
    for sql, projects in sorted(per_expression.items(), key=lambda kv: kv[1]):
        branches.append(f"WHEN project_key IN ({_in_list(projects)}) THEN {sql}")

    # Then the projects where another canonical field took the field id.
    shadowed = sorted(resolution.shadowed.get(field.name, {}))
    if shadowed:
        branches.append(
            f"WHEN project_key IN ({_in_list(shadowed)}) THEN CAST(NULL AS {field.spark_type})"
        )

    site = resolution.site.get(field.name)
    default = site.sql if site is not None else f"CAST(NULL AS {field.spark_type})"
    if not branches:
        return default
    return "CASE " + " ".join(branches) + f" ELSE {default} END"


#: `spark.createDataFrame` takes these as-is; every column after the first three
#: is NULL when the canonical field has no site-wide rule.
MappingRow = tuple[str | None, str | None, str | None, str | None, str | None, str | None]


def mapping_catalogue_rows(resolution: Resolution) -> list[MappingRow]:
    """One row per canonical field: name, type, description, and the `*` rule.

    Feeds the silver mapping table, which cross-joins this against the project
    dimension to show what each canonical field resolves to in each project.
    """
    rows = []
    for field in resolution.field_map.fields:
        site = resolution.site.get(field.name)
        rows.append(
            (
                field.name,
                field.type,
                field.description,
                site.field_id if site else None,
                site.extract if site else None,
                site.sql if site else None,
            )
        )
    return rows


def mapping_override_rows(resolution: Resolution) -> list[MappingRow]:
    """One row per (canonical field, named project): the override, or the shadow.

    A shadow row carries no field id - that is the point, the column is NULL
    there - and names the canonical field that took it instead.
    """
    rows = []
    for project in sorted(resolution.by_project):
        for name, source in sorted(resolution.by_project[project].items()):
            rows.append((name, project, source.field_id, source.extract, source.sql, None))
    for name, projects in sorted(resolution.shadowed.items()):
        for project, winner in sorted(projects.items()):
            rows.append((name, project, None, None, None, winner))
    return rows


def referenced_field_ids(resolution: Resolution) -> list[str]:
    """Every field id the mapping mentions, for the "does this exist here?" check."""
    ids = set(resolution.claimed_site)
    ids.update(field_id for _project, field_id in resolution.claimed_project)
    return sorted(ids)


__all__ = [
    "ADF_MAX_DEPTH",
    "HISTORY_TABLES",
    "KNOWN_ENVIRONMENTS",
    "SCD2_CHANGELOG_TABLE",
    "SCD2_TABLE",
    "SEVERITY_ERROR",
    "SEVERITY_INFO",
    "SEVERITY_WARNING",
    "CanonicalField",
    "FieldMap",
    "MappingProblem",
    "Resolution",
    "ResolvedSource",
    "Source",
    "adf_text_sql",
    "column_sql",
    "expression_for",
    "is_supported_type",
    "load_field_map",
    "mapping_catalogue_rows",
    "mapping_override_rows",
    "parse_path",
    "pluck_sql",
    "read_sql",
    "referenced_field_ids",
    "resolve",
    "resolve_field_map_path",
]
