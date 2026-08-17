"""`conf/gold.yml` parsed, validated, and compiled into SQL.

Everything the organisational model rests on is a *site convention*: that papers
live in PPM, that governance is ARB, that the permit issue type is called
"Permit to Build", that delivery is reached through a link Jira calls "relates
to", that a paper is committed when it reaches a status somebody named
"Approved". None of that is in Jira's data model and all of it is renameable.

Writing those strings into gold's SQL would repeat exactly the mistake silver
exists to prevent - a query that is correct on one site and silently empty on the
next - so they live in one file, are resolved here at graph-build time, and
anything that does not resolve becomes a row in `gold_model_exception` rather
than an exception. Same bargain as `silver/fieldmap.py`, and for the same reason:
the failure being guarded against is a promotion that quietly blanks a dashboard,
and the useful artefact then is a list of what broke.

The compiled output is always a `CASE` over columns silver already publishes -
never a join - so role, space and funnel resolution stay a projection with no
shuffle, and the identical expression works over the current snapshot and over
historical rows.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from ..silver.fieldmap import SEVERITY_ERROR, SEVERITY_INFO, SEVERITY_WARNING

# ---------------------------------------------------------------------------
# The closed vocabularies
# ---------------------------------------------------------------------------
# The names on the left of `roles:` and `spaces:` are load-bearing - gold's SQL
# is generated from them and the marts filter on them - so they are a fixed list
# rather than whatever the file happens to say. The names on the *right* are the
# site's, and are free.

#: What an issue can be in the portfolio model, in hierarchy order. `other` is
#: not configurable: it is what everything unnamed falls into, and it is the
#: reason the template-driven half of an estate survives the layer instead of
#: being filtered out of it.
ROLES: tuple[str, ...] = (
    "strategy_paper",
    "project_paper",
    "work_paper",
    "permit",
    "initiative",
    "epic",
    "story",
    "task",
    "bug",
    "subtask",
)
ROLE_OTHER = "other"

#: The three paper types. A "paper" is the planning artefact the whole chain
#: hangs off, and all three behave the same way structurally - what differs is
#: which dates they carry and whether they have a strategy above them.
PAPER_ROLES: tuple[str, ...] = ("strategy_paper", "project_paper", "work_paper")

#: The roles that live in a delivery space and form the parent tree, from the top
#: down. Order matters: `_ancestor_case` walks it to decide which slot an
#: ancestor lands in, and `lineage.climb` reads it for the hop cap.
DELIVERY_ROLES: tuple[str, ...] = ("initiative", "epic", "story", "task", "bug", "subtask")

#: The level of the delivery tree each role sits at. Story, task and bug are the
#: same level - they are siblings under an epic - which is why the lineage table
#: has one `work_item_key` slot rather than three.
DELIVERY_SLOTS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("initiative", ("initiative",)),
    ("epic", ("epic",)),
    ("work_item", ("story", "task", "bug")),
    ("subtask", ("subtask",)),
)

#: What `gold_issue_daily` snapshots. Deliberately not the whole estate: these
#: are thousands of issues, so a daily grain is a few million rows a year, and
#: story-level trend is answered from event grain instead.
PORTFOLIO_ROLES: tuple[str, ...] = (
    "strategy_paper",
    "project_paper",
    "work_paper",
    "permit",
    "initiative",
    "epic",
)

SPACE_ROLES: tuple[str, ...] = ("planning", "governance", "delivery")
SPACE_UNASSIGNED = "unassigned"

FUNNEL_STAGES: tuple[str, ...] = (
    "draft",
    "in_review",
    "approved",
    "rejected",
    "cancelled",
    "delivered",
)
FUNNEL_OTHER = "other"

#: `slot -> (SQL type, is a plan date)`. The type is what each candidate column
#: is cast to inside the coalesce, because a slot's candidates are not all the
#: same type - `actual_start_date` is a TIMESTAMP custom field while `start_date`
#: is a DATE, and a coalesce over both without a cast is an analysis error.
DATE_SLOTS: dict[str, str] = {
    "plan_start": "DATE",
    "plan_end": "DATE",
    "plan_go_live": "DATE",
    "actual_start": "TIMESTAMP",
    "actual_end": "TIMESTAMP",
}

DEFAULT_ROLE_KEY = "default"

BASELINE_ANCHORS = ("approval", "first_value")
COMPLETION_EVENTS = ("first_done", "resolved_at", "actual_completion")
PROGRESS_BASES = ("child_count", "story_points")

#: Applied when `policy:` omits one. Every one of these is a number somebody will
#: want to argue with, which is the point of it being a setting.
POLICY_DEFAULTS: dict[str, Any] = {
    "baseline_anchor": "approval",
    "completion_event": "first_done",
    "progress_basis": "child_count",
    "story_point_column": "story_point_estimate",
    "backstop_actual_dates": True,
    "stale_days": 30,
    "at_risk_slip_days": 7,
    "off_track_slip_days": 30,
    "late_start_grace_days": 5,
    "fiscal_year_start_month": 1,
    "working_days": [1, 2, 3, 4, 5],
    "date_spine_start": "2020-01-01",
    "date_spine_end_years_ahead": 3,
}

TOP_LEVEL_KEYS = frozenset(
    {"model_version", "spaces", "roles", "links", "dates", "gates", "funnel", "policy"}
)


# ---------------------------------------------------------------------------
# Problems
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ModelProblem:
    """One thing wrong with - or worth knowing about - the semantic model.

    Published as a row in `gold_model_exception`, alongside the *data* problems
    the pipeline finds by query (a paper with two permits, an initiative with no
    paper). Both kinds land in one table on purpose: "why is this portfolio
    missing work" has one place to look, and the answer is as often a
    configuration gap as a Jira one.
    """

    severity: str
    check: str
    message: str
    subject: str | None = None
    subject_role: str | None = None


EXCEPTION_SCHEMA = (
    "severity string, check_name string, subject string, subject_role string, "
    "message string, issue_count bigint"
)


# ---------------------------------------------------------------------------
# The parsed file
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Gate:
    """One approval gate: a canonical column, and the values that count as passed."""

    name: str
    column: str
    granted_values: tuple[str, ...]


@dataclass(frozen=True)
class GoldModel:
    """A parsed, validated `conf/gold.yml`, compiled to SQL on demand."""

    version: int
    path: str
    #: `role -> issue type names`, lowercased for matching.
    roles: dict[str, tuple[str, ...]] = field(default_factory=dict)
    #: `space role -> project keys`, uppercased. The role holding `*` is the ELSE.
    spaces: dict[str, tuple[str, ...]] = field(default_factory=dict)
    wildcard_space: str | None = None
    portfolio_link_types: tuple[str, ...] = ()
    #: `slot -> role -> candidate columns`. `default` covers every unnamed role.
    dates: dict[str, dict[str, tuple[str, ...]]] = field(default_factory=dict)
    gates: tuple[Gate, ...] = ()
    funnel: dict[str, tuple[str, ...]] = field(default_factory=dict)
    policy: dict[str, Any] = field(default_factory=dict)
    problems: tuple[ModelProblem, ...] = ()

    # ------------------------------------------------------------- accessors

    def policy_value(self, key: str) -> Any:
        return self.policy.get(key, POLICY_DEFAULTS.get(key))

    @property
    def story_point_column(self) -> str:
        return str(self.policy_value("story_point_column"))

    @property
    def approved_statuses(self) -> tuple[str, ...]:
        return self.funnel.get("approved", ())

    def slot_columns(self, slot: str) -> tuple[str, ...]:
        """Every silver column any role's precedence for this slot can read.

        What `gold_baseline` filters the changelog by: a change to a column no
        role resolves `plan_end` from is not a rebaselining, and including it
        would count edits to a field nobody plans against.
        """
        seen: list[str] = []
        for columns in self.dates.get(slot, {}).values():
            for column in columns:
                if column not in seen:
                    seen.append(column)
        return tuple(seen)

    # -------------------------------------------------------- compiled SQL

    def role_sql(self, column: str = "issue_type_name") -> str:
        """`issue_type_name` -> one of `ROLES`, or `other`.

        A `CASE` over the lowercased name rather than a join to the issue-type
        dimension: the dimension is keyed by id, the file names types by name,
        and a join would put a shuffle in front of every issue-grain dataset for
        a lookup with ten entries.
        """
        return self._name_case(column, ROLES, self.roles, ROLE_OTHER)

    def space_role_sql(self, column: str = "project_key") -> str:
        """`project_key` -> `planning` / `governance` / `delivery`."""
        branches = []
        for space in SPACE_ROLES:
            keys = tuple(k for k in self.spaces.get(space, ()) if k != "*")
            if keys:
                # `lower=False`: project keys are stored uppercased by the parser
                # and compared against `upper(...)`, so lowercasing the literals
                # here would produce a CASE that never matches anything.
                branches.append(
                    f"WHEN upper(trim({column})) {in_list(keys, lower=False)} "
                    f"THEN {sql_literal(space)}"
                )
        default = self.wildcard_space or SPACE_UNASSIGNED
        if not branches:
            return _lit(default)
        return "CASE " + "\n        ".join(branches) + f"\n        ELSE {_lit(default)} END"

    def funnel_stage_sql(self, column: str = "status_name") -> str:
        """`status_name` -> one of `FUNNEL_STAGES`, or `other`."""
        return self._name_case(column, FUNNEL_STAGES, self.funnel, FUNNEL_OTHER)

    @staticmethod
    def _name_case(
        column: str,
        order: tuple[str, ...],
        mapping: dict[str, tuple[str, ...]],
        fallback: str,
    ) -> str:
        """A searched `CASE` matching a lowercased column against name lists.

        Searched (`CASE WHEN x IN (...)`) rather than simple (`CASE x WHEN ...`),
        because each branch tests a *list* of site names against one column and
        the simple form has no spelling for that. Both vocabularies below are the
        same shape, so they share one builder - two near-identical `CASE`
        generators is how one of them ends up fixed and the other not.
        """
        branches = [
            f"WHEN lower(trim({column})) {in_list(names)} THEN {sql_literal(key)}"
            for key in order
            if (names := mapping.get(key, ()))
        ]
        if not branches:
            return sql_literal(fallback)
        return (
            "CASE "
            + "\n             ".join(branches)
            + f"\n             ELSE {sql_literal(fallback)} END"
        )

    def date_sql(self, slot: str, role_column: str = "issue_role") -> str:
        """The normalised date for one slot, resolved per role.

        Roles sharing a candidate list share a `WHEN` branch, so the common case
        - six roles all reading `due_date` - compiles to one branch rather than
        six. Cosmetic on its own; it matters because these expressions are read
        by whoever is debugging a date that looks wrong.
        """
        return self._slot_case(slot, role_column, self._coalesce)

    def date_source_sql(self, slot: str, role_column: str = "issue_role") -> str:
        """Which column supplied `date_sql(slot)`, as a string, or NULL.

        Published beside every slot because a normalised date is a date somebody
        will eventually not recognise, and "which field is this" should not
        require reading `conf/gold.yml`.
        """
        return self._slot_case(slot, role_column, self._first_present)

    def _slot_case(self, slot: str, role_column: str, render: Any) -> str:
        by_role = self.dates.get(slot, {})
        default = by_role.get(DEFAULT_ROLE_KEY, ())
        # Group roles whose candidate list differs from the default, so the CASE
        # carries one branch per *distinct list* rather than one per role.
        grouped: dict[tuple[str, ...], list[str]] = {}
        for role in ROLES:
            columns = by_role.get(role)
            if columns is not None and columns != default:
                grouped.setdefault(columns, []).append(role)

        typ = DATE_SLOTS[slot]
        if not grouped:
            return render(default, typ)
        branches = [
            f"WHEN {role_column} {_in_list(roles, lower=False)} THEN {render(columns, typ)}"
            for columns, roles in grouped.items()
        ]
        return "CASE " + "\n             ".join(branches) + f"\n             ELSE {render(default, typ)} END"

    @staticmethod
    def _coalesce(columns: tuple[str, ...], typ: str) -> str:
        if not columns:
            return f"CAST(NULL AS {typ})"
        if len(columns) == 1:
            return f"CAST({columns[0]} AS {typ})"
        return "coalesce(" + ", ".join(f"CAST({c} AS {typ})" for c in columns) + ")"

    @staticmethod
    def _first_present(columns: tuple[str, ...], typ: str) -> str:
        if not columns:
            return "CAST(NULL AS STRING)"
        branches = " ".join(
            f"WHEN {c} IS NOT NULL THEN {_lit(c)}" for c in columns
        )
        return f"CASE {branches} END"

    def gate_state_sql(self, gate: Gate) -> str:
        """`granted` / `not_granted` / `pending` for one approval field.

        An empty string is `pending` alongside NULL: Jira writes both for a
        select that was never touched, depending on how the field was created,
        and treating one as a decision and the other as a blank is the kind of
        difference that shows up as two funnels that do not add up.
        """
        return (
            f"CASE WHEN {gate.column} IS NULL OR trim({gate.column}) = '' THEN 'pending'\n"
            f"             WHEN lower(trim({gate.column})) {_in_list(gate.granted_values)} "
            "THEN 'granted'\n"
            "             ELSE 'not_granted' END"
        )

    def link_type_filter(self, column: str = "link_type_name") -> str:
        """The allowlist as a predicate, or `true` when the list is empty.

        Only ever an allowlist: which *kind* of portfolio edge a link is gets
        decided by the roles at its two ends, because paper -> permit and
        paper -> initiative are the same "relates to" link and the type cannot
        tell them apart.
        """
        if not self.portfolio_link_types:
            return "true"
        return f"lower(trim({column})) {_in_list(self.portfolio_link_types)}"

    def is_working_day_sql(self, column: str = "d") -> str:
        days = self.policy_value("working_days") or [1, 2, 3, 4, 5]
        return f"extract(DAYOFWEEK_ISO FROM {column}) IN ({', '.join(str(int(d)) for d in days)})"

    # ------------------------------------------------------------ diagnostics

    def problem_rows(self) -> list[tuple[Any, ...]]:
        """The static problems, ready for `spark.createDataFrame`.

        Everything knowable from the file alone. The checks that need data - a
        paper with two permits, an issue type nobody named that has 4,000 issues
        - are queries, and live in `60_conformance.py`.
        """
        return [
            (p.severity, p.check, p.subject, p.subject_role, p.message, None)
            for p in self.problems
        ]


# ---------------------------------------------------------------------------
# SQL helpers
# ---------------------------------------------------------------------------


def sql_literal(value: str) -> str:
    """One value as a SQL string literal, escaped.

    Public because `lineage.py` builds its own `CASE` branches over the same
    configured vocabularies, and two spellings of "quote this safely" in one
    package is one too many.
    """
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def in_list(values: tuple[str, ...] | list[str], lower: bool = True) -> str:
    """`IN ('a', 'b')`, lowercasing the values unless told not to.

    `lower=True` is for matching site vocabulary - issue type names, statuses -
    which is always compared against a lowercased column. `lower=False` is for
    gold's own closed vocabularies, which are already exactly the strings the
    generated SQL produces.

    An empty list compiles to `IN (NULL)`, which is never true and is always
    valid. `IN ()` is a syntax error, and an empty list is reachable from a
    configuration mistake - a `dates:` block whose every column was dropped -
    which must degrade to "matches nothing" rather than to a failed update.
    """
    if not values:
        return "IN (NULL)"
    rendered = ", ".join(sql_literal(v.lower() if lower else v) for v in values)
    return f"IN ({rendered})"


# Internal spellings, kept so the builders below read compactly.
_lit = sql_literal
_in_list = in_list


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------


def _walk_up_to_conf(module_file: str) -> list[Path]:
    """`conf/gold.yml` in the nearest ancestor holding a `conf/`.

    A search rather than a fixed `parents[n]`, for the same reason silver does
    it: the pipeline sources sit four directories below the repository root, the
    tests import from a fifth, and a hard-coded depth is one directory move away
    from resolving to nothing.
    """
    for parent in Path(module_file).resolve().parents:
        if (parent / "conf").is_dir():
            return [parent / "conf" / "gold.yml", parent / "conf" / "gold.yaml"]
    return []


def resolve_gold_model_path(configured: str | None, module_file: str | None = None) -> Path:
    """Find `conf/gold.yml`, from the pipeline configuration or by convention.

    `configured` may name the directory or the file. The bundle sets
    `jira.gold_model_path` to the same `${workspace.file_path}/conf` the field
    map uses, so one setting covers both files.
    """
    candidates: list[Path] = []
    if configured:
        given = Path(configured)
        candidates += [given] if given.suffix in (".yml", ".yaml") else []
        candidates += [given / "gold.yml", given / "gold.yaml"]
    if module_file:
        candidates += _walk_up_to_conf(module_file)

    for candidate in candidates:
        if candidate.is_file():
            return candidate
    tried = ", ".join(str(c) for c in candidates) if candidates else "nothing"
    raise FileNotFoundError(
        "no gold model file. Tried, in order: "
        + tried
        + ". Set `jira.gold_model_path` in the pipeline configuration to the "
        "directory holding the conf files, or add conf/gold.yml."
    )


def load_gold_model(path: str | Path, available_columns: tuple[str, ...] = ()) -> GoldModel:
    """Parse and validate `conf/gold.yml`.

    Raises only when there is nothing to run - an unreadable file, or one that is
    not a YAML mapping. Everything else is a `ModelProblem` on the returned
    model, because a gold layer that resolves nine roles of ten and *says which
    one is broken* is worth far more than one that refuses to start.

    `available_columns` is silver's published column set, and is what lets the
    `dates:` and `gates:` blocks be checked at graph-build time rather than
    discovered as an `AnalysisException` halfway through an update. Pass
    `SilverConfig.standard_columns`; pass nothing and those two checks are
    skipped.
    """
    path = Path(path)
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise FileNotFoundError(f"cannot read the gold model {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise ValueError(f"{path} is not valid YAML: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"{path} must be a YAML mapping, got {type(raw).__name__}")

    problems: list[ModelProblem] = []

    version = raw.get("model_version")
    if not isinstance(version, int):
        problems.append(
            ModelProblem(
                SEVERITY_WARNING,
                "missing_model_version",
                "`model_version` is absent or not an integer. It is what ties a number "
                "on a dashboard to the revision of the rules that produced it - bump it "
                "on every semantic change.",
            )
        )
        version = 0

    for unknown in sorted(set(raw) - TOP_LEVEL_KEYS):
        problems.append(
            ModelProblem(
                SEVERITY_WARNING,
                "unknown_setting",
                f"`{unknown}` is not a setting gold reads, so it does nothing. Known "
                "settings: " + ", ".join(sorted(TOP_LEVEL_KEYS)) + ".",
                subject=unknown,
            )
        )

    roles = _parse_roles(raw.get("roles"), problems)
    spaces, wildcard = _parse_spaces(raw.get("spaces"), problems)
    link_types = _parse_link_types(raw.get("links"), problems)
    dates = _parse_dates(raw.get("dates"), available_columns, problems)
    gates = _parse_gates(raw.get("gates"), available_columns, problems)
    funnel = _parse_funnel(raw.get("funnel"), problems)
    policy = _parse_policy(raw.get("policy"), available_columns, problems)

    return GoldModel(
        version=version,
        path=str(path),
        roles=roles,
        spaces=spaces,
        wildcard_space=wildcard,
        portfolio_link_types=link_types,
        dates=dates,
        gates=gates,
        funnel=funnel,
        policy=policy,
        problems=tuple(problems),
    )


def _names(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        return [raw]
    if isinstance(raw, list):
        return [str(v) for v in raw if str(v).strip()]
    return []


def _parse_roles(raw: Any, problems: list[ModelProblem]) -> dict[str, tuple[str, ...]]:
    if not isinstance(raw, dict):
        problems.append(
            ModelProblem(
                SEVERITY_ERROR,
                "missing_roles",
                "`roles:` is absent or not a mapping, so every issue resolves to role "
                "`other` and the portfolio model is empty. Nothing else in gold works "
                "without it.",
            )
        )
        return {}

    resolved: dict[str, tuple[str, ...]] = {}
    claimed: dict[str, str] = {}
    for key, value in raw.items():
        role = str(key)
        if role not in ROLES:
            problems.append(
                ModelProblem(
                    SEVERITY_ERROR,
                    "unknown_role",
                    f"`roles.{role}` is not a role gold knows. It is dropped, and the "
                    "issue types under it resolve to `other`. Known roles: "
                    + ", ".join(ROLES)
                    + ".",
                    subject=role,
                )
            )
            continue
        kept: list[str] = []
        for name in _names(value):
            lowered = name.strip().lower()
            if lowered in claimed:
                # Two roles cannot both own an issue type: the CASE would take
                # whichever branch came first, silently, and the estate would
                # split between two roles depending on nothing visible.
                problems.append(
                    ModelProblem(
                        SEVERITY_ERROR,
                        "duplicate_issue_type",
                        f"issue type {name!r} is claimed by both `{claimed[lowered]}` and "
                        f"`{role}`. The first wins; the second is dropped.",
                        subject=name,
                        subject_role=role,
                    )
                )
                continue
            claimed[lowered] = role
            kept.append(lowered)
        if kept:
            resolved[role] = tuple(dict.fromkeys(kept))

    for role in ROLES:
        if role not in resolved:
            problems.append(
                ModelProblem(
                    SEVERITY_WARNING,
                    "unmapped_role",
                    f"no issue type is mapped to role `{role}`, so nothing will ever "
                    "resolve to it. Every query that filters on it returns nothing.",
                    subject_role=role,
                )
            )
    return resolved


def _parse_spaces(raw: Any, problems: list[ModelProblem]) -> tuple[dict[str, tuple[str, ...]], str | None]:
    if not isinstance(raw, dict):
        problems.append(
            ModelProblem(
                SEVERITY_WARNING,
                "missing_spaces",
                "`spaces:` is absent, so every project resolves to `unassigned` and the "
                "planning / governance / delivery split is unavailable.",
            )
        )
        return {}, None

    resolved: dict[str, tuple[str, ...]] = {}
    claimed: dict[str, str] = {}
    wildcard: str | None = None
    for key, value in raw.items():
        space = str(key)
        if space not in SPACE_ROLES:
            problems.append(
                ModelProblem(
                    SEVERITY_ERROR,
                    "unknown_space_role",
                    f"`spaces.{space}` is not a space role gold knows. It is dropped. "
                    "Known: " + ", ".join(SPACE_ROLES) + ".",
                    subject=space,
                )
            )
            continue
        kept: list[str] = []
        for name in _names(value):
            token = name.strip()
            if token == "*":
                if wildcard is not None:
                    problems.append(
                        ModelProblem(
                            SEVERITY_ERROR,
                            "multiple_wildcard_spaces",
                            f"both `{wildcard}` and `{space}` claim `*`. Only one space "
                            f"role can be the catch-all; `{wildcard}` keeps it.",
                            subject=space,
                        )
                    )
                    continue
                wildcard = space
                kept.append("*")
                continue
            upper = token.upper()
            if upper in claimed:
                problems.append(
                    ModelProblem(
                        SEVERITY_ERROR,
                        "duplicate_project_key",
                        f"project {upper} is claimed by both `{claimed[upper]}` and "
                        f"`{space}`. The first wins.",
                        subject=upper,
                    )
                )
                continue
            claimed[upper] = space
            kept.append(upper)
        if kept:
            resolved[space] = tuple(dict.fromkeys(kept))

    if wildcard is None:
        problems.append(
            ModelProblem(
                SEVERITY_INFO,
                "no_wildcard_space",
                "no space role claims `*`, so a project named nowhere resolves to "
                "`unassigned` - including every delivery space added from now on. "
                "`delivery: [\"*\"]` is the usual answer.",
            )
        )
    return resolved, wildcard


def _parse_link_types(raw: Any, problems: list[ModelProblem]) -> tuple[str, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, dict):
        problems.append(
            ModelProblem(
                SEVERITY_WARNING,
                "invalid_links",
                "`links:` is not a mapping and is ignored, so every link type is "
                "accepted as a portfolio edge.",
            )
        )
        return ()
    return tuple(n.strip().lower() for n in _names(raw.get("portfolio_link_types")))


def _parse_dates(
    raw: Any, available: tuple[str, ...], problems: list[ModelProblem]
) -> dict[str, dict[str, tuple[str, ...]]]:
    resolved: dict[str, dict[str, tuple[str, ...]]] = {slot: {} for slot in DATE_SLOTS}
    if raw is None:
        return resolved
    if not isinstance(raw, dict):
        problems.append(
            ModelProblem(
                SEVERITY_ERROR,
                "invalid_dates",
                "`dates:` is not a mapping, so every normalised date column is NULL and "
                "no health metric can be computed.",
            )
        )
        return resolved

    known = set(available)
    for slot_key, by_role in raw.items():
        slot = str(slot_key)
        if slot not in DATE_SLOTS:
            problems.append(
                ModelProblem(
                    SEVERITY_ERROR,
                    "unknown_date_slot",
                    f"`dates.{slot}` is not a slot gold publishes. It is dropped. Known: "
                    + ", ".join(DATE_SLOTS)
                    + ".",
                    subject=slot,
                )
            )
            continue
        if not isinstance(by_role, dict):
            problems.append(
                ModelProblem(
                    SEVERITY_ERROR,
                    "invalid_date_slot",
                    f"`dates.{slot}` must be a mapping of role -> column list.",
                    subject=slot,
                )
            )
            continue
        for role_key, columns in by_role.items():
            role = str(role_key)
            if role != DEFAULT_ROLE_KEY and role not in ROLES:
                problems.append(
                    ModelProblem(
                        SEVERITY_ERROR,
                        "unknown_date_role",
                        f"`dates.{slot}.{role}` is not a role, so that precedence is "
                        "never applied. It is dropped.",
                        subject=slot,
                        subject_role=role,
                    )
                )
                continue
            kept: list[str] = []
            for column in _names(columns):
                if known and column not in known:
                    # The cross-layer check: gold's date precedence names silver
                    # columns, and an unknown one would be an AnalysisException
                    # halfway through the update rather than a row somebody can
                    # read. Usually a canonical field renamed in conf/<env>.yml.
                    problems.append(
                        ModelProblem(
                            SEVERITY_ERROR,
                            "unknown_date_column",
                            f"`dates.{slot}.{role}` names {column!r}, which silver does "
                            "not publish. It is dropped from the precedence; the "
                            "remaining columns still resolve.",
                            subject=column,
                            subject_role=role,
                        )
                    )
                    continue
                kept.append(column)
            resolved[slot][role] = tuple(dict.fromkeys(kept))

    for slot in DATE_SLOTS:
        if not resolved[slot].get(DEFAULT_ROLE_KEY):
            problems.append(
                ModelProblem(
                    SEVERITY_WARNING,
                    "no_default_date",
                    f"`dates.{slot}` has no `default:` precedence, so the slot is NULL "
                    "for every role without an explicit entry.",
                    subject=slot,
                )
            )
    return resolved


def _parse_gates(
    raw: Any, available: tuple[str, ...], problems: list[ModelProblem]
) -> tuple[Gate, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, dict):
        problems.append(
            ModelProblem(SEVERITY_ERROR, "invalid_gates", "`gates:` is not a mapping.")
        )
        return ()

    known = set(available)
    gates: list[Gate] = []
    for key, value in raw.items():
        name = str(key)
        if not isinstance(value, dict):
            problems.append(
                ModelProblem(
                    SEVERITY_ERROR,
                    "invalid_gate",
                    f"`gates.{name}` must be a mapping with `field:` and "
                    "`granted_values:`.",
                    subject=name,
                )
            )
            continue
        column = str(value.get("field") or "").strip()
        if not column:
            problems.append(
                ModelProblem(
                    SEVERITY_ERROR,
                    "missing_gate_field",
                    f"`gates.{name}` has no `field:`, so the gate is dropped.",
                    subject=name,
                )
            )
            continue
        if known and column not in known:
            problems.append(
                ModelProblem(
                    SEVERITY_ERROR,
                    "unknown_gate_field",
                    f"`gates.{name}.field` names {column!r}, which silver does not "
                    "publish - map it in conf/<env>.yml first. The gate is dropped and "
                    "the approval funnel is missing a stage.",
                    subject=column,
                )
            )
            continue
        values = tuple(v.strip().lower() for v in _names(value.get("granted_values")))
        if not values:
            problems.append(
                ModelProblem(
                    SEVERITY_WARNING,
                    "empty_granted_values",
                    f"`gates.{name}` lists no `granted_values`, so nothing ever counts "
                    "as granted and the gate reads as permanently blocked.",
                    subject=name,
                )
            )
        gates.append(Gate(name=name, column=column, granted_values=values))
    return tuple(gates)


def _parse_funnel(raw: Any, problems: list[ModelProblem]) -> dict[str, tuple[str, ...]]:
    if not isinstance(raw, dict):
        problems.append(
            ModelProblem(
                SEVERITY_WARNING,
                "missing_funnel",
                "`funnel:` is absent, so every status resolves to stage `other` and the "
                "approval funnel is one bucket. `policy.baseline_anchor: approval` also "
                "has nothing to anchor on and falls back to the first planned date.",
            )
        )
        return {}

    resolved: dict[str, tuple[str, ...]] = {}
    claimed: dict[str, str] = {}
    for key, value in raw.items():
        stage = str(key)
        if stage not in FUNNEL_STAGES:
            problems.append(
                ModelProblem(
                    SEVERITY_ERROR,
                    "unknown_funnel_stage",
                    f"`funnel.{stage}` is not a stage gold knows. It is dropped. Known: "
                    + ", ".join(FUNNEL_STAGES)
                    + ".",
                    subject=stage,
                )
            )
            continue
        kept: list[str] = []
        for name in _names(value):
            lowered = name.strip().lower()
            if lowered in claimed:
                problems.append(
                    ModelProblem(
                        SEVERITY_ERROR,
                        "duplicate_status",
                        f"status {name!r} is claimed by both `{claimed[lowered]}` and "
                        f"`{stage}`. The first wins.",
                        subject=name,
                    )
                )
                continue
            claimed[lowered] = stage
            kept.append(lowered)
        if kept:
            resolved[stage] = tuple(dict.fromkeys(kept))
    return resolved


def _parse_policy(
    raw: Any, available: tuple[str, ...], problems: list[ModelProblem]
) -> dict[str, Any]:
    policy = dict(POLICY_DEFAULTS)
    if raw is None:
        return policy
    if not isinstance(raw, dict):
        problems.append(
            ModelProblem(
                SEVERITY_ERROR,
                "invalid_policy",
                "`policy:` is not a mapping, so every threshold falls back to its "
                "default. The defaults are in `model.POLICY_DEFAULTS`.",
            )
        )
        return policy

    choices = {
        "baseline_anchor": BASELINE_ANCHORS,
        "completion_event": COMPLETION_EVENTS,
        "progress_basis": PROGRESS_BASES,
    }
    for key, value in raw.items():
        name = str(key)
        if name not in POLICY_DEFAULTS:
            problems.append(
                ModelProblem(
                    SEVERITY_WARNING,
                    "unknown_policy_key",
                    f"`policy.{name}` is not a setting gold reads, so it does nothing.",
                    subject=name,
                )
            )
            continue
        if name in choices and str(value) not in choices[name]:
            problems.append(
                ModelProblem(
                    SEVERITY_ERROR,
                    "invalid_policy_value",
                    f"`policy.{name}` is {value!r}, which is not one of "
                    + ", ".join(choices[name])
                    + f". Falling back to {POLICY_DEFAULTS[name]!r}, which moves every "
                    "number that depends on it.",
                    subject=name,
                )
            )
            continue
        policy[name] = value

    column = str(policy.get("story_point_column") or "")
    if available and column and column not in set(available):
        problems.append(
            ModelProblem(
                SEVERITY_ERROR,
                "unknown_story_point_column",
                f"`policy.story_point_column` names {column!r}, which silver does not "
                "publish, so every points-based measure is NULL. The site has both "
                "`story_point` and `story_point_estimate` - pick the one that is "
                "actually filled in.",
                subject=column,
            )
        )
    return policy


# ---------------------------------------------------------------------------
# Entry point for the pipeline modules
# ---------------------------------------------------------------------------

_CACHE: dict[str, GoldModel] = {}


def gold_model(
    spark: Any, module_file: str | None = None, available_columns: tuple[str, ...] = ()
) -> GoldModel:
    """Load `conf/gold.yml` for this pipeline.

    Cached per resolved path, like `silver.schema.silver_config`: the pipeline
    loads each gold module separately and all of them need the same answer, and
    two modules disagreeing because somebody edited the file mid-deploy is a
    class of bug worth making impossible.

    `module_file` is the off-platform fallback - pass `globals().get("__file__")`
    rather than `__file__`, because the pipeline runs these modules as notebooks
    and a notebook has none.
    """
    path = resolve_gold_model_path(spark.conf.get("jira.gold_model_path", ""), module_file)
    key = str(Path(path).resolve())
    if key not in _CACHE:
        _CACHE[key] = load_gold_model(path, available_columns)
    return _CACHE[key]


__all__ = [
    "BASELINE_ANCHORS",
    "COMPLETION_EVENTS",
    "DATE_SLOTS",
    "DELIVERY_ROLES",
    "DELIVERY_SLOTS",
    "EXCEPTION_SCHEMA",
    "FUNNEL_STAGES",
    "PAPER_ROLES",
    "POLICY_DEFAULTS",
    "PORTFOLIO_ROLES",
    "PROGRESS_BASES",
    "ROLES",
    "ROLE_OTHER",
    "SPACE_ROLES",
    "Gate",
    "GoldModel",
    "ModelProblem",
    "gold_model",
    "in_list",
    "load_gold_model",
    "resolve_gold_model_path",
    "sql_literal",
]
