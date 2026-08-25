"""The value-correction contract: `restatement/<env>.yml`.

Pure Python, no Spark and no Jira. What is worth testing here is not that YAML
parses. It is the two properties a correction has to have, both of which fail
*quietly* when they are wrong:

**It reaches the right rows and no others.** A correction leaves no mark on what
it changed - that is the whole design, so that a corrected value is
indistinguishable from one Jira always had right - which means an entry scoped a
little too widely silently rewrites history nobody asked it to touch, and an
entry scoped a little too narrowly silently does nothing. Neither shows up as an
error anywhere. So the scope predicate is pinned here, shape by shape.

**It is applied before the state digest.** That ordering is the whole reason a
correction can *merge* the two `silver_issue_scd2` versions either side of a Jira
fix, which is the behaviour the feature exists for. Reverse it and every
correction still corrects the values and the row set stops moving - a table that
looks right in every spot check and is wrong about when things changed. The last
section drives the real pipeline module and asserts the order.

The instants below are fixed rather than relative to the wall clock, for the same
reason `test_fieldmap.py` fixes its cutover: a suite whose answers change on the
day a window closes is pinning the calendar, not the configuration.
"""

import os
import sys
import tempfile
import textwrap
import types
from datetime import UTC, datetime

sys.path.insert(0, "src")

from jira_lakehouse.silver import restatement as R
from jira_lakehouse.silver.fieldmap import (
    SEVERITY_ERROR,
    SEVERITY_INFO,
    SEVERITY_WARNING,
    load_field_map,
)
from jira_lakehouse.silver.schema import (
    RESERVED_COLUMN_NAMES,
    SYSTEM_COLUMN_TYPES,
    build_config,
)

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, ".."))
CONF = os.path.join(ROOT, "conf")
RESTATEMENTS = os.path.join(ROOT, R.DIRECTORY)
ENVIRONMENTS = ("dev", "uat", "prd")

#: The scenario every section is written against: PROJ-1234 (issue id 10234) was
#: created against team 'Platfrom', thirty days of payloads carried the typo, and
#: a Jira admin corrected the field at this instant.
JIRA_FIXED = "2026-08-24T00:00:00Z"
BEFORE_FIX = datetime(2026, 8, 23, 23, 59, 59, tzinfo=UTC)
AFTER_FIX = datetime(2026, 8, 24, 0, 0, 0, tzinfo=UTC)

DEV_MAP = load_field_map(os.path.join(CONF, "dev.yml"), "dev")


def write(text: str, name: str = "dev.yml") -> str:
    directory = tempfile.mkdtemp(prefix="jira-restatement-")
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(textwrap.dedent(text))
    return path


def config(text: str, environment: str = "dev", field_map=None):
    """A `SilverConfig` carrying the corrections in `text`."""
    return build_config(
        field_map or DEV_MAP, R.load(write(textwrap.dedent(text)), environment)
    )


def problems(cfg, check: str) -> list:
    return [p for p in cfg.problems if p.check == check]


def sql_for(cfg, column: str) -> str:
    expression = cfg.corrections.sql_for(column)
    assert expression is not None, f"{column} is not restated"
    return expression


# ===========================================================================
# The shipped files
# ===========================================================================

SHIPPED = {
    env: R.load(os.path.join(RESTATEMENTS, f"{env}.yml"), env) for env in ENVIRONMENTS
}

for env, shipped in SHIPPED.items():
    bad = [p for p in shipped.problems if p.severity != SEVERITY_INFO]
    assert not bad, f"{env}: {[(p.check, p.message) for p in bad]}"
    assert shipped.version == 1, f"{env} has no restatement_version"
    assert shipped.environment == env

# Empty is the healthy state, and every shipped file is in it. A correction is a
# per-site fact - "this issue, on this Jira instance, was wrong" - so one
# committed to the repository would be a fact about somebody's Jira site checked
# into a public tree, and would apply to whatever issue holds that key on yours.
assert all(shipped.is_empty for shipped in SHIPPED.values()), (
    "a shipped restatement file has an entry in it; the repository ships the "
    "documented shape, not anybody's corrections"
)

# And the deliberate *absence* of the cross-environment invariant `test_fieldmap`
# holds the conf files to. Asserted rather than merely documented, because the
# obvious next commit is somebody adding the symmetric check here by analogy -
# which would demand the same typo in three Jira instances.
assert R.DIRECTORY != "conf"
for env in ENVIRONMENTS:
    assert os.path.isfile(os.path.join(RESTATEMENTS, f"{env}.yml"))

# The walk-up, which is how the pipeline modules find the file off-platform, and
# how the stubbed tests reach it at all.
assert R.resolve_restatement_path("", "prd", os.path.join(HERE, "x.py")) is not None
assert R.resolve_restatement_path(RESTATEMENTS, "dev").name == "dev.yml"
assert R.resolve_restatement_path(RESTATEMENTS, "no-such-environment") is None

# A missing file is not a problem, and says where it looked. That `info` row is
# the answer to "why is my correction not being applied", which is otherwise
# unanswerable: nothing else about a correction that never loaded is visible.
missing = R.load(None, "nope", tried=R.candidate_paths(RESTATEMENTS, "nope"))
assert missing.is_empty and len(missing.problems) == 1
assert missing.problems[0].check == "no_restatement_file"
assert missing.problems[0].severity == SEVERITY_INFO
assert "nope.yml" in missing.problems[0].message

# An empty file, and a file whose list is empty, both mean "nothing corrected".
assert R.load(write("restatement_version: 1\nenvironment: dev\n"), "dev").is_empty
assert R.load(write("# only a comment\n"), "dev").is_empty

print("shipped files: three environments, all empty, and no invariant between them")


# ===========================================================================
# The worked scenario
# ===========================================================================

SCENARIO = f"""
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-1234-team-name
        column: team_name
        reason: "PROJ-1234 was created against team 'Platfrom'."
        issues: ["PROJ-1234", 10234]
        match: "Platfrom"
        value: "Platform"
        effective_until: "{JIRA_FIXED}"
"""

cfg = config(SCENARIO)
assert not [p for p in cfg.problems if p.severity == SEVERITY_ERROR]
assert cfg.restated_columns == ("team_name",)

expression = sql_for(cfg, "team_name")

# Both spellings of "this issue", ORed, because a key is rewritten when an issue
# moves between projects and the numeric id is not - so an entry written before a
# move and one written after it both have to work.
assert "issue_key IN ('PROJ-1234')" in expression
assert "issue_id IN ('10234')" in expression
assert " OR " in expression

# The guard is null-safe. `=` would be NULL against a NULL column, so the branch
# would never be taken, and `match: null` - "this should not have been empty" -
# would be a correction that silently never applies.
assert "team_name <=> CAST('Platfrom' AS STRING)" in expression
assert "THEN CAST('Platform' AS STRING)" in expression
assert expression.endswith("ELSE team_name END")

# The window is over `_extracted_at` - when the extractor read the payload - and
# never over `updated_at`. Same clock as a mapping rule's `effective_until`, and
# for the same reason: a payload is a snapshot at read time.
assert "_extracted_at <" in expression
assert "updated_at" not in expression

# A tombstone is never corrected. It carries no payload, so every business column
# on it is NULL, which is exactly what `apply_as_deletes` reads.
assert expression.startswith("CASE WHEN payload IS NOT NULL AND ")

# Nothing in the expression is evaluated at run time. A definition that moved
# with the wall clock would look to Lakeflow like an edited graph on every update.
assert "current_timestamp" not in expression
assert sql_for(config(SCENARIO), "team_name") == expression, "not deterministic"

# The bound is half-open, `[from, until)`, so the correction covers the last
# payload read before the admin's fix and not the first one read after it. Same
# convention as a `sources:` window, which is what lets a correction and a field
# migration name the same cutover instant without arguing about which owns it.
window = cfg.corrections.entries[0].entry.window
assert window.start <= BEFORE_FIX < window.end
assert not window.start <= AFTER_FIX < window.end

print("the worked scenario: both id spellings, a null-safe guard, one fixed window")


# ===========================================================================
# What a scope reaches
# ===========================================================================


def scope_of(body: str, column: str = "team_name") -> str:
    cfg = config(
        f"""
        restatement_version: 1
        environment: dev
        restatements:
          - id: rst-scope
            reason: "under test"
        {textwrap.indent(textwrap.dedent(body), " " * 12)}
        """
    )
    assert not [p for p in cfg.problems if p.severity == SEVERITY_ERROR], [
        (p.check, p.message) for p in cfg.problems if p.severity == SEVERITY_ERROR
    ]
    return sql_for(cfg, column)

# Every optional key is ANDed, so an entry reaches the intersection of what it
# names. That is what lets one shape be both "correct this issue" and "correct
# this value wherever it appears".
both = scope_of("""
    column: team_name
    projects: ["OPS", "PLAT"]
    issues: ["PROJ-1234"]
    value: "Platform"
""")
assert "project_key IN ('OPS', 'PLAT')" in both
assert "issue_key IN ('PROJ-1234')" in both
assert both.count(" AND ") >= 2

# No issue list at all: the site-wide value remap. The shape that scales, because
# it corrects issues nobody has found yet.
remap = scope_of("""
    column: team_name
    match: "Platfrom"
    value: "Platform"
""")
assert "issue_key" not in remap and "project_key" not in remap
assert "team_name <=> CAST('Platfrom' AS STRING)" in remap

# `match: null` is a guard, not an absent key: "this column was empty and should
# not have been" is a correction like any other.
blank = scope_of("""
    column: team_name
    match: null
    value: "Platform"
""")
assert "team_name <=> CAST(NULL AS STRING)" in blank

# An array guard is order-insensitive, the same way the state digest is. Jira
# returns a multi-select in whatever order it likes, and a guard that depended on
# it would apply to some payloads of an issue and not others.
labels = scope_of(
    """
    column: labels
    match: ["b", "a"]
    value: ["a"]
    """,
    column="labels",
)
assert "array_sort(labels) <=> array_sort(" in labels

# `projects: ["*"]` is how a `sources:` rule spells "everywhere", so somebody will
# write it here. It means the same as leaving the key out, and never matches a
# project literally called `*`.
star = scope_of("""
    column: team_name
    projects: ["*"]
    value: "Platform"
""")
assert "project_key" not in star

print("scope: issues, projects, guards and windows, all ANDed; arrays order-free")


# ===========================================================================
# Literals are typed from the column
# ===========================================================================

# A `CASE` whose branches disagree about type is resolved by Spark's coercion
# rules rather than by anything written in the file - and could widen the
# published column, which is the contract every query downstream is written
# against. So the literal is cast to the column's own type, and one that cannot
# be is refused rather than guessed at.
assert R.literal_sql("x", "string") == "CAST('x' AS STRING)"
assert R.literal_sql(8, "double") == "CAST(8.0 AS DOUBLE)"
assert R.literal_sql(8, "bigint") == "CAST(8 AS BIGINT)"
assert R.literal_sql("8", "bigint") == "CAST(8 AS BIGINT)"
assert R.literal_sql(True, "boolean") == "TRUE"
assert R.literal_sql("no", "boolean") == "FALSE"
assert R.literal_sql(None, "double") == "CAST(NULL AS DOUBLE)"
assert R.literal_sql("2026-08-20", "date") == "CAST('2026-08-20' AS DATE)"
assert R.literal_sql(["a"], "array<string>") == "CAST(array(CAST('a' AS STRING)) AS ARRAY<STRING>)"
assert R.literal_sql([], "array<string>") == "CAST(array() AS ARRAY<STRING>)"

# An instant keeps its offset, through the same `try_to_timestamp` a window bound
# goes through - `TIMESTAMP '...'` would be read in the session timezone, so the
# same file would mean a different instant on a differently configured cluster.
instant = R.literal_sql("2026-08-15T22:30:00+03:00", "timestamp")
assert "try_to_timestamp(" in instant and "+0000" in instant
assert "19:30:00" in instant, instant

# The refusals. Each one is a value somebody could plausibly write and that has
# no unambiguous reading, so the entry is dropped with an error row rather than
# applied as whatever Spark would have made of it.
assert R.literal_sql("eight", "double") is None
assert R.literal_sql(1.5, "bigint") is None
assert R.literal_sql(True, "string") is None
assert R.literal_sql("a", "array<string>") is None, "a bare string is not a one-element array"
assert R.literal_sql(["a"], "string") is None
assert R.literal_sql("not-a-date", "date") is None

# And the same strictness through the file, on both `value` and `match`.
bad_value = config("""
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-bad
        column: story_points
        reason: "under test"
        value: "eight"
""")
assert bad_value.corrections.is_empty
assert problems(bad_value, "invalid_restated_value")[0].severity == SEVERITY_ERROR

bad_guard = config("""
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-bad-guard
        column: story_points
        reason: "under test"
        match: "eight"
        value: 8
""")
assert bad_guard.corrections.is_empty, "a guard that cannot be typed must drop the entry"

# Every system column can be corrected, and every one of them types its literal.
# `SYSTEM_COLUMN_TYPES` is what makes that true, and it is derived from the same
# call that builds each column's SQL, so the two cannot drift.
for name, declared in SYSTEM_COLUMN_TYPES.items():
    assert R.literal_sql(None, declared) is not None, name

print("literals: typed from the column, every shape, and the six refusals")


# ===========================================================================
# System columns, canonical columns, and the ones that are neither
# ===========================================================================

system = config("""
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-summary
        column: summary
        reason: "under test"
        issues: ["PROJ-1"]
        value: "corrected"
""")
assert system.restated_columns == ("summary",)

# `issue_id` is the key both AUTO CDC flows merge on and `payload` is the
# evidence a correction was ours; correcting either is refused, not warned about.
for column in ("issue_id", "payload", "_extracted_at", "state_hash"):
    cfg = config(f"""
        restatement_version: 1
        environment: dev
        restatements:
          - id: rst-forbidden
            column: {column}
            reason: "under test"
            value: "x"
    """)
    assert cfg.corrections.is_empty, column
    assert problems(cfg, "untouchable_restated_column"), column

# The two identity columns are allowed - "this issue was created in the wrong
# project and we moved it" is a real correction - and warned about, because the
# canonical columns resolved against the *original* project_key one pass earlier.
moved = config("""
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-moved
        column: project_key
        reason: "under test"
        issues: [9001]
        value: "OPS"
""")
assert moved.restated_columns == ("project_key",)
assert problems(moved, "restated_identity_column")[0].severity == SEVERITY_WARNING

# A column nothing publishes is dropped, with the near miss named. `team_nmae` is
# what the failure actually looks like.
typo = config("""
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-typo
        column: team_nmae
        reason: "under test"
        value: "Platform"
""")
assert typo.corrections.is_empty
assert "team_name" in problems(typo, "unknown_restated_column")[0].message

# The restatable set and the refused set partition the occupied namespace, so a
# column can never fall through both checks and be silently ignored.
restatable = set(SYSTEM_COLUMN_TYPES) | {f.name for f in DEV_MAP.fields}
assert restatable.isdisjoint(
    {"issue_id", "payload", "_op", "state_hash", "valid_from_at", "is_current"}
)
assert set(RESERVED_COLUMN_NAMES) >= set(SYSTEM_COLUMN_TYPES)

print("columns: system and canonical corrected, the key and the payload refused")


# ===========================================================================
# Two entries on one column
# ===========================================================================

overlap = config("""
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-first
        column: team_name
        reason: "under test"
        projects: ["OPS"]
        value: "Platform"
      - id: rst-second
        column: team_name
        reason: "under test"
        projects: ["OPS"]
        value: "Payments"
""")
expression = sql_for(overlap, "team_name")
# One CASE, branches in file order, first match wins - so each guard reads the
# value the payload standardised to rather than what the previous entry left.
assert expression.count("WHEN ") == 2
assert expression.index("'Platform'") < expression.index("'Payments'")
assert problems(overlap, "overlapping_restatement")[0].severity == SEVERITY_WARNING

# Disjoint windows are a sequence of corrections, not a mistake - the same
# reading `effective_from`/`effective_until` get on a `sources:` rule.
sequence = config(f"""
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-before
        column: team_name
        reason: "under test"
        value: "Platform"
        effective_until: "{JIRA_FIXED}"
      - id: rst-after
        column: team_name
        reason: "under test"
        value: "Platform Engineering"
        effective_from: "{JIRA_FIXED}"
""")
assert not problems(sequence, "overlapping_restatement")

# Disjoint projects, likewise.
apart = config("""
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-ops
        column: team_name
        reason: "under test"
        projects: ["OPS"]
        value: "Platform"
      - id: rst-plat
        column: team_name
        reason: "under test"
        projects: ["PLAT"]
        value: "Payments"
""")
assert not problems(apart, "overlapping_restatement")

print("precedence: one CASE, file order, and only real overlaps reported")


# ===========================================================================
# The checks that catch a file that looks correct
# ===========================================================================

structural = config("""
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-no-value
        column: team_name
        reason: "forgot to say what it should have been"
      - id: rst-no-column
        reason: "under test"
        value: "x"
      - column: team_name
        reason: "no id at all"
        value: "x"
      - id: rst-dupe
        column: team_name
        reason: "under test"
        value: "a"
      - id: rst-dupe
        column: team_name
        reason: "under test"
        value: "b"
      - id: rst-typo-key
        column: team_name
        reason: "under test"
        value: "x"
        effective_untill: "2026-08-24T00:00:00Z"
      - id: rst-dead-window
        column: team_name
        reason: "under test"
        value: "x"
        effective_from: "2026-08-24T00:00:00Z"
        effective_until: "2026-08-24T00:00:00Z"
      - id: rst-no-reason
        column: team_name
        issues: ["PROJ-2"]
        value: "x"
      - id: rst-everything
        column: severity
        reason: "under test"
        value: "high"
""")
for check, severity in (
    ("missing_restated_value", SEVERITY_ERROR),
    ("missing_restated_column", SEVERITY_ERROR),
    ("invalid_restatement_id", SEVERITY_ERROR),
    ("duplicate_restatement_id", SEVERITY_ERROR),
    ("unknown_restatement_key", SEVERITY_WARNING),
    ("empty_effective_window", SEVERITY_ERROR),
    ("missing_restatement_reason", SEVERITY_WARNING),
    ("unscoped_restatement", SEVERITY_WARNING),
):
    found = problems(structural, check)
    assert found, f"no {check} row"
    assert found[0].severity == severity, check

# A misspelled bound is the dangerous one: it leaves the entry unbounded, which
# looks exactly like a correct file, so the row names the key that was meant.
assert "effective_until" in problems(structural, "unknown_restatement_key")[0].message

# An entry whose window is no time at all is dropped rather than left asserting
# nothing, and every *other* entry in the file still applies.
kept = {resolved.entry.id for resolved in structural.corrections.entries}
assert "rst-dead-window" not in kept
assert {"rst-dupe", "rst-typo-key", "rst-no-reason", "rst-everything"} <= kept

# The file is about one Jira site, so running it against another is an error
# rather than a warning: an issue key names a different issue there, and the
# correction would land on whatever that turns out to be.
mismatch = R.load(
    write(
        """
        restatement_version: 1
        environment: uat
        restatements: []
        """
    ),
    "prd",
)
assert [p for p in mismatch.problems if p.check == "environment_mismatch"]
assert mismatch.problems[0].severity == SEVERITY_ERROR

# And every problem raised against this file carries the file it is in, which is
# the whole of how one error table reports on two of them.
assert all(p.source_path and p.source_path.endswith(".yml") for p in mismatch.problems)
assert all(p.source_path is None for p in build_config(DEV_MAP).problems), (
    "a mapping problem must not claim to be about the restatement file"
)

print("checks: nine ways a file goes wrong, each named and each survivable")


# ===========================================================================
# Why the versions merge: the correction is applied before the digest
# ===========================================================================


class Frame:
    """Records every `selectExpr` it is given, in order, and returns itself."""

    def __init__(self):
        self.passes: list[tuple[str, ...]] = []

    def selectExpr(self, *exprs):  # the Spark spelling, not ours
        self.passes.append(exprs)
        return self

    def __getattr__(self, name):
        """Every other DataFrame method: a no-op that keeps the chain going.

        The silver modules join, union, filter and aggregate on the way to the
        projections these tests are about, and none of that carries a value here.
        Only `selectExpr` and `table` are real, because only those two say
        anything about the shape being asserted.
        """
        return lambda *args, **kwargs: self


# With no corrections the shape is exactly what it was before the feature: two
# passes, and the third is not merely empty but absent, so the query plan of a
# deployment that has no restatement file is unchanged.
plain = build_config(DEV_MAP)
frame = Frame()
plain.standardise(frame)
assert len(frame.passes) == 2, "an environment with no corrections pays for none"

cfg = config(SCENARIO)
frame = Frame()
cfg.standardise(frame)
assert len(frame.passes) == 3

first, second, third = frame.passes
# Pass 1 lands the system columns, because a canonical column's CASE reads
# `project_key`; pass 2 lands the canonical ones; pass 3 corrects. Each boundary
# is forced by SQL - an alias is not readable in the SELECT that defines it.
assert any(expr.endswith(" AS project_key") for expr in first)
assert any(expr.endswith(" AS team_name") for expr in second)
restated = {e.rsplit(" AS ", 1)[1]: e for e in third if " AS " in e}
assert restated["team_name"].startswith("CASE WHEN payload IS NOT NULL")

# The forty-odd columns nothing corrects are projected by name, not re-derived.
assert "summary" in third and "issue_key" in third

# The published column set is identical either way. A correction must not add,
# remove or reorder a column - the tables are the contract, and the whole design
# is that a corrected value is indistinguishable from an observed one.
def published(passes):
    return tuple(e.rsplit(" AS ", 1)[-1] for e in passes[-1])


plain_frame = Frame()
plain.standardise(plain_frame)
assert published(frame.passes) == published(plain_frame.passes)

# `_op` survives the extra pass. It is what `apply_as_deletes` reads, and it
# rides in the audit tail rather than in the column set, so a third pass that
# rebuilt the projection from `standard_columns` alone would drop every delete.
cdc = ("_op", "_seq", "_row_seq", "_extracted_at", "_run_id")
cdc_frame = Frame()
cfg.standardise(cdc_frame, audit=cdc)
assert cdc_frame.passes[-1][-len(cdc) :] == cdc

# A bounded correction reads `_extracted_at`, so an audit tail without it is
# refused here rather than becoming an AnalysisException naming a column nobody
# wrote. The mapping already had this rule; the message now names both files.
try:
    cfg.standardise(Frame(), audit=("_seq", "_row_seq", "_run_id"))
except ValueError as exc:
    assert "_extracted_at" in str(exc)
else:  # pragma: no cover - the assertion is that this does not happen
    raise AssertionError("a bounded correction without _extracted_at must be refused")

# The digest reads the corrected column, which is the whole reason a correction
# can merge two versions. dev tracks '*', so `team_name` is in it.
assert "team_name" in cfg.tracked_columns
assert "team_name" in cfg.state_hash_sql

# And correcting a column *outside* the tracked list is honoured, and says what
# it will not do: the value moves on both tables and the row set does not.
narrow = build_config(
    load_field_map(
        write(
            """
            mapping_version: 1
            environment: dev
            issue_scd2:
              tracked_columns: ["status_name"]
            canonical_fields:
              - name: team_name
                type: string
                sources:
                  - projects: ["*"]
                    field_id: customfield_11101
            """
        ),
        "dev",
    ),
    R.load(write(SCENARIO), "dev"),
)
assert narrow.restated_columns == ("team_name",)
assert problems(narrow, "untracked_restated_column")[0].severity == SEVERITY_INFO
assert "team_name" not in narrow.state_hash_sql

print("ordering: corrected before the digest, same columns, `_op` intact")


# ===========================================================================
# The pipeline module, executed the way the pipeline executes it
# ===========================================================================
#
# The section above pins the ordering inside `standardise`. This one pins that
# `10_issue_tables` actually composes it that way - the digest is taken over the
# *output* of standardisation and not beside it - because that is one line in a
# module the unit tests above never load, and reversing it produces a table that
# is right in every spot check and wrong about when things changed.

PIPELINES = os.path.join(ROOT, "src", "jira_lakehouse", "pipelines", "silver")


class Any:
    """Stands in for a Column: every call and attribute is itself."""

    def __call__(self, *args, **kwargs):
        return self

    def __getattr__(self, name):
        return self


class Recorder(Frame):
    """A `Frame` that is also `spark.read` / `spark.readStream`.

    Records which dataset read which table, which is how the last check below
    asks a question about the shape of the graph rather than about a value.
    """

    def __init__(self):
        super().__init__()
        self.reads_by: dict[str, list[str]] = {}
        self.active: str | None = None

    def table(self, name):
        if self.active is not None:
            self.reads_by.setdefault(self.active, []).append(name)
        return self


def _stub_pyspark():
    pipelines = types.ModuleType("pyspark.pipelines")
    bodies: list = []

    def collect(**kwargs):
        def decorate(fn):
            bodies.append((kwargs.get("name"), fn))
            return fn

        return decorate

    pipelines.bodies = bodies
    pipelines.table = collect
    pipelines.materialized_view = collect
    pipelines.temporary_view = collect
    pipelines.expect = lambda *a, **k: (lambda fn: fn)
    pipelines.expect_or_drop = lambda *a, **k: (lambda fn: fn)
    pipelines.expect_or_fail = lambda *a, **k: (lambda fn: fn)
    pipelines.create_streaming_table = lambda **kw: None
    pipelines.create_auto_cdc_flow = lambda **kw: None

    functions = types.ModuleType("pyspark.sql.functions")
    functions.__getattr__ = lambda name: Any()
    sql = types.ModuleType("pyspark.sql")
    sql.functions = functions
    pyspark = types.ModuleType("pyspark")
    pyspark.pipelines = pipelines
    pyspark.sql = sql
    sys.modules.update(
        {
            "pyspark": pyspark,
            "pyspark.pipelines": pipelines,
            "pyspark.sql": sql,
            "pyspark.sql.functions": functions,
        }
    )
    return pipelines


class Conf:
    def __init__(self, values):
        self.values = values

    def get(self, key, default=None):
        return self.values.get(key, default)


def run_silver(restatement_dir: str) -> tuple:
    """Execute every silver module the way the pipeline does, and run its bodies."""
    pipelines = _stub_pyspark()
    recorder = Recorder()
    spark = types.SimpleNamespace(
        conf=Conf(
            {
                "jira.field_map_env": "dev",
                "jira.field_map_path": CONF,
                "jira.restatement_path": restatement_dir,
                "jira.landing_root": "/Volumes/main/bronze/jira_raw",
            }
        )
    )
    spark.read = recorder
    spark.readStream = recorder
    spark.createDataFrame = lambda *a, **k: recorder

    for name in sorted(os.listdir(PIPELINES)):
        if not name.endswith(".py"):
            continue
        module = os.path.join(PIPELINES, name)
        namespace = {"__name__": name[:-3], "__file__": module, "spark": spark}
        with open(module, encoding="utf-8") as fh:
            exec(compile(fh.read(), module, "exec"), namespace)  # noqa: S102
    return pipelines, recorder


scenario_dir = os.path.dirname(write(SCENARIO))
pipelines, recorder = run_silver(scenario_dir)

# The digest, taken over the corrected columns. Four passes: the read's own
# projection, then standardisation's three - and `state_hash` is the last of
# them. Reverse those two and the correction still corrects every value while
# the versions either side of the Jira fix stay apart, which is a table that is
# right in every spot check and wrong about when things changed.
states = dict(pipelines.bodies)["issue_states"]
recorder.passes.clear()
states()
digest = states.__globals__["CFG"].state_hash_sql
assert recorder.passes[-1][-1] == f"{digest} AS state_hash"
corrected = [expr for expr in recorder.passes[-2] if expr.endswith(" AS team_name")]
assert corrected and corrected[0].startswith("CASE WHEN payload IS NOT NULL")

# The corrections are published, and named the way every other silver dataset is.
published = [name for name, _body in pipelines.bodies]
assert "silver_restatement" in published

# It counts what each entry reached in one scan of the history, unpivoted with
# `stack` - a filter per entry would be a scan per entry over the largest table
# silver publishes, for a table that is usually empty.
counts = dict(pipelines.bodies)["silver_restatement"]
recorder.passes.clear()
recorder.active = "silver_restatement"
counts()
recorder.active = None
emitted = [expr for group in recorder.passes for expr in group]
assert recorder.reads_by["silver_restatement"] == ["silver_issue_scd2"]
assert any(expr.startswith("stack(1, 0, issues_0") for expr in emitted)


def counted(alias: str) -> str:
    return next(expr for expr in emitted if expr.endswith(f"AS {alias}_0"))


assert "count(DISTINCT" in counted("issues")

# **The window is not in any of them, and that is the whole point.** A state row
# carries the audit tail of the newest payload that produced it, because an
# untracked change updates the open row in place. So on the interval a correction
# has *merged* - two versions either side of a Jira fix collapsing into one, which
# is the behaviour the feature exists for - `_extracted_at` is the post-fix
# payload's, outside the window that produced the merge. Count through the window
# and the correction that worked perfectly scores zero, and
# `restatement_matched_nothing` fires on it.
for alias in ("issues", "states", "asserting", "matching"):
    assert "_extracted_at" not in counted(alias), alias

# Nor the guard, in the first three: once the correction is applied the column no
# longer holds the value `match` names, so counting on it would report zero for
# every entry that did its job. `states_still_matching` is what the guard is for -
# it counts what the correction failed to reach, which is the half of the question
# that stays answerable afterwards, and zero is the healthy answer.
for alias in ("issues", "states"):
    assert "Platfrom" not in counted(alias), alias
assert "team_name <=> CAST('Platform' AS STRING)" in counted("asserting")
assert "team_name <=> CAST('Platfrom' AS STRING)" in counted("matching")

# An entry with no `match` has nothing to count there, and NULL says so - "nothing
# still holds the old value" and "there was no old value named" are different
# answers, and only one of them is evidence the correction landed.
unguarded = """
restatement_version: 1
environment: dev
restatements:
  - id: rst-unguarded
    column: team_name
    reason: "under test"
    issues: ["PROJ-1234"]
    value: "Platform"
"""
_pipelines, _recorder = run_silver(os.path.dirname(write(unguarded)))
_recorder.active = "silver_restatement"
dict(_pipelines.bodies)["silver_restatement"]()
_recorder.active = None
assert any(
    expr == "CAST(NULL AS BIGINT) AS matching_0"
    for group in _recorder.passes
    for expr in group
)

# And the error table reads them, which is what makes one triage query cover
# both configuration files.
for name, body in pipelines.bodies:
    recorder.active = name
    body()
recorder.active = None
assert "silver_restatement" in recorder.reads_by["silver_field_mapping_error"]

print("the silver layer: silver_restatement published, and the error table reads it")

# With nothing corrected that edge is not built at all, and the guard is
# load-bearing rather than an optimisation: `silver_restatement` is the one
# dataset in the error table's reach that is built from the issue tables, and a
# table whose job is to explain a broken silver update must not be skipped by
# one. Empty is also the state every environment ships in, so this is the graph
# almost every deployment actually runs.
pipelines, recorder = run_silver(RESTATEMENTS)
for name, body in pipelines.bodies:
    recorder.active = name
    body()
recorder.active = None
assert "silver_restatement" in [name for name, _body in pipelines.bodies]
assert "silver_restatement" not in recorder.reads_by["silver_field_mapping_error"]
assert not recorder.reads_by.get("silver_restatement"), (
    "with no corrections, silver_restatement must not scan the history either"
)

print("no corrections: the table is still published and reads nothing at all")
print()
print("all restatement checks passed")


# ===========================================================================
# The ordering column is not restatable
# ===========================================================================
#
# `updated_at` is the business time both AUTO CDC flows sequence on. Correcting
# it would not restate a value, it would decide which payload wins - and
# `value: null` is a supported correction, so the file could remove a row's
# business time altogether. Refused at parse time, with the "not that one" error
# rather than the "no such column" one, because the column does exist.

cfg = config(
    """
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-ordering
        column: updated_at
        reason: "Trying to move the column the merge is ordered by."
        issues: ["PROJ-1"]
        value: null
    """
)
refused = problems(cfg, "untouchable_restated_column")
print("updated_at is refused as a restatement target")
print(f"   problems         : {[p.check for p in cfg.problems]}")
print(f"   corrections left : {len(cfg.corrections.entries)}")
assert refused, "the ordering column must be refused"
assert "updated_at" in refused[0].message
assert cfg.corrections.is_empty, "nothing may be corrected"
assert "updated_at" not in cfg.corrections.restated_columns
print("   PASS\n")

# `created_at` is an ordinary system column and stays correctable: nothing
# sequences on it, so it carries none of the risk above.
ok = config(
    """
    restatement_version: 1
    environment: dev
    restatements:
      - id: rst-created
        column: created_at
        reason: "A migrated issue landed with the import date as its creation date."
        issues: ["PROJ-1"]
        value: "2024-01-05T00:00:00Z"
    """
)
assert not problems(ok, "untouchable_restated_column"), [p.message for p in ok.problems]
assert "created_at" in ok.corrections.restated_columns
print("created_at is still correctable - only the ordering column is held back")
print()
print("all ordering-column checks passed")
