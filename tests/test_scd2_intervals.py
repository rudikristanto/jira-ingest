"""Every interval `silver_issue_scd2` publishes has width.

An interval of zero width is a state that was valid at no point in time. The
`as of` predicate the table exists for - `valid_from_at <= t AND (valid_to_at > t
OR valid_to_at IS NULL)` - can never return one, so it is invisible to every
query anybody writes and visible to everybody who counts versions or reads the
table raw. It is also, before this, the *normal* outcome of a configuration
boundary, which is the part that makes it worth a suite of its own.

Two things produce one, and only one of them can be seen coming:

**A window boundary in either configuration file.** `conf/<env>.yml` scopes a
mapping rule in time and `restatement/<env>.yml` scopes a correction in time,
both over `_extracted_at`. A payload that crosses either is a *re-observation* -
Jira did not change, our reading of it did - so its `updated` has not moved, and
a version dated from business time would begin at the instant the version it
closes began. `SilverConfig.state_dated_at_sql` is the answer: business time
while business time falls inside the epoch that produced the state, and
`_extracted_at` when it does not. That is row-local, so standardisation stays a
projection.

**Jira moving a tracked field without moving `updated`.** Nothing row-local can
foresee that one - it takes two payloads to see it, and the flow reads one at a
time - so the view drops what is left. Dropping is safe *because* the interval is
empty: the version before an empty one ends exactly where the version after it
begins, so the timeline is as contiguous with it gone as with it there.

What is asserted below is the **row set**, not the SQL string. The expression
alone proves nothing - it is a boundary's effect on which versions exist that
this feature is about - so the sections drive real payloads through SQLite and a
simulator of `create_auto_cdc_flow(stored_as_scd_type=2)`. SQLite stands in for
Spark only where the two agree: CASE, IN, coalesce, NULL propagation through
`>=`, and a null-skipping `greatest`.

The instants are fixed rather than relative to the wall clock, for the reason
`test_fieldmap.py` fixes its cutover: a suite whose answers change on the day a
window closes is pinning the calendar, not the configuration.
"""

import datetime as dt
import os
import sqlite3
import sys
import tempfile
import textwrap
import types

sys.path.insert(0, "src")

from jira_lakehouse.silver import restatement as R
from jira_lakehouse.silver.fieldmap import SEVERITY_ERROR, boundaries, load_field_map
from jira_lakehouse.silver.schema import build_config

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, ".."))
CONF = os.path.join(ROOT, "conf")
PIPELINE = os.path.join(ROOT, "src", "jira_lakehouse", "pipelines", "silver")

UTC = dt.UTC
DEV_MAP = load_field_map(os.path.join(CONF, "dev.yml"), "dev")

#: dev.yml's worked cutover: mobile story points came from customfield_11230
#: until this instant and from the site-wide customfield_11016 after it.
CUTOVER = dt.datetime(2026, 8, 20, tzinfo=UTC)

#: What the table published before, and what a deployment bounding nothing still
#: publishes: Jira's own stamp, with the tombstone's fallback behind it.
BUSINESS_TIME = "coalesce(updated_at, _extracted_at)"


def at(text: str) -> float:
    """One instant, as the epoch seconds the simulator compares."""
    return dt.datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp()


# ===========================================================================
# Spark, as far as one expression needs it
# ===========================================================================

_db = sqlite3.connect(":memory:")
_db.create_function(
    "try_to_timestamp",
    2,
    lambda text, _fmt: dt.datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%f%z").timestamp(),
)


def _greatest(*args):
    """Spark's `greatest`: NULL only when everything is, and never NULL-poisoned.

    The one semantic the dating expression leans on that SQLite does not share -
    its own `max(a, b)` returns NULL if *any* argument is. Getting this backwards
    is the bug the `coalesce(..., true)` in `state_dated_at_sql` exists to
    prevent, so it is spelled out here rather than trusted to the engine
    underneath the test.
    """
    real = [a for a in args if a is not None]
    return max(real) if real else None


for _arity in range(1, 9):
    _db.create_function("greatest", _arity, _greatest)

COLUMNS = ("project_key", "issue_id", "issue_key", "payload", "updated_at", "_extracted_at")


def dated(sql: str, row: dict):
    """Evaluate a dating expression for one payload, the way the flow would."""
    binds = ", ".join(f"? AS {name}" for name in COLUMNS)
    values = tuple(row.get(name) for name in COLUMNS)
    return _db.execute(f"SELECT {sql} FROM (SELECT {binds})", values).fetchone()[0]


# ===========================================================================
# `create_auto_cdc_flow(stored_as_scd_type=2)`, as far as the row set needs it
# ===========================================================================


def scd2(rows: list, sql: str, tracked: tuple) -> list:
    """The `silver_issue_scd2` states for these payloads, in order.

    The three behaviours the table's shape rests on, and nothing else: the merge
    is ordered by the sequence's leading `(_seq, _row_seq)`; a payload whose
    digest matches the open row updates it *in place*, keeping `__START_AT`,
    which is what lets a correction merge two versions; and a tombstone closes
    the open interval without inserting anything.

    Returns `(state, valid_from_at, valid_to_at)`, before the view's own filter.
    """
    live: dict = {}
    closed: list = []
    for row in sorted(rows, key=lambda r: (r["_seq"], r["_row_seq"])):
        sequence = (row["_seq"], row["_row_seq"], dated(sql, row))
        if row.get("_op") == "D":
            if row["issue_id"] in live:
                closing = live.pop(row["issue_id"])
                closing["end"] = sequence
                closed.append(closing)
            continue
        digest = tuple(row.get(column) for column in tracked)
        open_row = live.get(row["issue_id"])
        if open_row is not None and open_row["state"] == digest:
            continue  # an untracked change: the open row is updated in place
        if open_row is not None:
            open_row["end"] = sequence
            closed.append(open_row)
        live[row["issue_id"]] = {"state": digest, "start": sequence, "end": None}

    states = sorted(closed + list(live.values()), key=lambda s: s["start"])
    return [
        (state["state"], state["start"][2], state["end"][2] if state["end"] else None)
        for state in states
    ]


def published(rows: list) -> list:
    """`scd2` minus what the view drops - the empty intervals."""
    return [(s, f, t) for s, f, t in rows if t is None or t != f]


def widths(rows: list) -> list:
    return [None if t is None else t - f for _s, f, t in rows]


# ===========================================================================
# 1. Which instants a column can change its answer at
# ===========================================================================

found = boundaries(build_config(DEV_MAP).resolution, "story_points")
assert [b.at for b in found] == [CUTOVER], f"dev.yml's cutover is not a boundary: {found}"

# Scoped as narrowly as the rule that made it. The mobile rule hands over on this
# day; nothing changes in ADF, and a boundary that claimed ADF would re-date
# versions there for a migration that never touched the project.
assert found[0].projects == ("AND", "IOS"), found[0].projects
assert found[0].scope_sql == "project_key IN ('AND', 'IOS')", found[0].scope_sql

# Both ends of a window are the same event seen from either side, so a rule that
# names only `effective_until` still contributes exactly one instant - the one
# its successor would have spelled `effective_from`.
assert len(found) == 1, f"one cutover, one boundary: {found}"

# A column nothing bounds has none, which is every column in every file written
# before the keys existed.
assert boundaries(build_config(DEV_MAP).resolution, "issue_key") == ()


# ===========================================================================
# 2. A deployment that bounds nothing pays nothing
# ===========================================================================

unbounded = build_config(load_field_map(os.path.join(CONF, "uat.yml"), "uat"))
assert not unbounded.state_boundaries, unbounded.state_boundaries

# Not "equivalent to" - *identical to*. The expression the table always had, so
# the query plan of an environment with no windows and no corrections is the plan
# it had before any of this existed.
assert unbounded.state_dated_at_sql == BUSINESS_TIME, unbounded.state_dated_at_sql


# ===========================================================================
# 3. A field migration: the boundary version gets a real width
# ===========================================================================

dev = build_config(DEV_MAP)
DATED = dev.state_dated_at_sql
assert dev.state_boundaries == ((CUTOVER, "project_key IN ('AND', 'IOS')"),)


def mobile(seq, updated, extracted, points, project="IOS"):
    return {
        "_seq": seq,
        "_row_seq": 1,
        "issue_id": "10077",
        "issue_key": f"{project}-77",
        "project_key": project,
        "payload": "{}",
        "updated_at": at(updated),
        "_extracted_at": at(extracted),
        "story_points": points,
    }


# IOS-77 was last edited by a human on 12 July and is dormant after that. The
# admin did *not* copy the values across, so the two field ids disagree and the
# cutover is a genuine change in what we observed.
DORMANT = [
    mobile(1, "2026-07-12T09:00:00", "2026-07-20T02:00:00", 5.0),
    mobile(2, "2026-07-12T09:00:00", "2026-09-05T02:00:00", 8.0),
]

before = scd2(DORMANT, BUSINESS_TIME, ("story_points",))
assert widths(before) == [0.0, None], f"the case this file is about is gone: {before}"

after = scd2(DORMANT, DATED, ("story_points",))
assert after == [
    ((5.0,), at("2026-07-12T09:00:00"), at("2026-09-05T02:00:00")),
    ((8.0,), at("2026-09-05T02:00:00"), None),
], after

# Both versions survive, and the earlier one keeps the business timestamp it
# always had. Only the *new* version is re-dated, and it is dated from the run
# that read it - 5 September, not the 20 August the file names. We had not
# re-read this issue on 20 August, and a table of what we observed does not get
# to claim we had.
assert published(after) == after
assert after[0][1] == at("2026-07-12T09:00:00"), "the closing version was re-dated"
assert after[1][1] == at("2026-09-05T02:00:00"), "the new version is not dated from the run"

# The first real edit after the cutover puts business time straight back: 11:30 is
# Jira's `updated`, not the 14:00 we read it at. The floor is a comparison, not a
# replacement, so it stops applying the moment the issue moves past it.
edited = scd2(
    DORMANT + [mobile(3, "2026-09-10T11:30:00", "2026-09-10T14:00:00", 13.0)],
    DATED,
    ("story_points",),
)
assert edited[2] == ((13.0,), at("2026-09-10T11:30:00"), None), edited[2]

# An ADF issue is outside the rule's scope, so nothing about it is re-dated -
# every interval is pure business time, cutover or no cutover.
outside = scd2(
    [
        mobile(1, "2026-07-12T09:00:00", "2026-07-20T02:00:00", 5.0, project="ADF"),
        mobile(2, "2026-08-25T16:00:00", "2026-09-05T02:00:00", 8.0, project="ADF"),
    ],
    DATED,
    ("story_points",),
)
assert outside[0][2] == at("2026-08-25T16:00:00"), outside


# ===========================================================================
# 4. A correction: the same two keys, over the same column, treated the same
# ===========================================================================

CORRECTION = """
restatement_version: 1
environment: dev

restatements:
  - id: rst-1234-team-name
    column: assignee_display_name
    reason: "PROJ-1234 carried a misspelled name for weeks."
    issues: ["10234"]
    match: "Platfrom"
    value: "Platform"
    effective_until: "2026-08-24T00:00:00Z"
"""


def corrected(text: str):
    directory = tempfile.mkdtemp(prefix="jira-scd2-")
    path = os.path.join(directory, "dev.yml")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(textwrap.dedent(text))
    config = build_config(DEV_MAP, R.load(path, "dev"))
    bad = [p for p in config.problems if p.severity == SEVERITY_ERROR]
    assert not bad, [(p.check, p.message) for p in bad]
    return config


rst = corrected(CORRECTION)
RST_DATED = rst.state_dated_at_sql

# Both files contribute, and each is scoped by what it claims: the mapping rule by
# its projects, the correction by the issues it names. Neither reaches the other's
# rows.
assert rst.state_boundaries == (
    (CUTOVER, "project_key IN ('AND', 'IOS')"),
    (
        dt.datetime(2026, 8, 24, tzinfo=UTC),
        "payload IS NOT NULL AND issue_id IN ('10234')",
    ),
), rst.state_boundaries

# The value guard is deliberately *not* in the scope. Whether a row matched
# `Platfrom` depends on the value, and the value is what the boundary changes, so
# a guard either side of it would be answering a different question in each epoch.
assert "Platfrom" not in RST_DATED


def typo(seq, extracted, name):
    return {
        "_seq": seq,
        "_row_seq": 1,
        "issue_id": "10234",
        "issue_key": "PROJ-1234",
        "project_key": "PROJ",
        "payload": "{}",
        "updated_at": at("2026-07-01T08:00:00"),
        "_extracted_at": at(extracted),
        "assignee_display_name": name,
    }


# The bound is a run early: the admin actually fixed Jira on the 25th, so the
# payload read on the 24th is outside the correction *and* still carries the typo.
EARLY = [
    typo(1, "2026-08-22T02:00:00", "Platform"),  # corrected by the entry
    typo(2, "2026-08-23T02:00:00", "Platform"),  # corrected by the entry
    typo(3, "2026-08-24T02:00:00", "Platfrom"),  # window closed, Jira not yet fixed
    typo(4, "2026-08-25T02:00:00", "Platform"),  # Jira fixed
]

was = scd2(EARLY, BUSINESS_TIME, ("assignee_display_name",))
assert widths(was) == [0.0, 0.0, None], f"the mis-set bound used to vanish: {was}"

now = scd2(EARLY, RST_DATED, ("assignee_display_name",))
assert now == [
    (("Platform",), at("2026-07-01T08:00:00"), at("2026-08-24T02:00:00")),
    (("Platfrom",), at("2026-08-24T02:00:00"), at("2026-08-25T02:00:00")),
    (("Platform",), at("2026-08-25T02:00:00"), None),
], now

# The point of dating it rather than dropping it: a bound set one run early now
# leaves a visible day of `Platfrom` in the history, which is the trace somebody
# reviewing the correction can find. Empty intervals left none.
assert published(now) == now, "a mis-set bound is still invisible"

# And the healthy case is untouched. When the bound *does* match the day Jira was
# fixed, the corrected payloads and the post-fix one produce the same digest,
# `track_history_column_list` opens nothing, and the versions merge into one
# keeping the earliest `valid_from_at`. That merge is the whole feature, and
# dating a boundary must not undo it: it never opens a version, so there is no
# `__START_AT` to re-date.
ON_TIME = [
    typo(1, "2026-08-22T02:00:00", "Platform"),
    typo(2, "2026-08-23T02:00:00", "Platform"),
    typo(3, "2026-08-24T02:00:00", "Platform"),  # Jira fixed, window closed, same value
    typo(4, "2026-08-25T02:00:00", "Platform"),
]
merged = scd2(ON_TIME, RST_DATED, ("assignee_display_name",))
assert merged == [(("Platform",), at("2026-07-01T08:00:00"), None)], merged

# An issue the entry does not name keeps pure business time through the same days.
other = scd2(
    [
        dict(typo(1, "2026-08-22T02:00:00", "Ada"), issue_id="10999", issue_key="PROJ-999"),
        dict(
            typo(4, "2026-08-25T02:00:00", "Grace"),
            issue_id="10999",
            issue_key="PROJ-999",
            updated_at=at("2026-08-25T01:15:00"),
        ),
    ],
    RST_DATED,
    ("assignee_display_name",),
)
assert other[0][2] == at("2026-08-25T01:15:00"), other

# A correction on a column the digest does not read cannot open a version, so its
# bound is not a boundary and contributes no instant. `comment_count` is one of
# `SELF_MOVING_COLUMNS`, which `tracked_columns: ["*"]` leaves out. Same test, and
# the same reason, as the `info` row that says the correction will merge nothing.
untracked = corrected(
    """
    restatement_version: 1
    environment: dev

    restatements:
      - id: rst-1234-comment-count
        column: comment_count
        reason: "Three comments were deleted with the spam sweep."
        issues: ["10234"]
        value: 4
        effective_until: "2026-08-24T00:00:00Z"
    """
)
assert untracked.restated_columns == ("comment_count",), untracked.restated_columns
assert untracked.state_boundaries == ((CUTOVER, "project_key IN ('AND', 'IOS')"),), (
    untracked.state_boundaries
)


# ===========================================================================
# 5. The tie nothing row-local can foresee
# ===========================================================================


def moved(seq, updated, extracted, status):
    return {
        "_seq": seq,
        "_row_seq": 1,
        "issue_id": "10088",
        "issue_key": "ADF-88",
        "project_key": "ADF",
        "payload": "{}",
        "updated_at": at(updated),
        "_extracted_at": at(extracted),
        "status_name": status,
    }


# Jira moved a tracked field without moving `updated` - a board tool, a bulk
# script, one of the field types that does not bump the stamp. Two payloads are
# needed to see it and the flow reads one at a time, so no expression can date
# around this one.
SILENT = [
    moved(1, "2026-03-01T09:00:00", "2026-03-03T09:30:00", "To Do"),
    moved(2, "2026-03-03T09:00:00", "2026-03-03T10:00:00", "In Progress"),
    moved(3, "2026-03-03T09:00:00", "2026-03-03T11:00:00", "Done"),
]
raw = scd2(SILENT, DATED, ("status_name",))
assert widths(raw)[1] == 0.0, f"the residual case is gone: {raw}"

visible = published(raw)
assert [state for state, _f, _t in visible] == [("To Do",), ("Done",)], visible

# Contiguous with the empty one gone, which is why dropping it is safe: the
# version before an empty interval ends exactly where the version after it
# begins, because both are the same instant.
assert visible[0][2] == visible[1][1], visible


# ===========================================================================
# 6. What must still be reported
# ===========================================================================

# The overlap the tombstone heal can produce: a stale search hit landing behind a
# newer payload closes a version with an `updated` from before it began. That is a
# *negative* interval, not an empty one, and it is the one thing
# `interval_is_ordered` exists to report - so the filter must not swallow it on
# its way past.
STALE = [
    moved(1, "2026-03-05T09:00:00", "2026-03-06T02:00:00", "In Progress"),
    moved(2, "2026-03-02T14:00:00", "2026-03-07T02:00:00", "To Do"),
]
negative = published(scd2(STALE, DATED, ("status_name",)))
assert widths(negative)[0] < 0, f"the negative interval was filtered away: {negative}"

# A tombstone still closes the interval at the instant we learned of the delete,
# and the heal behind it still reopens one. Neither is affected by the dating: a
# tombstone carries no `updated`, so its business time is `_extracted_at`, which
# is at or after every boundary that could floor it.
TOMBSTONE = [
    moved(1, "2026-03-01T09:00:00", "2026-03-03T09:30:00", "To Do"),
    dict(
        moved(2, "2026-03-01T09:00:00", "2026-03-04T02:00:00", None),
        _op="D",
        updated_at=None,
    ),
    moved(3, "2026-03-02T14:00:00", "2026-03-05T02:00:00", "In Progress"),
]
healed = published(scd2(TOMBSTONE, DATED, ("status_name",)))
assert healed[0][2] == at("2026-03-04T02:00:00"), healed
assert healed[1] == (("In Progress",), at("2026-03-02T14:00:00"), None), healed


# ===========================================================================
# 7. The pipeline actually wires it up
# ===========================================================================


class Column:
    """`col()` / `expr()`, as far as `struct(...)` and `.alias(...)` need them."""

    def __init__(self, tag):
        self.tag = tag

    def alias(self, name):
        return Column(("alias", name, self.tag))


class Frame:
    """A DataFrame that records the one call the last section asks about."""

    def __init__(self):
        self.filters: list = []

    def selectExpr(self, *exprs):  # the Spark spelling, not ours
        return self

    def where(self, condition):
        self.filters.append(condition)
        return self

    def table(self, _name):
        return self

    def __getattr__(self, _name):
        return lambda *a, **k: self


def load_issue_tables():
    """Execute the real pipeline module against stubs, and keep what it declared."""
    flows: list = []
    expectations: dict = {}
    bodies: dict = {}

    def expect(name, condition):
        expectations[name] = condition
        return lambda fn: fn

    def declare(**kw):
        def keep(fn):
            bodies[kw.get("name")] = fn
            return fn

        return keep

    pipelines = types.ModuleType("pyspark.pipelines")
    pipelines.temporary_view = declare
    pipelines.materialized_view = declare
    pipelines.table = declare
    pipelines.expect = expect
    pipelines.expect_or_drop = lambda *a, **k: (lambda fn: fn)
    pipelines.expect_or_fail = lambda *a, **k: (lambda fn: fn)
    pipelines.create_streaming_table = lambda **kw: None
    pipelines.create_auto_cdc_flow = lambda **kw: flows.append(kw)

    functions = types.ModuleType("pyspark.sql.functions")
    functions.col = lambda name: Column(("col", name))
    functions.expr = lambda sql: Column(("expr", sql))
    functions.struct = lambda *fields: Column(("struct", tuple(f.tag for f in fields)))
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

    settings = {
        "jira.field_map_env": "dev",
        "jira.field_map_path": CONF,
        "jira.landing_root": "/Volumes/main/bronze/jira_raw",
    }
    frame = Frame()
    spark = types.SimpleNamespace(
        conf=types.SimpleNamespace(get=lambda key, default=None: settings.get(key, default)),
        read=frame,
        readStream=frame,
    )
    module = os.path.join(PIPELINE, "10_issue_tables.py")
    namespace = {"__name__": "issue_tables", "__file__": module, "spark": spark}
    with open(module, encoding="utf-8") as fh:
        exec(compile(fh.read(), module, "exec"), namespace)  # noqa: S102
    return namespace, flows, frame, expectations, bodies


namespace, flows, frame, expectations, bodies = load_issue_tables()
CFG = namespace["CFG"]

# The SCD2 flow's sequence carries the dating expression in its trailing field -
# and only there. Landing order still leads and still decides the merge, because
# a payload's own `updated` cannot say which of two payloads we saw last.
scd2_flow = next(flow for flow in flows if flow.get("stored_as_scd_type") == 2)
_kind, fields = scd2_flow["sequence_by"].tag
assert [field[2] for field in fields[:2]] == [("col", "_seq"), ("col", "_row_seq")], fields
assert fields[2] == ("alias", "at", ("expr", CFG.state_dated_at_sql)), fields[2]

# The SCD1 flow is untouched: it publishes no interval, so landing order alone is
# the whole question and there is nothing there for a boundary to date.
scd1_flow = next(flow for flow in flows if flow.get("stored_as_scd_type") == 1)
_kind, fields = scd1_flow["sequence_by"].tag
assert fields == (("col", "_seq"), ("col", "_row_seq")), fields

# The view drops what is left, on equality rather than on order, so the negative
# interval in section 6 goes past it and into the expectation below.
bodies["silver_issue_scd2"]()
assert frame.filters == ["valid_to_at IS NULL OR valid_to_at <> valid_from_at"], frame.filters

# ...which now means one thing rather than two.
ordered = expectations["interval_is_ordered"]
assert ordered == "valid_to_at IS NULL OR valid_to_at > valid_from_at", ordered

# And the sequence's own null check tests the expression it guards, not the
# `coalesce` that used to be all of it.
assert expectations["state_is_dated"] == f"{CFG.state_dated_at_sql} IS NOT NULL"

print("scd2 intervals: every published interval has width")
