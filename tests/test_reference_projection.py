"""Checks on the 22 dimension projections, with no Spark and no Databricks.

`jira_lakehouse.silver.reference` is an ordinary importable module - it holds
column lists, not DataFrame code - so this needs no stubbing at all. That is the
reason it lives in the wheel rather than beside the pipeline sources: these are
the checks that catch what actually breaks here, an entity added to specs.py and
forgotten, a copy-pasted column alias, an unbalanced paren in a hand-written SQL
string, or a fan-out stamp read on a table that has no such stamp.

What it deliberately does not check: whether the VARIANT paths match Jira's
payloads. Only a query against `bronze_*` can settle that - see docs/local-dev.md.
"""

import sys

sys.path.insert(0, "src")

from jira_lakehouse.silver import reference as R
from jira_lakehouse.specs import SPECS

PUBLISHED = list(R.PUBLISHED_ENTITIES)

# Which stamps the extractor actually writes, derived from the registry rather
# than hand-maintained, so it cannot drift from specs.py. A plausible driver row
# is enough: fanout_stamp only reads keys off it to build the stamp dict.
DRIVER = {
    "id": 1,
    "groupId": "g1",
    "name": "n",
    "location": {"projectId": 10, "projectKey": "ABC"},
    "_projectId": "10",
    "_roleId": "3",
}
STAMPS = {s.entity: set(s.fanout_stamp(DRIVER)) for s in SPECS if s.fanout_stamp}

registry = R.REFERENCE

# --- one projection per published entity, none of them generic ------------
generic = [e for e in PUBLISHED if e not in registry]
assert not generic, f"no entity-specific projection for {generic}"
print("reference projections:", len(registry), "| still on the generic shape: none")

# `projection()` is what 30_dimensions.py calls, so check both of its branches
# rather than only the dict behind it.
cols, note = R.projection("projects")
assert cols is registry["projects"] and note == ""
cols, note = R.projection("something_new")
assert cols is R.GENERIC_COLS and note == R.GENERIC_NOTE, (
    "an entity with no projection must degrade to the generic shape, not vanish"
)

# --- every projection is well-formed --------------------------------------


def balanced(sql: str) -> bool:
    """Parens balanced outside of string literals."""
    depth, quote = 0, None
    for char in sql:
        if quote:
            if char == quote:
                quote = None
        elif char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                return False
    return depth == 0 and quote is None


for entity, cols in [*registry.items(), ("<generic>", R.GENERIC_COLS)]:
    assert cols[-4:] == R.TAIL, f"{entity}: projection must end with TAIL"

    aliases = []
    for col in cols[:-4]:
        assert balanced(col), f"{entity}: unbalanced parens in {col!r}"
        _, sep, alias = col.rpartition(" AS ")
        assert sep, f"{entity}: no explicit alias in {col!r}"
        aliases.append(alias.strip())

    dupes = sorted({a for a in aliases if aliases.count(a) > 1})
    assert not dupes, f"{entity}: duplicate output column {dupes}"
    # The first column is always the natural key, off _key.
    assert cols[0].startswith("_key "), f"{entity}: first column must be _key"
    assert len(aliases) >= 3, f"{entity}: suspiciously thin projection"

for entity, cols in registry.items():
    alias = cols[0].rpartition(" AS ")[2].strip()
    assert alias.endswith(("_id", "_key")), f"{entity}: {alias} is not a key name"

print("all", len(registry), "projections: keyed, balanced, aliased, unique")

# --- keys stay STRING ------------------------------------------------------
# The issue tables carry every foreign key as a string (schema._v defaults to
# 'string'), and seven of the 22 reference keys are not numbers at all -
# 'customfield_10014', 'BROWSE_PROJECTS', an accountId, and three composites
# built from fan-out stamps. Typing any key as BIGINT here puts a cast in every
# query that joins a dimension to the spine, and a cast that silently yields NULL
# on the non-numeric ones.
for entity, cols in registry.items():
    for col in cols[:-4]:
        _, _, alias = col.rpartition(" AS ")
        alias = alias.strip()
        if not alias.endswith(("_id", "_key")):
            continue
        numeric = ("'bigint'", "'int'", "AS BIGINT", "AS INT")
        offender = next((n for n in numeric if n in col), None)
        assert offender is None, (
            f"{entity}.{alias} is typed {offender} - reference keys stay STRING to "
            f"match the issue tables; cast in gold instead. See the docstring."
        )

# The same rule, from the other end: the natural key is always _key, uncast.
for entity, cols in registry.items():
    assert cols[0].startswith("_key "), f"{entity}: key column is not a bare _key"

print("all key columns are uncast STRING")

# --- fan-out stamps are only read where the extractor writes them ---------
# Reading payload:_projectId on an entity with no fanout_stamp is the bug the
# old generic projection had on eighteen tables: a column that is NULL forever.
for entity, cols in registry.items():
    sql = " ".join(cols)
    for stamp in ("_projectId", "_projectKey", "_boardId", "_roleId", "_groupId",
                  "_groupName", "_schemeId"):
        if f"$.{stamp}'" in sql:
            written = STAMPS.get(entity, set())
            assert stamp in written, (
                f"{entity} reads the {stamp} stamp, but its FullSpec does not write it "
                f"(writes: {sorted(written) or 'nothing'}) - the column would be NULL forever"
            )
print("stamp reads match the fanout_stamp each spec writes")

# --- and every stamp the extractor bothers to write is surfaced -----------
for entity, written in STAMPS.items():
    if entity.startswith("_"):
        continue
    sql = " ".join(registry[entity])
    unread = [s for s in written if f"$.{s}'" not in sql]
    # project_components and version carry the parent id on the payload too, so
    # the stamp is corroborating rather than the only route.
    assert not unread or entity in {"project_components", "version", "security_level"}, (
        f"{entity}: extractor stamps {unread} that the projection never reads"
    )
print("stamps written by the extractor are surfaced")

# --- what the sprints view needs from the projection ----------------------
# 30_dimensions.py collapses (sprint, board) to one row per sprint by preferring
# the row whose board is the origin board. Both columns have to exist for that,
# and neither is named anywhere the pipeline module could fail loudly about.
sprint_aliases = {c.rpartition(" AS ")[2].strip() for c in registry["sprints"]}
assert {"sprint_id", "board_id", "origin_board_id"} <= sprint_aliases, (
    "silver_sprints de-duplicates on board_id vs origin_board_id; the projection "
    "must publish both, or every sprint falls back to an arbitrary board"
)
print("sprints publishes the columns its de-duplication needs")

# --- an entity retired from specs.py must fail loudly ---------------------
# The check runs at import, so provoking it means re-running the module body with
# an entity specs.py does not have.
source = open(R.__file__, encoding="utf-8").read()  # noqa: SIM115
# `__package__` so the module's own relative imports still resolve outside a real
# import: `from ..specs import SPECS` is relative to jira_lakehouse.silver.
namespace: dict = {
    "__name__": "jira_lakehouse.silver._orphan_probe",
    "__package__": "jira_lakehouse.silver",
}
try:
    exec(  # noqa: S102
        source.replace(
            'REFERENCE: dict[str, list[str]] = {',
            'REFERENCE: dict[str, list[str]] = {\n    "gone_from_specs": [],',
            1,
        ),
        namespace,
    )
except ValueError as exc:
    assert "gone_from_specs" in str(exc), exc
    assert "no longer extracts" in str(exc), "the message must say what to delete"
    print("orphan projection raises at import OK")
else:
    raise AssertionError("an orphan REFERENCE entry should raise")
