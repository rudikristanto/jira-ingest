"""The custom-field mapping contract: `conf/<env>.yml`.

Pure Python, no Spark and no Jira. What is worth testing here is not that YAML
parses - it is the three precedence rules, because they are the part somebody
will trip over when they add a project-specific field six months from now, and
because getting them wrong produces a *plausible* wrong answer rather than an
error: a story-point column quietly full of NULLs, or full of T-shirt sizes
coerced to double.

The second half checks the shipped files against each other. The entire premise
of the design is that the canonical names are identical across environments and
only the field ids differ; a name that exists in `prd.yml` and not in `uat.yml`
is a column that appears and disappears with the deploy target.
"""

import os
import sys
import tempfile

sys.path.insert(0, "src")

from jira_lakehouse.silver.fieldmap import (
    SEVERITY_ERROR,
    SEVERITY_INFO,
    SEVERITY_WARNING,
    load_field_map,
    referenced_field_ids,
    resolve,
    resolve_field_map_path,
)
from jira_lakehouse.silver.schema import (
    CHANGELOG_COMPUTED_COLUMNS,
    CHANGELOG_DERIVED_COLUMNS,
    CHANGELOG_IMMUTABLE_COLUMNS,
    CHANGELOG_OMITTED_COLUMNS,
    CHANGELOG_UNTRACKABLE_COLUMNS,
    PAYLOAD_COLUMN,
    SYSTEM_CHANGELOG_SOURCES,
    SYSTEM_COLUMN_NAMES,
    build_config,
    changelog_field_id_sql,
)

HERE = os.path.dirname(os.path.abspath(__file__))
CONF = os.path.abspath(os.path.join(HERE, "..", "conf"))
ENVIRONMENTS = ("dev", "uat", "prd")


def write(text: str, name: str = "test.yml") -> str:
    """A mapping file on disk, since that is what the loader takes."""
    directory = tempfile.mkdtemp(prefix="jira-fieldmap-")
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)
    return path


def problems(config, check: str) -> list:
    return [p for p in config.problems if p.check == check]


# ===========================================================================
# The shipped files
# ===========================================================================

MAPS = {env: load_field_map(os.path.join(CONF, f"{env}.yml"), env) for env in ENVIRONMENTS}
CONFIGS = {env: build_config(field_map) for env, field_map in MAPS.items()}

# The premise: same names everywhere, different ids everywhere.
names = {env: tuple(f.name for f in m.fields) for env, m in MAPS.items()}
assert len(set(names.values())) == 1, (
    "the environments declare different canonical fields, which is the problem this "
    f"design exists to prevent: {names}"
)
types = {env: {f.name: f.type for f in m.fields} for env, m in MAPS.items()}
assert len({tuple(sorted(t.items())) for t in types.values()}) == 1, (
    f"a canonical field has a different type per environment: {types}"
)

ids = {
    env: {s.field_id for f in m.fields for s in f.sources} for env, m in MAPS.items()
}
for first in ENVIRONMENTS:
    for second in ENVIRONMENTS:
        if first < second:
            assert not (ids[first] & ids[second]), (
                f"{first}.yml and {second}.yml share field ids {ids[first] & ids[second]}. "
                "Custom field numbers are per-site, so a shared id is almost always a "
                "file that was copied and not re-checked."
            )

# The files declare which environment they are for, and the loader cross-checks
# it - running prd.yml against UAT is the failure mode with no other symptom.
for env, field_map in MAPS.items():
    assert field_map.environment == env
    assert field_map.version >= 1, f"{env}.yml has no mapping_version"
mismatched = load_field_map(os.path.join(CONF, "prd.yml"), "uat")
assert [p.check for p in mismatched.problems if p.check == "environment_mismatch"]
print("conf files agree on names and types, disagree on ids, and know their own name")

# No shipped file has an error in it. This is the check that fails when somebody
# edits a conf file and mistypes a type or an extract path.
for env, config in CONFIGS.items():
    errors = [p for p in config.problems if p.severity == SEVERITY_ERROR]
    assert not errors, f"conf/{env}.yml has errors: {[(p.check, p.message) for p in errors]}"
print("conf files resolve cleanly:", ", ".join(f"{e} v{MAPS[e].version}" for e in ENVIRONMENTS))


# ===========================================================================
# Rule 1: a named project beats `*`
# ===========================================================================

dev = CONFIGS["dev"]
column = dict(dev.canonical_columns)

story_points = column["story_points"]
assert "customfield_11230" in story_points, "the mobile override did not reach the column"
assert "'AND', 'IOS'" in story_points or "'IOS', 'AND'" in story_points
assert story_points.endswith("ELSE try_variant_get(payload, '$.fields.customfield_11016', "
                            "'double') END"), (
    f"the '*' rule is not the fallback: {story_points}"
)

# The named projects and the site rule are one expression, not a join, so the
# standardisation stays a projection over the payload.
assert "project_key IN" in story_points
assert "JOIN" not in story_points.upper()
print("rule 1: a named project overrides the site-wide rule, inline")


# ===========================================================================
# Rule 2: a named project beats *another field's* `*`
# ===========================================================================

# customfield_11016 is story points everywhere except OPS, where it holds a
# T-shirt size. story_points must be NULL there rather than parsing 'XL' to
# double, and tshirt_size must be the one that reads it.
assert "WHEN project_key IN ('OPS') THEN CAST(NULL AS DOUBLE)" in story_points, (
    f"story_points is not shadowed in OPS: {story_points}"
)
assert "customfield_11016" in column["tshirt_size"]
assert dev.resolution.shadowed["story_points"] == {"OPS": "tshirt_size"}
assert dev.resolution.source_for("story_points", "OPS") is None
assert dev.resolution.source_for("story_points", "IOS").field_id == "customfield_11230"
assert dev.resolution.source_for("story_points", "PAY").field_id == "customfield_11016"

# And it says so out loud, because "story_points is NULL in OPS" is otherwise
# indistinguishable from a broken mapping.
shadow = problems(dev, "shadowed_by_project_rule")
assert len(shadow) == 1 and shadow[0].severity == SEVERITY_INFO
assert shadow[0].canonical_name == "story_points" and shadow[0].project_key == "OPS"
assert "tshirt_size" in shadow[0].message
print("rule 2: a named claim shadows another field's site rule, and reports it")


# ===========================================================================
# Rule 3: two names may share a field id if they read different parts of it
# ===========================================================================

assert "customfield_11020" in column["sprint_ids"]
assert "customfield_11020" in column["sprint_names"]
assert "'$.id'" in column["sprint_ids"] and "'$.name'" in column["sprint_names"]
assert not dev.resolution.shadowed.get("sprint_ids"), "complementary reads were treated as a clash"
assert not problems(dev, "ambiguous_claim"), "complementary reads were reported as ambiguous"

# The same two names reading the *same* sub-path is a different matter.
clash = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
canonical_fields:
  - name: alpha
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
  - name: beta
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
ambiguous = problems(clash, "ambiguous_claim")
assert len(ambiguous) == 1 and ambiguous[0].severity == SEVERITY_WARNING
assert "alpha" in ambiguous[0].message and "beta" in ambiguous[0].message
# Both columns still resolve: the outcome is well defined, just probably a typo.
assert "customfield_1" in dict(clash.canonical_columns)["alpha"]
assert "customfield_1" in dict(clash.canonical_columns)["beta"]
print("rule 3: different sub-paths coexist, the same sub-path is flagged")


# ===========================================================================
# The extract grammar
# ===========================================================================

grammar = build_config(
    load_field_map(
        write(
            """
mapping_version: 2
canonical_fields:
  - name: plain
    type: double
    sources: [{projects: ["*"], field_id: customfield_1}]
  - name: nested
    type: string
    sources: [{projects: ["*"], field_id: customfield_2, extract: "$.value"}]
  - name: deep
    type: string
    sources: [{projects: ["*"], field_id: customfield_3, extract: "$.child.value"}]
  - name: whole_array
    type: array<string>
    sources: [{projects: ["*"], field_id: customfield_4}]
  - name: plucked
    type: array<bigint>
    sources: [{projects: ["*"], field_id: customfield_5, extract: "$[*].id"}]
  - name: day
    type: date
    sources: [{projects: ["*"], field_id: customfield_6}]
  - name: instant
    type: timestamp
    sources: [{projects: ["*"], field_id: customfield_7}]
  - name: bad_type
    type: struct<a:int>
    sources: [{projects: ["*"], field_id: customfield_8}]
  - name: bad_extract
    type: string
    sources: [{projects: ["*"], field_id: customfield_9, extract: "$..value[?(@.x)]"}]
  - name: scalar_over_array
    type: string
    sources: [{projects: ["*"], field_id: customfield_10, extract: "$[*].id"}]
"""
        )
    )
)
g = dict(grammar.canonical_columns)
assert g["plain"] == "try_variant_get(payload, '$.fields.customfield_1', 'double')"
assert g["nested"] == "try_variant_get(payload, '$.fields.customfield_2.value', 'string')"
assert g["deep"] == "try_variant_get(payload, '$.fields.customfield_3.child.value', 'string')"
assert g["whole_array"] == "try_variant_get(payload, '$.fields.customfield_4', 'array<string>')"
# An array pluck drops elements with no such key rather than leaving NULL holes.
assert g["plucked"] == (
    "filter(transform(try_variant_get(payload, '$.fields.customfield_5', 'array<variant>'), "
    "x -> try_variant_get(x, '$.id', 'bigint')), v -> v IS NOT NULL)"
)
# A date is never widened to a timestamp; a timestamp keeps Jira's offset.
assert g["day"] == "try_to_date(try_variant_get(payload, '$.fields.customfield_6', 'string'))"
assert "SSSZ" in g["instant"] and "coalesce(" in g["instant"]

# Bad configuration degrades to a typed NULL column and a reported error, never
# to a missing column - a query written against silver keeps parsing.
assert g["bad_type"] == "CAST(NULL AS STRING)"
assert problems(grammar, "unsupported_type")[0].severity == SEVERITY_ERROR
assert g["bad_extract"] == "CAST(NULL AS STRING)"
assert problems(grammar, "unsupported_extract")[0].severity == SEVERITY_ERROR
assert problems(grammar, "extract_returns_array")[0].canonical_name == "scalar_over_array"
print("extract grammar: 7 supported forms, 3 rejections, all still publishing a column")


# ===========================================================================
# Which field ids the mapping claims
# ===========================================================================

# Drives the `unknown_field_id` and `unmapped_common_field` checks in
# 00_field_map.py: an id the mapping never mentions is a candidate to standardise,
# and an id it does mention had better exist on the site.
referenced = referenced_field_ids(resolve(MAPS["dev"]))
for claimed in ("customfield_11016", "customfield_11020", "customfield_11500"):
    assert claimed in referenced, f"{claimed} backs a canonical column"
# Both halves of a claim count: the site-wide rule and the project override.
assert "customfield_11230" in referenced, "the IOS/AND override id was not counted"
assert referenced == sorted(set(referenced)), "referenced ids are sorted and unique"
assert not any(f.startswith("customfield_9") for f in referenced), (
    "an id no rule names was reported as claimed"
)
print("referenced field ids cover every site-wide and project-scoped claim")


# ===========================================================================
# scd2.tracked_columns
# ===========================================================================

# The default tracks every standardised column, and deliberately not the verbatim
# payload, which moves whenever any field on the issue does.
assert dev.field_map.tracks_everything
assert set(dev.tracked_columns) == set(SYSTEM_COLUMN_NAMES) | set(dev.canonical_names)
assert PAYLOAD_COLUMN not in dev.tracked_columns

narrow = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
scd2:
  tracked_columns: [status_name, story_points, payload, not_a_column]
canonical_fields:
  - name: story_points
    type: double
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
assert narrow.tracked_columns == ("status_name", "story_points")
assert problems(narrow, "unknown_tracked_column")[0].canonical_name == "not_a_column"
# `payload` gets its own message: it is a real column, just not a trackable one.
untrackable = problems(narrow, "untrackable_column")
assert untrackable and "every field Jira returned" in untrackable[0].message

# A tracked list where nothing resolves falls back to everything. Hashing an
# empty column list would collapse every issue to one SCD2 row and look correct.
empty = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
scd2:
  tracked_columns: [nonsense]
canonical_fields:
  - name: alpha
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
assert set(empty.tracked_columns) == set(SYSTEM_COLUMN_NAMES) | {"alpha"}
assert problems(empty, "empty_tracked_columns")[0].severity == SEVERITY_WARNING

# The hash is what decides "a distinct state". Arrays are sorted first, so Jira
# handing the same sprint list back in a different order is not a new version.
digest = narrow.state_hash_sql
assert digest.startswith("sha2(concat_ws(") and digest.endswith(", 256)")
assert "CAST(status_name AS STRING)" in digest
assert "array_sort(labels)" in dev.state_hash_sql, "an array column is hashed unsorted"
assert "coalesce(" in digest, "NULL and empty string would hash alike"
print("tracked columns: '*' expands, names are validated, arrays hash order-free")


# ===========================================================================
# The changelog-derived issue table
# ===========================================================================

# Every system column is accounted for exactly once - replayed, omitted,
# immutable, derived or computed. `schema.py` raises on import if not, so
# importing it at all is most of this check; what is asserted here is that the
# five groups partition the column set rather than merely covering it, because a
# column claimed twice resolves to whichever branch the pipeline reaches first.
GROUPS = {
    "sourced": {s.column for s in SYSTEM_CHANGELOG_SOURCES},
    "omitted": set(CHANGELOG_OMITTED_COLUMNS) - {PAYLOAD_COLUMN},
    "immutable": set(CHANGELOG_IMMUTABLE_COLUMNS),
    "derived": set(CHANGELOG_DERIVED_COLUMNS),
    "computed": set(CHANGELOG_COMPUTED_COLUMNS),
}
covered = set()
for group, columns in GROUPS.items():
    overlap = covered & columns
    assert not overlap, f"{group} also claims {overlap}"
    covered |= columns
assert covered == set(SYSTEM_COLUMN_NAMES), (
    f"unaccounted system columns: {set(SYSTEM_COLUMN_NAMES) ^ covered}"
)

# The published set is the SCD2 one minus what Jira keeps no history for. The
# order matters as much as the membership: the whole point of dropping columns
# rather than NULLing them is that a query moved across from silver_issue_scd2
# either works or names a column that is not there.
published = dev.changelog_columns
assert PAYLOAD_COLUMN not in published, "the verbatim payload cannot be reconstructed"
for absent in ("comment_count", "watch_count", "vote_count", "subtask_count",
               "project_name", "aggregate_time_spent_seconds"):
    assert absent not in published, f"{absent} has no changelog history to replay"
assert published == tuple(
    c for c in dev.standard_columns if c not in CHANGELOG_OMITTED_COLUMNS
), "the changelog table reordered the columns"

# Nothing is published without a way to fill it. For dev every column is either
# replayed or one of the four small explicit groups, so the fall-through list -
# which carries the anchor's value, correct only for a column that never moves -
# must be empty.
accounted = (
    set(dev.changelog_recovered_columns)
    | set(CHANGELOG_IMMUTABLE_COLUMNS)
    | set(CHANGELOG_DERIVED_COLUMNS)
    | set(CHANGELOG_COMPUTED_COLUMNS)
)
assert not set(published) - accounted, f"nothing fills {set(published) - accounted}"

# Both halves of a Jira item become columns, and the id half is chosen by the
# same `extract` that chooses it on the payload: sprint_ids reads $[*].id and so
# wants the item's `to`, sprint_names reads $[*].name and wants `toString`.
side = {s.column: s.side for s in dev.changelog_site_sources}
assert side["status_id"] == "id" and side["status_name"] == "text"
assert side["sprint_ids"] == "id" and side["sprint_names"] == "text"
# The time fields carry raw seconds in from/to and '1d 2h' in the *String pair.
assert side["time_spent_seconds"] == "id"

# Only the multi-value system fields are folded; a multi-value *custom* field is
# logged as one comma-separated string, so it is an ordinary lookup with a split.
mode = {s.column: s.mode for s in dev.changelog_site_sources}
assert mode["component_ids"] == "set" and mode["fix_version_names"] == "set"
assert mode["sprint_ids"] == "scalar", "a custom multi-value field is not add/remove"
assert mode["labels"] == "scalar", "labels are logged as one space-separated list"

# Shadowing has to reach the replay too, or an OPS T-shirt size gets parsed into
# story_points as a double. The project rules *replace* the site rule for their
# (project, field id) rather than adding to it - see changelog_project_sources.
overrides = {(p, s.field_id): s.column for p, s in dev.changelog_project_sources}
assert overrides[("OPS", "customfield_11016")] == "tshirt_size"
assert overrides[("IOS", "customfield_11230")] == "story_points"
assert ("OPS", "customfield_11016") in overrides and not any(
    s.column == "story_points" and s.field_id == "customfield_11016"
    for p, s in dev.changelog_project_sources if p == "OPS"
)

# Recovered values are display text, so every cast is a `try_`: a date Jira
# rendered in the site's locale becomes NULL, never a wrong date.
typed = {s.column: s.typed_sql("x") for s in dev.changelog_site_sources}
assert typed["due_date"] == "try_to_date(x)"
assert typed["story_points"] == "try_cast(x AS DOUBLE)"
assert typed["time_spent_seconds"] == "try_cast(x AS BIGINT)"
assert typed["status_name"] == "x", "a string column needs no cast"
assert "split(x, ',')" in typed["sprint_ids"] and "BIGINT" in typed["sprint_ids"]
assert "split(coalesce(x, ''), ' ')" in typed["labels"], "labels are space separated"

# Jira leaves `fieldId` off the item a project move produces, and that item is
# the only record of an issue being renamed.
fallback = changelog_field_id_sql("field_id", "field_name")
assert fallback.startswith("coalesce(field_id, CASE lower(trim(field_name))")
assert "WHEN 'key' THEN 'Key'" in fallback

# One setting, two tables. `*` resolves to every column *this* table publishes -
# minus `updated_at`, which moves on every single changelog entry and would put a
# version on all of them.
assert dev.field_map.tracks_everything
assert set(dev.changelog_tracked_columns) == set(published) - set(
    CHANGELOG_UNTRACKABLE_COLUMNS
)
assert "updated_at" not in dev.changelog_tracked_columns
assert "status_id" in dev.changelog_tracked_columns
assert dev.changelog_state_hash_sql.startswith("sha2(concat_ws(")
assert "array_sort(labels)" in dev.changelog_state_hash_sql, "an array hashed unsorted"

# A column that is *derived* rather than replayed can be tracked on its own, and
# this is the case that decides how the version boundary is implemented. No
# changelog item is ever named `status_category_key` - the category moves because
# the status did, and it is `status_id` Jira logs - so a boundary tested against
# the names the changelog used would match nothing here and publish one row per
# issue, which looks exactly like a working table. The boundary is the digest
# instead, so what matters is that the derived column is in it.
derived_only = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
scd2:
  tracked_columns: [status_category_key]
canonical_fields:
  - name: alpha
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
assert derived_only.changelog_tracked_columns == ("status_category_key",)
assert "status_category_key" in CHANGELOG_DERIVED_COLUMNS
assert "CAST(status_category_key AS STRING)" in derived_only.changelog_state_hash_sql
assert not problems(derived_only, "unreconstructible_tracked_column"), (
    "a derived column is reconstructible - it follows the id it is derived from"
)

# An explicit list is shared with the SCD2 table, so it will name columns this
# one cannot honour. That is reported, not treated as an error - it is a
# perfectly good SCD2 tracked column.
shared = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
scd2:
  tracked_columns: [status_name, comment_count, updated_at, story_points]
canonical_fields:
  - name: story_points
    type: double
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
assert shared.tracked_columns == ("status_name", "comment_count", "updated_at", "story_points")
assert shared.changelog_tracked_columns == ("status_name", "story_points")
no_history = problems(shared, "unreconstructible_tracked_column")
assert no_history and no_history[0].canonical_name == "comment_count"
assert no_history[0].severity == SEVERITY_INFO, "a valid SCD2 column is not an error here"
untrackable = problems(shared, "untrackable_changelog_column")
assert untrackable and untrackable[0].canonical_name == "updated_at"
assert untrackable[0].severity == SEVERITY_INFO

# And a list where nothing survives the narrowing falls back to everything, for
# the same reason the SCD2 one does: a history keyed on nothing collapses every
# issue to one row and looks like it is working.
nothing_left = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
scd2:
  tracked_columns: [comment_count, vote_count]
canonical_fields:
  - name: alpha
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
assert set(nothing_left.changelog_tracked_columns) == set(
    nothing_left.changelog_trackable_columns
)
assert problems(nothing_left, "empty_changelog_tracked_columns")[0].severity == SEVERITY_WARNING
print(
    "changelog table:", len(published), "columns published,",
    len(dev.changelog_recovered_columns), "replayed,",
    len(dev.changelog_tracked_columns), "tracked",
)


# ===========================================================================
# The multi-value fold
# ===========================================================================

# `components` and friends are logged one element at a time, so they cannot be
# looked up - only folded. This mirrors `set_value_sql` in
# pipelines/silver/15_issue_scd2_changelog.py: un-apply every item backwards
# from the current value to recover the starting set, then re-apply forwards.


def _backwards(events, anchor):
    state = set(anchor)
    for element, is_add in reversed(events):
        state = (state - {element}) if is_add else (state | {element})
    return state


def _forwards(prefix, initial):
    state = set(initial)
    for element, is_add in prefix:
        state = (state | {element}) if is_add else (state - {element})
    return state


def replay(anchor, events):
    """Every state the set passed through: before the first item, then after each."""
    initial = _backwards(events, anchor)
    return [initial] + [_forwards(events[: n + 1], initial) for n in range(len(events))]


assert replay({"A"}, [("A", True)]) == [set(), {"A"}]
assert replay(set(), [("A", False)]) == [{"A"}, set()]

# The case that rules out set algebra, and the reason this is a fold. An element
# added and then removed *after* the instant being asked about cancels out under
# union/except, so the naive "anchor minus later adds plus later removes" reports
# B as present at a time it had not been added yet.
churn = replay({"A"}, [("B", True), ("B", False)])
assert churn == [{"A"}, {"A", "B"}, {"A"}], churn
naive = ({"A"} - {"B"}) | {"B"}
assert naive == {"A", "B"} and naive != churn[0], "set algebra was supposed to be wrong here"

# An element removed and re-added still resolves to "present at the start".
assert replay({"A"}, [("A", False), ("A", True)]) == [{"A"}, set(), {"A"}]
print("multi-value fold: ordered replay, where set algebra gives the wrong answer")


# ===========================================================================
# Structural failures
# ===========================================================================

duplicates = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
canonical_fields:
  - name: alpha
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
  - name: alpha
    type: double
    sources: [{projects: ["*"], field_id: customfield_2}]
  - name: Not-Snake-Case
    type: string
    sources: [{projects: ["*"], field_id: customfield_3}]
  - name: no_sources
    type: string
    sources: []
  - name: bad_project
    type: string
    sources: [{projects: ["not a key"], field_id: customfield_4}]
"""
        )
    )
)
assert [f.name for f in duplicates.field_map.fields] == ["alpha", "no_sources", "bad_project"]
assert dict(duplicates.canonical_columns)["alpha"].endswith("customfield_1', 'string')"), (
    "the second declaration won"
)
for check in (
    "duplicate_canonical_name",
    "invalid_canonical_name",
    "no_sources",
    "invalid_project_key",
):
    assert problems(duplicates, check), f"{check} was not reported"

# A file with nothing in it is the one case that raises: there is no degraded
# mode to fall back to, and silently publishing zero canonical columns would
# look exactly like a working pipeline.
for broken in ["mapping_version: 1\n", "canonical_fields: []\n", "- a\n- b\n"]:
    try:
        load_field_map(write(broken))
    except (ValueError, FileNotFoundError):
        pass
    else:
        raise AssertionError(f"an empty mapping should raise: {broken!r}")
try:
    load_field_map(os.path.join(CONF, "nope.yml"))
except FileNotFoundError:
    pass
else:
    raise AssertionError("a missing file should raise")
print("structural failures: bad entries are dropped and reported, an empty file raises")


# ===========================================================================
# Path resolution and determinism
# ===========================================================================

PIPELINES = os.path.join(HERE, "..", "src", "jira_lakehouse", "pipelines")
module = os.path.join(PIPELINES, "silver", "10_issue_tables.py")
# The pipeline passes the directory; the loader completes it with the environment.
assert os.path.samefile(resolve_field_map_path(CONF, "dev", module), os.path.join(CONF, "dev.yml"))
# Naming the file directly also works.
assert os.path.samefile(
    resolve_field_map_path(os.path.join(CONF, "uat.yml"), "uat", module),
    os.path.join(CONF, "uat.yml"),
)
# And with no setting at all it walks up from the calling module, which is how
# the stubbed pipeline tests reach the real mapping.
assert os.path.samefile(resolve_field_map_path("", "prd", module), os.path.join(CONF, "prd.yml"))
try:
    resolve_field_map_path("", "nosuchenv", module)
except FileNotFoundError as exc:
    assert "nosuchenv" in str(exc) and "conf" in str(exc)
else:
    raise AssertionError("an unknown environment should raise, listing what it tried")

# On-platform there is no calling module at all - the pipeline loads its sources
# as notebooks, and a notebook has no `__file__` - so the configured path has to
# carry the whole resolution on its own.
assert os.path.samefile(resolve_field_map_path(CONF, "dev", None), os.path.join(CONF, "dev.yml"))
assert os.path.samefile(resolve_field_map_path(CONF, "dev"), os.path.join(CONF, "dev.yml"))
try:
    resolve_field_map_path("", "dev", None)
except FileNotFoundError as exc:
    # Nothing configured and nothing to walk up from: say so, rather than list
    # an empty set of candidates and leave the reader guessing.
    assert "__file__" in str(exc) and "field_map_path" in str(exc)
else:
    raise AssertionError("no configured path and no module file should raise")

# Column definitions must not depend on dict iteration order: a pipeline whose
# expressions changed between deploys would rebuild every table for nothing.
for env in ENVIRONMENTS:
    again = build_config(load_field_map(os.path.join(CONF, f"{env}.yml"), env))
    assert again.canonical_columns == CONFIGS[env].canonical_columns
    assert again.state_hash_sql == CONFIGS[env].state_hash_sql
    assert referenced_field_ids(resolve(MAPS[env])) == referenced_field_ids(
        resolve(again.field_map)
    )
print("path resolution and deterministic expressions OK")
