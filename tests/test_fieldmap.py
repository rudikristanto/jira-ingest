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
    ADF_MAX_DEPTH,
    SEVERITY_ERROR,
    SEVERITY_INFO,
    SEVERITY_WARNING,
    load_field_map,
    referenced_field_ids,
    resolve,
    resolve_field_map_path,
)
from jira_lakehouse.silver.schema import (
    AUDIT_COLUMNS,
    CHANGELOG_COMPUTED_COLUMNS,
    CHANGELOG_DERIVED_COLUMNS,
    CHANGELOG_IMMUTABLE_COLUMNS,
    CHANGELOG_OMITTED_COLUMNS,
    CHANGELOG_UNTRACKABLE_COLUMNS,
    ISSUE_SCD2,
    ISSUE_SCD2_CHANGELOG,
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
  - name: indexed
    type: string
    sources: [{projects: ["*"], field_id: customfield_11, extract: "$.content.content[0].text"}]
  - name: nested_pluck
    type: array<string>
    sources: [{projects: ["*"], field_id: customfield_12, extract: "$.content.content[*].text"}]
  - name: nested_array
    type: array<string>
    sources: [{projects: ["*"], field_id: customfield_13, extract: "$.value[*]"}]
  - name: whole_value
    type: string
    sources: [{projects: ["*"], field_id: customfield_14, extract: "$"}]
  - name: document
    type: string
    sources: [{projects: ["*"], field_id: customfield_15, extract: "adf_text($.content)"}]
  - name: two_wildcards
    type: array<string>
    sources: [{projects: ["*"], field_id: customfield_16, extract: "$[*].content[*].text"}]
  - name: document_typed_wrong
    type: array<string>
    sources: [{projects: ["*"], field_id: customfield_17, extract: "adf_text($)"}]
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

# A path is segments, not a fixed set of shapes: keys, `[0]` and one `[*]` in
# any combination. An index keeps the read scalar, so it goes straight into the
# VARIANT path Spark already understands.
assert g["indexed"] == (
    "try_variant_get(payload, '$.fields.customfield_11.content.content[0].text', 'string')"
)
# A `[*]` anywhere is the array boundary: everything left of it locates the
# array, everything right of it is read from each element.
assert g["nested_pluck"] == (
    "filter(transform(try_variant_get(payload, '$.fields.customfield_12.content.content', "
    "'array<variant>'), x -> try_variant_get(x, '$.text', 'string')), v -> v IS NOT NULL)"
)
# Nothing to the right of it: the array itself, at a nested path.
assert g["nested_array"] == "try_variant_get(payload, '$.fields.customfield_13.value', 'array<string>')"
# A bare `$` is "the whole value", the same as omitting `extract` entirely - and
# is treated as the same claim when two canonical fields want one field id.
assert g["whole_value"] == "try_variant_get(payload, '$.fields.customfield_14', 'string')"

# ADF: every text node in document order, not the first fragment of the first
# paragraph. Depth-bounded because SQL has no recursion.
adf = g["document"]
assert adf.startswith("nullif(concat_ws(' ', filter(transform(")
assert adf.count("array_compact(array(") == ADF_MAX_DEPTH + 1, "the walk is not ADF_MAX_DEPTH deep"
assert adf.count("flatten(transform(") == ADF_MAX_DEPTH, "a level descends without flattening"
# `coalesce(..., array())` on every descent: `flatten` over an array holding one
# NULL is NULL, so a childless node would otherwise erase its siblings' words.
assert adf.count("coalesce(flatten(") == ADF_MAX_DEPTH
assert "try_variant_get(payload, '$.fields.customfield_15.content')" in adf
# A mention, an emoji and a status lozenge are words too, and they live in
# `attrs.text` rather than `text`.
assert adf.count("'$.attrs.text', 'string'") == ADF_MAX_DEPTH + 1
# Trimmed and emptied before the join - ADF has no significant whitespace
# between nodes - and an empty document is NULL, like every other unset field.
assert "w -> trim(w)), w -> w <> ''" in adf and adf.endswith("), '')")

# Bad configuration degrades to a typed NULL column and a reported error, never
# to a missing column - a query written against silver keeps parsing.
assert g["bad_type"] == "CAST(NULL AS STRING)"
assert problems(grammar, "unsupported_type")[0].severity == SEVERITY_ERROR
assert g["bad_extract"] == "CAST(NULL AS STRING)"
assert problems(grammar, "unsupported_extract")[0].severity == SEVERITY_ERROR
assert problems(grammar, "extract_returns_array")[0].canonical_name == "scalar_over_array"
# Two `[*]` would flatten an array of arrays into one column. The only Jira
# shape that wants that is a document, and adf_text does it to any depth.
two = problems(grammar, "multiple_array_wildcards")
assert two and two[0].canonical_name == "two_wildcards" and "adf_text" in two[0].message
assert g["two_wildcards"] == "CAST(NULL AS ARRAY<STRING>)"
# Flattening a document yields prose, so the column has to be a string.
assert problems(grammar, "adf_text_needs_string")[0].canonical_name == "document_typed_wrong"
assert g["document_typed_wrong"] == "CAST(NULL AS ARRAY<STRING>)"
print("extract grammar: paths, plucks, indices, adf_text, 5 rejections, all still a column")


# ===========================================================================
# The seven Jira value shapes, end to end
# ===========================================================================
#
# One canonical field per shape a Jira custom field actually arrives in, taken
# from the worked examples in conf/dev.yml. This is the test that fails if the
# grammar stops covering one of them; docs/extract-syntax.md is the prose.

shapes = dict(CONFIGS["dev"].canonical_columns)
by_name = {f.name: f for f in MAPS["dev"].fields}

# 1. Single option object -> id and value as two columns off one field id.
assert shapes["approval_status_id"] == (
    "try_variant_get(payload, '$.fields.customfield_10678.id', 'string')"
)
assert shapes["approval_status"] == (
    "try_variant_get(payload, '$.fields.customfield_10678.value', 'string')"
)
assert not dev.resolution.shadowed.get("approval_status"), "complementary reads clashed"

# 2. Array of option objects -> the same pair, one level out.
assert "'$.id', 'string')), v -> v IS NOT NULL)" in shapes["affected_system_ids"]
assert "'$.value', 'string')), v -> v IS NOT NULL)" in shapes["affected_systems"]
assert "'$.fields.customfield_10129', 'array<variant>'" in shapes["affected_system_ids"]

# 3. ADF -> the prose inside it.
assert shapes["acceptance_criteria"].startswith("nullif(concat_ws(' ',")

# 4/5. A date stays a date; an instant keeps Jira's offset rather than dropping it.
assert shapes["contract_end_date"] == (
    "try_to_date(try_variant_get(payload, '$.fields.customfield_15473', 'string'))"
)
assert shapes["maintenance_window_at"].startswith("coalesce(try_to_timestamp(")
assert "SSSZ" in shapes["maintenance_window_at"]

# 6/7. The two that need no extract at all.
assert shapes["change_code"] == "try_variant_get(payload, '$.fields.customfield_10237', 'string')"
assert shapes["escalation_level"] == (
    "try_variant_get(payload, '$.fields.customfield_14557', 'bigint')"
)

# Every one of them is a `try_`, which is the null story: an absent key, a JSON
# null and a value of the wrong shape all land as NULL in the column rather than
# failing the update. Nothing in the expression can raise.
for name in (
    "approval_status_id", "approval_status", "affected_system_ids", "affected_systems",
    "acceptance_criteria", "contract_end_date", "maintenance_window_at", "change_code",
    "escalation_level",
):
    assert "try_variant_get" in shapes[name] or "try_to_" in shapes[name], name
    assert "CAST(NULL" not in shapes[name], f"{name} did not resolve"

# And the changelog replay reads the right half of each item: an `.id` extract
# wants Jira's machine value, everything else the display string.
side = {s.column: s.side for s in dev.changelog_site_sources}
assert side["approval_status_id"] == "id" and side["approval_status"] == "text"
assert side["affected_system_ids"] == "id" and side["affected_systems"] == "text"
assert side["acceptance_criteria"] == "text"
# A multi-value custom field is logged as one comma-separated string, so it is a
# scalar lookup with a splitting finish, not the add/remove fold.
mode = {s.column: s.mode for s in dev.changelog_site_sources}
assert mode["affected_system_ids"] == "scalar"
typed = {s.column: s.typed_sql("x") for s in dev.changelog_site_sources}
assert "split(x, ',')" in typed["affected_systems"]
assert typed["contract_end_date"] == "try_to_date(x)"
assert typed["escalation_level"] == "try_cast(x AS BIGINT)"
print("seven Jira value shapes: every one resolves, and replays from the changelog")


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
# issue_scd2.tracked_columns
# ===========================================================================

# The default tracks every standardised column, and deliberately not the verbatim
# payload, which moves whenever any field on the issue does.
assert dev.field_map.tracks_everything(ISSUE_SCD2)
assert set(dev.tracked_columns) == set(SYSTEM_COLUMN_NAMES) | set(dev.canonical_names)
assert PAYLOAD_COLUMN not in dev.tracked_columns

narrow = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
issue_scd2:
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
# A name this table has no column for is dropped and reported: it cannot open a
# version, so leaving it in the list would only misdescribe what the table does.
unknown = problems(narrow, "unknown_tracked_column")
assert unknown[0].canonical_name == "not_a_column" and unknown[0].severity == SEVERITY_ERROR
assert ISSUE_SCD2 in unknown[0].message, "the message does not say which table"
# `payload` gets its own message: it is a real column, just not a trackable one.
untrackable = problems(narrow, "untrackable_column")
assert untrackable and "every field Jira returned" in untrackable[0].message
# The rest of the list still works - one bad name does not invalidate the block.
assert "CAST(status_name AS STRING)" in narrow.state_hash_sql

# A tracked list where nothing resolves falls back to everything, and says so at
# `error`. Hashing an empty column list would collapse every issue to one SCD2
# row and look correct; the versions lost meanwhile are not recoverable once the
# payloads that produced them age out of bronze, and extra versions are.
empty = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
issue_scd2:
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
assert problems(empty, "empty_tracked_columns")[0].severity == SEVERITY_ERROR

# The two blocks are independent: narrowing one leaves the other on its default.
one_sided = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
issue_scd2:
  tracked_columns: [status_name]
canonical_fields:
  - name: alpha
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
assert one_sided.tracked_columns == ("status_name",)
assert one_sided.field_map.tracks_everything(ISSUE_SCD2_CHANGELOG)
assert set(one_sided.changelog_tracked_columns) == set(one_sided.changelog_trackable_columns)
assert not [p for p in one_sided.problems if p.severity == SEVERITY_ERROR]

# And the retired shared setting is not read. It is named rather than lumped in
# with unknown_setting, because it is a *working* list in every file written
# before the split and ignoring it silently reverts both tables to '*'.
legacy = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
scd2:
  tracked_columns: [status_name]
canonical_fields:
  - name: alpha
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
retired = problems(legacy, "retired_setting")
assert retired and retired[0].severity == SEVERITY_INFO
assert ISSUE_SCD2 in retired[0].message and ISSUE_SCD2_CHANGELOG in retired[0].message
assert set(legacy.tracked_columns) == set(SYSTEM_COLUMN_NAMES) | {"alpha"}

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

# Its own block, and `*` there means every column *this* table publishes - minus
# `updated_at`, which moves on every single changelog entry and would put a
# version on all of them.
assert dev.field_map.tracks_everything(ISSUE_SCD2_CHANGELOG)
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
issue_scd2_changelog:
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
# The SCD2 block was not written, so that table keeps the default.
assert derived_only.field_map.tracks_everything(ISSUE_SCD2)

# A column this table does not publish is a mistake *in this block* now that the
# lists are separate, so it is an error rather than the info row it used to get
# under the shared setting - and it opens no version here, which is the point.
# The three ways to get it wrong each say something different.
wrong = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
issue_scd2_changelog:
  tracked_columns: [status_name, comment_count, updated_at, not_a_column, story_points]
canonical_fields:
  - name: story_points
    type: double
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
assert wrong.changelog_tracked_columns == ("status_name", "story_points")
# Published by silver_issue_scd2, but Jira keeps no history for it.
no_history = problems(wrong, "unreconstructible_tracked_column")
assert no_history and no_history[0].canonical_name == "comment_count"
assert no_history[0].severity == SEVERITY_ERROR
assert ISSUE_SCD2 in no_history[0].message, "the message does not name where it does work"
# Published here, but it is this row's own timestamp.
untrackable = problems(wrong, "untrackable_changelog_column")
assert untrackable and untrackable[0].canonical_name == "updated_at"
assert untrackable[0].severity == SEVERITY_ERROR
# Not a column of anything - an ordinary typo.
unknown = problems(wrong, "unknown_tracked_column")
assert unknown and unknown[0].canonical_name == "not_a_column"
assert unknown[0].severity == SEVERITY_ERROR
# None of the three reached the other table's list, which was never written.
assert set(wrong.tracked_columns) == set(SYSTEM_COLUMN_NAMES) | {"story_points"}

# And a list where nothing survives the narrowing falls back to everything, for
# the same reason the SCD2 one does: a history keyed on nothing collapses every
# issue to one row and looks like it is working.
nothing_left = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
issue_scd2_changelog:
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
assert problems(nothing_left, "empty_changelog_tracked_columns")[0].severity == SEVERITY_ERROR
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

# ---------------------------------------------------------------------------
# The declared schema of silver_issue_current
# ---------------------------------------------------------------------------
#
# `create_streaming_table` is given this DDL so the seven materialized views that
# batch-read the table resolve during graph analysis, on a schema where the table
# has never been created. A declaration that disagrees with the projection is
# worse than none - the pipeline would fail the update on a schema mismatch, or
# publish a column that reads NULL - so the two are checked against each other
# here rather than on a deploy.

for env in ENVIRONMENTS:
    cfg = CONFIGS[env]
    ddl = cfg.issue_table_ddl
    columns = [part.strip().split(" ", 1) for part in ddl.split(", ")]
    names = [name for name, _type in columns]
    types = [typ for _name, typ in columns]

    # The column set and its order, exactly as `standardise` emits it.
    assert names == [
        "issue_id",
        *cfg.standard_columns,
        PAYLOAD_COLUMN,
        *AUDIT_COLUMNS,
    ], f"{env}: declared columns do not match the projection: {names}"

    # `_op` rides the stream into the flow and `except_column_list` drops it
    # before the table, so declaring it would add a column the flow never writes.
    assert "_op" not in names, f"{env}: _op must not be declared"

    assert all(typ == typ.upper() and typ for typ in types), f"{env}: {types}"

    declared = dict(columns)
    # Every canonical field is published as the type the mapping file declares,
    # which is the same type the unresolved `CAST(NULL AS ...)` falls back to.
    for field in cfg.field_map.fields:
        assert declared[field.name] == field.spark_type, (
            f"{env}: {field.name} declared {declared[field.name]}, "
            f"projected as {field.spark_type}"
        )

    # The three shapes worth pinning, because getting any of them wrong reads as
    # a silently NULL column rather than an error: the payload, an array off an
    # array-of-objects, and a timestamp that goes through Jira's own format.
    assert declared[PAYLOAD_COLUMN] == "VARIANT"
    assert declared["component_ids"] == "ARRAY<STRING>"
    assert declared["created_at"] == "TIMESTAMP"
    assert declared["due_date"] == "DATE"
    assert declared["subtask_count"] == "INT"
    assert declared["_seq"] == "BIGINT"

# Deterministic, for the same reason the expressions are: a schema that changed
# between deploys would recreate the table for nothing.
for env in ENVIRONMENTS:
    again = build_config(load_field_map(os.path.join(CONF, f"{env}.yml"), env))
    assert again.issue_table_ddl == CONFIGS[env].issue_table_ddl

print("issue_current declared schema OK")
