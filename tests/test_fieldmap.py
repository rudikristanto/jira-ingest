"""The custom-field mapping contract: `conf/<env>.yml`.

Pure Python, no Spark and no Jira. What is worth testing here is not that YAML
parses - it is the four precedence rules, because they are the part somebody
will trip over when they add a project-specific field six months from now, and
because getting them wrong produces a *plausible* wrong answer rather than an
error: a story-point column quietly full of NULLs, or full of T-shirt sizes
coerced to double.

Rule 4 - the validity windows that scope a rule in time - is the one whose wrong
answer is the most expensive, because it is not visible until a full refresh:
delete a rule that used to be right and the replay reads the new field id out of
payloads that never carried it, blanking the history bronze could still have
rebuilt. So its section pins both branches of a cutover at fixed instants either
side of the boundary rather than against the wall clock.

The second half checks the shipped files against each other. The entire premise
of the design is that the canonical names are identical across environments and
only the field ids differ; a name that exists in `prd.yml` and not in `uat.yml`
is a column that appears and disappears with the deploy target.
"""

import os
import sys
import tempfile
import textwrap
from datetime import UTC, datetime

sys.path.insert(0, "src")

from jira_lakehouse.silver.fieldmap import (
    ADF_MAX_DEPTH,
    ALWAYS,
    FIELD_SCHEMA,
    PROJECT_SCHEMA,
    SEVERITY_ERROR,
    SEVERITY_INFO,
    SEVERITY_WARNING,
    SITE_SCHEMA,
    Window,
    load_field_map,
    mapping_field_rows,
    mapping_project_rows,
    mapping_site_rows,
    parse_instant,
    resolve_field_map_path,
)
from jira_lakehouse.silver.schema import (
    ISSUE_SCD2,
    PAYLOAD_COLUMN,
    RESERVED_COLUMN_NAMES,
    SELF_MOVING_COLUMNS,
    SYSTEM_COLUMN_NAMES,
    build_config,
)

HERE = os.path.dirname(os.path.abspath(__file__))
CONF = os.path.abspath(os.path.join(HERE, "..", "conf"))
ENVIRONMENTS = ("dev", "uat", "prd")

#: dev.yml bounds its mobile `story_points` rule here - the instant the Jira admin
#: brought IOS and AND back onto customfield_11016. Two instants either side of it
#: are what every temporal assertion below is written against, rather than the
#: wall clock: a suite whose answers changed on the day the cutover passed would
#: be pinning the calendar, not the mapping.
CUTOVER = parse_instant("2026-08-20T00:00:00Z")
BEFORE_CUTOVER = datetime(2026, 8, 19, 23, 59, 59, tzinfo=UTC)
AFTER_CUTOVER = datetime(2026, 8, 20, 0, 0, 0, tzinfo=UTC)


def write(text: str, name: str = "test.yml") -> str:
    """A mapping file on disk, since that is what the loader takes."""
    directory = tempfile.mkdtemp(prefix="jira-fieldmap-")
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)
    return path


def from_yaml(text: str):
    """A `SilverConfig` from indented YAML, for the cases written inline below.

    `write` takes the text as it stands, so the older blocks in this file keep
    their YAML at column 0. Dedenting here lets a case sit at the indentation of
    the code around it, which matters once a case is a dozen lines of rules and
    windows rather than two.

    Not named `config`: the loops over `CONFIGS` below bind that name to a
    `SilverConfig`, and a helper that stops existing halfway down the file is a
    `TypeError` a long way from its cause.
    """
    return build_config(load_field_map(write(textwrap.dedent(text))))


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

ops_shadows = dev.resolution.shadows("story_points", "OPS")
assert len(ops_shadows) == 1, f"expected one shadow window in OPS, got {ops_shadows}"
assert ops_shadows[0].shadowed_by == "tshirt_size"
assert ops_shadows[0].field_id == "customfield_11016"
# tshirt_size's claim carries no window, so the shadow it casts carries none
# either: story_points is NULL in OPS at every instant, not merely at some.
assert ops_shadows[0].window == ALWAYS, "an unbounded claim produced a bounded shadow"

# `source_for` needs an instant now - see rule 4 below. Both sides of dev.yml's
# story_points cutover are pinned there; here it is enough that OPS resolves to
# nothing whenever you ask, and that PAY, which the file never names, gets the
# `*` rule.
for at in (BEFORE_CUTOVER, AFTER_CUTOVER):
    assert dev.resolution.source_for("story_points", "OPS", at) is None
    assert dev.resolution.source_for("story_points", "PAY", at).field_id == "customfield_11016"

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
# Rule 4: every rule above is also scoped in time
# ===========================================================================
#
# The rule that exists so this file can be *simplified* without rewriting
# history. Bronze keeps every payload the extractor ever wrote and silver
# rebuilds from those, so a rule deleted the day a Jira admin consolidates a
# field takes the pre-migration history with it: the new field id is read out of
# payloads that never carried it, the column standardises to NULL across the
# whole back-catalogue, and because the canonical columns feed `state_hash` the
# SCD2 *row set* goes with it. Bounding the old rule keeps every payload
# resolving the way it resolved when it was read.
#
# dev.yml is the worked example: mobile story points came from customfield_11230
# until the cutover and from the site-wide customfield_11016 after it.

assert dev.time_scoped_names == ("story_points",), (
    f"dev.yml's cutover did not reach the column set: {dev.time_scoped_names}"
)

# Both branches, in one expression, over the observation stamp - not over
# `updated_at`. A payload is a snapshot of the site's field layout at read time,
# so an issue last edited in January and extracted after the cutover carries its
# points wherever the field lives now; keying on business time would route it to
# the retired field and return NULL.
assert "_extracted_at <" in story_points, f"the window is not on the payload: {story_points}"
assert "updated_at <" not in story_points.replace("_extracted_at <", ""), (
    "the window is keyed on business time, which reads the wrong field for any "
    f"issue not edited since the cutover: {story_points}"
)
# A literal instant, folded at graph-build time. `current_timestamp()` here would
# make the column definition move with the wall clock, so Lakeflow would see an
# edited graph on every update and the same payload would resolve differently on
# two runs of the same full refresh.
assert "current_timestamp" not in story_points, (
    f"the window is evaluated at run time rather than baked in: {story_points}"
)
# ...and the offset travels with it, so the cutover is one instant whatever the
# session timezone is set to. Same argument as `read_sql` makes for Jira's own
# timestamps: being consistently wrong by a fixed offset is what looks fine.
assert "+0000" in story_points and "SSSZ" in story_points, (
    f"the bound would be read in the session timezone: {story_points}"
)

# The handover itself, at issue grain.
assert dev.resolution.source_for("story_points", "IOS", BEFORE_CUTOVER).field_id == (
    "customfield_11230"
)
assert dev.resolution.source_for("story_points", "IOS", AFTER_CUTOVER).field_id == (
    "customfield_11016"
)
# Half-open, so the cutover instant itself belongs to the *new* rule and the two
# windows neither overlap nor leave a gap.
assert dev.resolution.source_for("story_points", "AND", CUTOVER).field_id == (
    "customfield_11016"
)
# A project the file never names is untouched by any of it.
assert dev.resolution.source_for("story_points", "PAY", BEFORE_CUTOVER).field_id == (
    "customfield_11016"
)

# The timeline is gap-free and disjoint: exactly one rule answers at any instant,
# which is what lets `column_sql` emit a `CASE` whose branches cannot both match.
ios = dev.resolution.timeline("story_points", "IOS")
assert [w.resolution for w in ios] == ["project", "site"]
assert ios[0].window.end == ios[1].window.start == CUTOVER, "the windows do not meet"
assert ios[0].window.from_or_none is None and ios[1].window.until_or_none is None, (
    "the open ends of the timeline were not left open"
)
assert ios[0].source.field_id == "customfield_11230"
assert ios[1].source.field_id == "customfield_11016"

# A bounded rule is not a broken one. Nothing in the shipped file is an error or
# a warning because of the cutover.
assert not [p for p in dev.problems if p.severity in (SEVERITY_ERROR, SEVERITY_WARNING)], (
    f"the cutover made dev.yml unhealthy: {[(p.severity, p.check) for p in dev.problems]}"
)

# -- disjoint windows are a migration, overlapping ones are still a mistake ----
#
# Before rule 4, a second `*` source was refused outright and silently dropped.
# That is exactly how a site-wide migration is written - no per-project exception
# at all, just "the whole site moved on this date" - so it has to be legal when
# the windows do not meet, and still refused when they do.

site_migration = from_yaml(
    """
    mapping_version: 1
    environment: dev
    canonical_fields:
      - name: story_points
        type: double
        sources:
          - projects: ["*"]
            field_id: customfield_1
            effective_until: "2026-08-20"
          - projects: ["*"]
            field_id: customfield_2
            effective_from: "2026-08-20"
    """
)
assert not problems(site_migration, "duplicate_site_source"), (
    "two '*' rules with disjoint windows were reported as duplicates"
)
migrated = dict(site_migration.canonical_columns)["story_points"]
assert "customfield_1" in migrated and "customfield_2" in migrated, (
    f"half the migration was dropped: {migrated}"
)
assert site_migration.resolution.source_for("story_points", "ANY", BEFORE_CUTOVER).field_id == (
    "customfield_1"
)
assert site_migration.resolution.source_for("story_points", "ANY", AFTER_CUTOVER).field_id == (
    "customfield_2"
)
# With every `*` rule bounded there is no unbounded fallback, so the `ELSE` is a
# typed NULL - which is also where a payload with no `_extracted_at` at all
# lands. Outside every window is honestly "no rule said", not "use the last one".
assert migrated.endswith("ELSE CAST(NULL AS DOUBLE) END"), migrated

overlapping = from_yaml(
    """
    mapping_version: 1
    environment: dev
    canonical_fields:
      - name: story_points
        type: double
        sources:
          - projects: ["*"]
            field_id: customfield_1
          - projects: ["*"]
            field_id: customfield_2
            effective_from: "2026-08-20"
    """
)
clash = problems(overlapping, "duplicate_site_source")
assert len(clash) == 1 and clash[0].severity == SEVERITY_WARNING
assert "customfield_2" in clash[0].message and "ignored" in clash[0].message
assert "effective_from" in clash[0].message, "the message does not say how to fix it"

# -- a shadow expires with the claim that cast it ----------------------------
#
# Rule 2 read at an instant. If the OPS T-shirt-size claim were itself bounded,
# story_points would stop being shadowed there when the claim lapsed - which is
# what makes a per-project field handover expressible without freezing every
# other field that project claims.

handover = from_yaml(
    """
    mapping_version: 1
    environment: dev
    canonical_fields:
      - name: story_points
        type: double
        sources:
          - projects: ["*"]
            field_id: customfield_1
      - name: tshirt_size
        type: string
        sources:
          - projects: ["OPS"]
            field_id: customfield_1
            effective_until: "2026-08-20"
    """
)
shadows = handover.resolution.shadows("story_points", "OPS")
assert len(shadows) == 1 and shadows[0].shadowed_by == "tshirt_size"
assert shadows[0].window.end == CUTOVER, f"the shadow outlived the claim: {shadows[0].window}"
assert handover.resolution.source_for("story_points", "OPS", BEFORE_CUTOVER) is None
assert handover.resolution.source_for("story_points", "OPS", AFTER_CUTOVER).field_id == (
    "customfield_1"
), "the column never came back after the claim lapsed"
# And two names sharing one field id in windows that never meet is a handover
# rather than an ambiguity, so it earns no warning.
assert not problems(handover, "ambiguous_claim")

# -- the bounds themselves ---------------------------------------------------

# YAML resolves an unquoted timestamp before this module ever sees it - into a
# `date`, or a `datetime` that may or may not carry a tzinfo - while a quoted one
# arrives as `str`. Six spellings of one instant, and all six have to mean the
# same instant, or a file is silently sensitive to a pair of quotes: the same
# cutover would move by hours between two edits that look identical in review.
SPELLINGS = {
    "quoted": '"2026-08-20T00:00:00Z"',       # str
    "quoted_date": '"2026-08-20"',            # str, date only
    "bare_date": "2026-08-20",                # yaml -> date
    "bare_instant": "2026-08-20T00:00:00Z",   # yaml -> aware datetime
    "bare_offset": "2026-08-20T08:00:00+08:00",  # yaml -> datetime, +08:00
    "bare_naive": "2026-08-20 00:00:00",      # yaml -> naive datetime, read as UTC
}
spellings = from_yaml(
    """
    mapping_version: 1
    environment: dev
    canonical_fields:
"""
    + "".join(
        f"""      - name: {name}
        type: string
        sources:
          - projects: ["*"]
            field_id: customfield_{index}
            effective_until: {literal}
"""
        for index, (name, literal) in enumerate(SPELLINGS.items())
    )
)
ends = {
    name: spellings.resolution.site_sources(name)[0].window.end for name in SPELLINGS
}
assert set(ends.values()) == {CUTOVER}, f"the spellings disagree: {ends}"
assert not [p for p in spellings.problems if p.severity == SEVERITY_ERROR]

# A bound that is not a time is dropped, and the rule keeps the end that parsed.
# Dropped conservatively: the rule stays in force, so the column keeps reading
# the field it was reading rather than going NULL from the deploy onward.
bad_bounds = from_yaml(
    """
    mapping_version: 1
    environment: dev
    canonical_fields:
      - name: unreadable
        type: string
        sources:
          - projects: ["*"]
            field_id: customfield_1
            effective_until: "whenever"
      - name: backwards
        type: string
        sources:
          - projects: ["*"]
            field_id: customfield_2
            effective_from: "2026-09-01"
            effective_until: "2026-08-01"
    """
)
invalid = problems(bad_bounds, "invalid_effective_bound")
assert len(invalid) == 1 and invalid[0].severity == SEVERITY_ERROR
assert invalid[0].canonical_name == "unreadable"
assert bad_bounds.resolution.site_sources("unreadable")[0].window == ALWAYS
assert "customfield_1" in dict(bad_bounds.canonical_columns)["unreadable"], (
    "an unreadable bound took the whole rule with it"
)

empty = problems(bad_bounds, "empty_effective_window")
assert len(empty) == 1 and empty[0].severity == SEVERITY_ERROR
assert empty[0].canonical_name == "backwards"
# A window that is no time at all claims nothing, so it earns no branch either -
# a dead rule must not leave dead SQL behind.
assert dict(bad_bounds.canonical_columns)["backwards"] == "CAST(NULL AS STRING)"
assert not bad_bounds.resolution.site_sources("backwards")

# The misspelling this whole check exists for. `effective_untill` leaves the rule
# unbounded, which looks exactly like a correct file and shows up months later as
# a column that went NULL at the migration - so the key set is closed, and the
# row says which key was meant.
typo = from_yaml(
    """
    mapping_version: 1
    environment: dev
    canonical_fields:
      - name: story_points
        type: double
        sources:
          - projects: ["*"]
            field_id: customfield_1
            effective_untill: "2026-08-20"
    """
)
unknown_key = problems(typo, "unknown_source_key")
assert len(unknown_key) == 1 and unknown_key[0].severity == SEVERITY_WARNING
assert "effective_untill" in unknown_key[0].message
assert "effective_until" in unknown_key[0].message, "no suggestion for the misspelling"
assert typo.resolution.site_sources("story_points")[0].window == ALWAYS

# Every key a `sources:` entry does read is exercised by the shipped files, so
# none of them may trip the check that guards the ones it does not.
for env, config in CONFIGS.items():
    assert not problems(config, "unknown_source_key"), f"{env}.yml has an unread key"

# -- the interval arithmetic underneath --------------------------------------

a = Window(parse_instant("2026-01-01"), parse_instant("2026-06-01"))
b = Window(parse_instant("2026-03-01"), parse_instant("2026-09-01"))
assert a.overlaps(b) and b.overlaps(a)
assert a.intersect(b) == Window(parse_instant("2026-03-01"), parse_instant("2026-06-01"))
# Half-open: two windows meeting at an instant do not overlap, which is what lets
# a cutover be written as one date on both rules.
meeting = Window(parse_instant("2026-06-01"), parse_instant("2026-09-01"))
assert not a.overlaps(meeting) and not meeting.overlaps(a)
# A claim strictly inside another leaves a head *and* a tail. Dropping either
# would publish a shadow over a stretch where nothing shadows anything.
inner = Window(parse_instant("2026-02-01"), parse_instant("2026-03-01"))
assert a.subtract(inner) == (
    Window(parse_instant("2026-01-01"), parse_instant("2026-02-01")),
    Window(parse_instant("2026-03-01"), parse_instant("2026-06-01")),
)
assert ALWAYS.subtract(ALWAYS) == ()
assert a.subtract(Window(parse_instant("2025-01-01"), parse_instant("2027-01-01"))) == ()
assert not ALWAYS.is_bounded and Window(end=CUTOVER).is_bounded

# -- the frames `silver_field_mapping` is built from -------------------------
#
# The window grain reaches the published table through three literal frames, and
# `spark.createDataFrame` matches a row to a schema by *position*. A column added
# to a builder and not to its schema is therefore not an error - it is a column
# of the wrong name holding the wrong values, in the one table people consult
# when a mapping looks wrong. The stub in test_table_naming.py cannot see it
# either, so the arity is pinned here.

FRAMES = (
    (mapping_field_rows, FIELD_SCHEMA, "field"),
    (mapping_site_rows, SITE_SCHEMA, "site"),
    (mapping_project_rows, PROJECT_SCHEMA, "project"),
)
for build, schema, label in FRAMES:
    rows = build(dev.resolution)
    assert rows, f"the {label} frame is empty"
    widths = {len(row) for row in rows}
    assert widths == {len(schema.split(","))}, (
        f"the {label} frame has rows of width {widths} against a schema of "
        f"{len(schema.split(','))} columns: {schema}"
    )

# Every named project carries its whole answer, not only its overrides - the
# cross-join in 00_field_map.py only covers the projects the file never names, so
# a canonical field missing here is a row missing from the published table.
project_rows = mapping_project_rows(dev.resolution)
declared = {f.name for f in dev.field_map.fields}
for project in dev.resolution.named_projects:
    covered = {row[0] for row in project_rows if row[1] == project}
    assert covered == declared, f"{project} is missing {sorted(declared - covered)}"

# IOS reads two field ids over two windows that meet, and OPS reads none at all.
ios_rows = [r for r in project_rows if r[0] == "story_points" and r[1] == "IOS"]
assert [(r[2], r[7]) for r in ios_rows] == [
    ("customfield_11230", "project"),
    ("customfield_11016", "site"),
], ios_rows
assert ios_rows[0][6] == ios_rows[1][5] == CUTOVER, "the published windows do not meet"
ops_rows = [r for r in project_rows if r[0] == "story_points" and r[1] == "OPS"]
assert [(r[2], r[7], r[8]) for r in ops_rows] == [(None, "shadowed", "tshirt_size")]

print("rule 4: windows cut over, expire a shadow, and refuse to overlap")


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

print("seven Jira value shapes: every one resolves")


# ===========================================================================
# A canonical name the issue tables already use
# ===========================================================================
#
# `standardise` concatenates the system column aliases with the canonical ones
# into one `selectExpr`, so a canonical field named after a published column is
# emitted twice - and the symptom is not a duplicate column, it is `Reference
# 'summary' is ambiguous` raised by `state_hash` on the streaming view feeding
# the SCD2 flow. That fails the whole silver update *including*
# silver_field_mapping_error, which is the one table that would have named the
# mistake. Nothing upstream can catch it: `_parse_fields` validates a name's
# shape and its uniqueness within the file, and fieldmap cannot import schema.

collision = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
canonical_fields:
  - name: summary
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
  - name: state_hash
    type: string
    sources: [{projects: ["*"], field_id: customfield_2}]
  - name: alpha
    type: string
    sources: [{projects: ["*"], field_id: customfield_3}]
"""
        )
    )
)
assert collision.canonical_names == ("alpha",), "a reserved name was published anyway"
for column in ("summary", "state_hash"):
    assert collision.standard_columns.count(column) <= 1, (
        f"{column} would be emitted twice by standardise()"
    )
reserved = problems(collision, "reserved_canonical_name")
assert {p.canonical_name for p in reserved} == {"summary", "state_hash"}
assert all(p.severity == SEVERITY_ERROR for p in reserved), "a silent drop, not an error"
# `state_hash` is the one worth naming: it is not a column of either issue table,
# it is added on the way through the CDC source view, so a guard that only knew
# about SYSTEM_COLUMNS would let exactly the collision that fails the update
# straight through.
assert "state_hash" in RESERVED_COLUMN_NAMES and "state_hash" not in SYSTEM_COLUMN_NAMES
assert set(SYSTEM_COLUMN_NAMES) <= set(RESERVED_COLUMN_NAMES)
assert PAYLOAD_COLUMN in RESERVED_COLUMN_NAMES
# And no shipped file trips it, which is what makes the check above meaningful.
for env, config in CONFIGS.items():
    clash = sorted(set(config.canonical_names) & set(RESERVED_COLUMN_NAMES))
    assert not clash, f"conf/{env}.yml declares {clash}, which the issue tables publish"
print("reserved column names: refused, reported, and no shipped file uses one")


# ===========================================================================
# issue_scd2.tracked_columns
# ===========================================================================

# The default tracks every column that changes when *this issue* changes, and
# deliberately not the ones that move on their own. `payload` is the obvious one -
# it holds every field Jira returned - but the rollups projected out of it are the
# same argument one level down, and `updated_at` is the sharpest case of all: it
# is the issue's own last-modified stamp, so tracking it makes every landed
# payload a version and the tracked list mean nothing at all.
assert dev.field_map.tracks_everything
assert set(dev.tracked_columns) == (
    (set(SYSTEM_COLUMN_NAMES) | set(dev.canonical_names)) - set(SELF_MOVING_COLUMNS)
)
assert PAYLOAD_COLUMN not in dev.tracked_columns
assert "updated_at" not in dev.tracked_columns, "the digest moves on every payload"
assert "comment_count" not in dev.tracked_columns, "a comment is not an issue edit"
# Every one of them is a real published column - this is an exclusion from `*`,
# not a list of names the table does not have.
assert set(SELF_MOVING_COLUMNS) <= set(SYSTEM_COLUMN_NAMES)

# Naming one explicitly is honoured, because at that point it is a decision. It
# gets an `info` row rather than silence, since what it costs is a version per
# extraction carrying a full copy of `payload`.
on_purpose = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
issue_scd2:
  tracked_columns: [status_name, updated_at]
canonical_fields:
  - name: alpha
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
assert on_purpose.tracked_columns == ("status_name", "updated_at")
self_moving = problems(on_purpose, "self_moving_tracked_column")
assert self_moving and self_moving[0].severity == SEVERITY_INFO
assert self_moving[0].canonical_name == "updated_at"
assert not [p for p in on_purpose.problems if p.severity == SEVERITY_ERROR]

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
assert set(empty.tracked_columns) == (
    (set(SYSTEM_COLUMN_NAMES) | {"alpha"}) - set(SELF_MOVING_COLUMNS)
)
assert problems(empty, "empty_tracked_columns")[0].severity == SEVERITY_ERROR

# A block naming only columns the table has is accepted whole, with nothing to
# report.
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
assert not [p for p in one_sided.problems if p.severity == SEVERITY_ERROR]

# And the retired top-level setting is not read. It is named rather than lumped
# in with unknown_setting, because it is a *working* list in every file written
# before the move and ignoring it silently reverts the table to '*'.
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
assert ISSUE_SCD2 in retired[0].message, "the message does not name the table"
assert set(legacy.tracked_columns) == (
    (set(SYSTEM_COLUMN_NAMES) | {"alpha"}) - set(SELF_MOVING_COLUMNS)
)

# The changelog table went the same way, and its block is in every conf file
# written while it existed - all three shipped one. A generic `unknown_setting`
# would be `info`, which the triage query the conf files recommend filters out,
# and would not say that the table is gone.
changelog = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
issue_scd2_changelog:
  tracked_columns: [status_name]
canonical_fields:
  - name: alpha
    type: string
    sources: [{projects: ["*"], field_id: customfield_1}]
"""
        )
    )
)
gone = problems(changelog, "retired_setting")
assert gone and gone[0].severity == SEVERITY_WARNING, (
    "a block configuring a table that no longer exists is not an `info`"
)
assert "no longer exists" in gone[0].message
assert not problems(changelog, "unknown_setting"), "reported as merely unknown"

# The hash is what decides "a distinct state". Arrays are sorted first, so Jira
# handing the same sprint list back in a different order is not a new version.
digest = narrow.state_hash_sql
assert digest.startswith("sha2(concat_ws(") and digest.endswith(", 256)")
assert "CAST(status_name AS STRING)" in digest
assert "array_sort(labels)" in dev.state_hash_sql, "an array column is hashed unsorted"
assert "coalesce(" in digest, "NULL and empty string would hash alike"

# A declared type that *looks* like an array but has an element type the grammar
# cannot spell - `array<date>` - is published as a typed NULL STRING, so the
# digest must hash it as a scalar. Sorting it would be an AnalysisException on
# the streaming view that feeds silver_issue_scd2, and that failure takes the
# whole update with it *including* silver_field_mapping_error, which is the one
# dataset that would have named the bad type. The layer's promise is that a
# configuration mistake produces a NULL column and an error row, never a crash.
unsupported_array = build_config(
    load_field_map(
        write(
            """
mapping_version: 1
canonical_fields:
  - name: release_windows
    type: array<date>
    sources: [{projects: ["*"], field_id: customfield_1}]
  - name: sprint_ids
    type: array<bigint>
    sources: [{projects: ["*"], field_id: customfield_2, extract: "$[*].id"}]
"""
        )
    )
)
assert dict(unsupported_array.canonical_columns)["release_windows"] == "CAST(NULL AS STRING)"
assert "array_sort(release_windows)" not in unsupported_array.state_hash_sql, (
    "array_sort over a column published as STRING - the digest disagrees with "
    "what expression_for actually emitted, and Spark will refuse it"
)
assert "array_sort(sprint_ids)" in unsupported_array.state_hash_sql, (
    "a genuinely typed array must still be sorted before hashing"
)
assert problems(unsupported_array, "unsupported_type"), "the bad type must still be reported"
print("tracked columns: '*' expands, names are validated, arrays hash order-free")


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
    assert again.tracked_columns == CONFIGS[env].tracked_columns
print("path resolution and deterministic expressions OK")


# ===========================================================================
# `floor_sql`: dating a version from the rule that opened it
# ===========================================================================
#
# A payload that merely re-observes an unedited issue across a mapping cutover
# resolves to a different value, moves the digest and opens a version - with
# `updated` unmoved. Dated from business time alone the version it closes starts
# and ends at the same instant, which the as-of predicate can never return. The
# floor raises it to the cutover, which is when the value actually changed.

floors = dict(site_migration.canonical_floors)
print("floor_sql over a two-window site migration")
print(f"   story_points floor : {floors['story_points'][:64]}...")

# The trap: `Window.is_bounded` is true when EITHER bound is set, and
# `Window.start` defaults to the year-1 sentinel. The `effective_until`-only rule
# is a branch like any other, and rendering its start literally would emit a
# non-NULL year-1 constant that survives `greatest()` and dates every
# pre-migration payload to 0001-01-01.
assert "0001-01-01" not in floors["story_points"], (
    "the MIN_INSTANT sentinel reached the SQL - every pre-cutover payload "
    "would be dated to year 1"
)
# Three: the pre-cutover branch's `<` test, the post-cutover branch's `>=` test,
# and the post-cutover branch's THEN. The pre-cutover branch has no THEN of its
# own, which is the whole point of the sentinel guard above.
assert floors["story_points"].count("2026-08-20") == 3, floors["story_points"]

# Branch for branch with the value expression, or a row is dated from a window
# that did not supply its value.
value_sql = dict(site_migration.canonical_columns)["story_points"]
assert value_sql.count("WHEN") == floors["story_points"].count("WHEN"), (
    "the floor CASE and the value CASE must select the same branch for every row"
)

# A mapping that bounds nothing has nothing to date from, and emits no floor at
# all - so the normal deployment's plan is unchanged.
unbounded = from_yaml(
    """
    mapping_version: 1
    environment: dev
    canonical_fields:
      - name: story_points
        type: double
        sources:
          - projects: ["*"]
            field_id: customfield_1
    """
)
assert dict(unbounded.canonical_floors)["story_points"] == "CAST(NULL AS TIMESTAMP)"
assert unbounded.floor_sql == "", "an unbounded mapping must not emit a floor"
print(f"   unbounded mapping  : floor_sql is {unbounded.floor_sql!r}")

# A tombstone carries no payload, so no rule supplied anything on it - but the
# window predicates are over `_extracted_at`, which a tombstone does carry, so a
# purely temporal branch IS taken and its THEN is a constant. Ungated, a delete
# swept after a cutover would be dated from the cutover and collapse onto the
# same instant as the payload it has to outrank.
assert site_migration.floor_sql.startswith("CASE WHEN payload IS NULL"), (
    "the floor must be gated off tombstones"
)
print("   tombstone gate     : payload IS NULL short-circuits the floor")

# Only tracked columns: an untracked column moving opens no version, so dating
# one from its rule would move a boundary that does not exist.
untracked = from_yaml(
    """
    mapping_version: 1
    environment: dev
    issue_scd2:
      tracked_columns: ["summary"]
    canonical_fields:
      - name: story_points
        type: double
        sources:
          - projects: ["*"]
            field_id: customfield_1
            effective_from: "2026-08-20"
    """
)
assert "2026-08-20" not in untracked.floor_sql, (
    "an untracked column's cutover must not date a version"
)
print("   untracked column   : its cutover is not a floor")
print("floor_sql OK")
