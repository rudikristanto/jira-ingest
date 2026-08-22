import sys, json, gzip, glob, os, tempfile
from datetime import datetime, UTC, timedelta
sys.path.insert(0, "src")

# --- specs registry sanity -------------------------------------------------
from jira_lakehouse.specs import SPECS, ALL_ENTITIES, FULL_REFRESH_ENTITIES, INCREMENTAL_ENTITIES
names = [s.entity for s in SPECS]
assert len(names) == len(set(names)), "duplicate entity in SPECS"
print("SPECS:", len(SPECS), "| full-refresh published:", len(FULL_REFRESH_ENTITIES),
      "| incremental:", len(INCREMENTAL_ENTITIES), "| total tables:", len(ALL_ENTITIES))

# fan-out ordering: every fanout parent must appear before its child
seen = set()
for s in SPECS:
    if s.fanout:
        assert s.fanout in seen, f"{s.entity} fans out over {s.fanout} which is not collected yet"
    if s.collect:
        seen.add(s.entity)
print("fan-out ordering OK")

# key extractors must not blow up on a plausible row
for s in SPECS:
    row = {"id": 1, "key": "K", "accountId": "a1", "groupId": "g1",
           "_projectId": "10", "_boardId": "2", "_roleId": "3", "name": "n"}
    assert isinstance(s.key(row), str)
print("key extractors OK")

# --- the entity set, pinned -----------------------------------------------
# Every Jira entity this repository lands. Spelled out rather than derived, so
# that adding or dropping one is a deliberate edit here as well as in `specs`:
# each name is a bronze streaming table, and a silver dataset reading a name
# nobody lands builds cleanly and returns nothing.
EXPECTED = """application_roles audit_records boards issue_fields issue_links issue_types
issue_watchers issues permission_schemes priority project_board project_categories
project_components project_permissions project_role_actor project_roles projects
resolutions security_level security_schemes sprints status status_category user_group
users version""".split()
missing = [t for t in EXPECTED if t not in ALL_ENTITIES]
extra = [t for t in ALL_ENTITIES if t not in EXPECTED]
assert not missing, f"the registry no longer lands {missing}"
assert not extra, f"the registry lands {extra}, which this list does not name"
print("entity set:", len(EXPECTED), "tables, registry and list agree")

# --- coverage vs the Databricks managed Jira connector --------------------
# The list above only says the registry matches itself. This one is the check
# with outside information in it: what the managed connector lands, so a gap is
# a decision rather than an oversight. Every gap is named below with the reason,
# and an *unnamed* gap fails - which is what turns "we dropped four entities" from
# a commit message into something the tests hold us to.
REFERENCE = """application_roles boards issue_comments issue_field_values issue_fields
issue_links issue_types issue_watchers issue_worklogs issues permission_schemes priority
project_board project_categories project_components project_permissions project_role_actor
project_roles projects resolutions security_level security_schemes sprints status
status_category user_group users version""".split()

# Deliberately not landed, and why. Each one is reachable from the issue payload
# `bronze_issues` already holds, so the cost was a request per issue for data we
# had - see the commit that dropped them.
NOT_LANDED = {
    "issue_comments": "embedded in the issue payload; comment_count is projected",
    "issue_field_values": "the whole point of the VARIANT payload and conf/<env>.yml",
    "issue_worklogs": "embedded in the issue payload; the time rollups are projected",
}
gap = [t for t in REFERENCE if t not in ALL_ENTITIES]
unexplained = [t for t in gap if t not in NOT_LANDED]
assert not unexplained, (
    f"{unexplained} are landed by the managed connector and not by this one, with "
    "no reason recorded. Add it to NOT_LANDED, or land the entity."
)
stale = [t for t in NOT_LANDED if t not in REFERENCE or t in ALL_ENTITIES]
assert not stale, f"NOT_LANDED explains {stale}, which needs no explaining any more"
print("vs the managed connector:", len(gap), "deliberate gaps,",
      len([t for t in ALL_ENTITIES if t not in REFERENCE]), "extra")

# --- timezone / JQL rendering ---------------------------------------------
from jira_lakehouse.extract.state import jql_timestamp, floor_to_minute, window_start
t = datetime(2026, 7, 30, 2, 0, 45, 123456, tzinfo=UTC)
print("UTC              ->", jql_timestamp(t, "UTC"))
print("Asia/Singapore   ->", jql_timestamp(t, "Asia/Singapore"))
print("America/New_York ->", jql_timestamp(t, "America/New_York"))
assert jql_timestamp(t, "UTC") == "2026-07-30 02:00"
assert jql_timestamp(t, "Asia/Singapore") == "2026-07-30 10:00"
assert window_start(t, timedelta(minutes=90), datetime(1990,1,1,tzinfo=UTC)).hour == 0
assert window_start(None, timedelta(minutes=90), datetime(1990,1,1,tzinfo=UTC)).year == 1990
print("timezone/window OK")

# --- landing writer round-trip -------------------------------------------
from jira_lakehouse.extract.landing import LandingWriter
root = tempfile.mkdtemp()
with LandingWriter(root, "run42") as w:
    w.write("issues", 10042, {"id": "10042", "key": "ABC-1",
                              "fields": {"summary": "hi", "updated": "2026-07-30T09:15:22.123+0800"}})
    w.write("issue_watchers", "10042:acc1", {"issueId": "10042", "accountId": "acc1"},
            parent_key=10042)
    w.tombstone("issues", 999)

files = sorted(glob.glob(f"{root}/**/*.jsonl.gz", recursive=True))
print("files written:", len(files))
recs = []
for f in files:
    with gzip.open(f, "rt") as fh:
        recs += [json.loads(l) for l in fh if l.strip()]
by_op = {}
for r in recs:
    by_op.setdefault((r["_entity"], r["_op"]), 0)
    by_op[(r["_entity"], r["_op"])] += 1
print("records:", by_op)
assert ("issues", "D") in by_op
assert all(r["_seq"] and r["_row_seq"] for r in recs)
assert not glob.glob(f"{root}/_staging/**", recursive=True) or not os.path.isdir(f"{root}/_staging/run42")
tomb = [r for r in recs if r["_op"] == "D"][0]
assert tomb["_payload"] is None and tomb["_key"] == "999"
print(json.dumps(recs[0], indent=2)[:420])
print("landing OK")
