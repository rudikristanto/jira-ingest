import sys, json, gzip, glob, os, tempfile
from datetime import datetime, UTC, timedelta
sys.path.insert(0, "src")

# --- specs registry sanity -------------------------------------------------
from jira_bronze.specs import SPECS, ALL_ENTITIES, FULL_REFRESH_ENTITIES, INCREMENTAL_ENTITIES
names = [s.entity for s in SPECS]
assert len(names) == len(set(names)), "duplicate entity in SPECS"
print("SPECS:", len(SPECS), "| full-refresh published:", len(FULL_REFRESH_ENTITIES),
      "| incremental:", len(INCREMENTAL_ENTITIES), "| total tables:", len(ALL_ENTITIES))

# fan-out ordering: every fanout parent must appear before its child
seen = set()
for s in SPECS:
    if s.fanout:
        for parent in s.fanout.split("*"):
            assert parent in seen, f"{s.entity} fans out over {parent} which is not collected yet"
    if s.collect:
        seen.add(s.entity)
print("fan-out ordering OK")

# key extractors must not blow up on a plausible row
for s in SPECS:
    row = {"id": 1, "key": "K", "accountId": "a1", "groupId": "g1",
           "_projectId": "10", "_boardId": "2", "_roleId": "3", "name": "n"}
    assert isinstance(s.key(row), str)
print("key extractors OK")

# --- coverage vs the Databricks reference ---------------------------------
REFERENCE = """application_roles boards issue_comments issue_field_values issue_fields
issue_links issue_types issue_watchers issue_worklogs issues permission_schemes priority
project_board project_categories project_components project_permissions project_role_actor
project_roles projects resolutions security_level security_schemes sprints status
status_category user_group users version""".split()
missing = [t for t in REFERENCE if t not in ALL_ENTITIES]
extra = [t for t in ALL_ENTITIES if t not in REFERENCE]
print("missing vs reference:", missing or "none")
print("extra (on top of reference):", extra)
assert not missing

# --- timezone / JQL rendering ---------------------------------------------
from jira_bronze.state import jql_timestamp, floor_to_minute, window_start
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
from jira_bronze.landing import LandingWriter
root = tempfile.mkdtemp()
with LandingWriter(root, "run42") as w:
    w.write("issues", 10042, {"id": "10042", "key": "ABC-1",
                              "fields": {"summary": "hi", "updated": "2026-07-30T09:15:22.123+0800"}})
    w.write("issue_comments", 555, {"issueId": "10042", "body": {"type": "doc"}}, parent_key=10042)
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
