"""The audit log feed: incremental, refused politely, landing layer only.

No Jira, no Spark. A fake `/auditing/record` serves synthetic records the way the
real endpoint does - `offset`/`limit`, newest first, closed `from`/`to` bounds -
and an in-memory watermark table stands in for Delta.

Three properties are worth this file. **A refused token must not fail the run**,
which is the whole reason this feed is separate: a service account with Browse
Projects but not *Administer Jira* is the common case, not a fault. **Offset
pagination must not skip records**, which only holds because every read is bounded
at `run_start` - the real feed grows at the head, as the fake does. And **the
entity stops at raw**: no curated table and no silver view, so nothing else in the
graph can start depending on a feed that is empty on half the sites that deploy
this.
"""

import glob
import gzip
import json
import logging
import os
import sys
import tempfile
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

sys.path.insert(0, "src")

# The log lines are half the point of this file - "logged, not raised" is the
# behaviour under test - so send them to stdout, in order with the assertions.
logging.basicConfig(
    level=logging.INFO, format="  log | %(levelname)-7s %(message)s",
    stream=sys.stdout, force=True,
)

from jira_lakehouse.extract import audit
from jira_lakehouse.extract.audit import (
    ENTITY,
    AuditLogExtractor,
    AuditLogUnavailable,
    audit_timestamp,
    extract_audit_log,
)
from jira_lakehouse.extract.client import JiraError
from jira_lakehouse.extract.landing import LandingWriter
from jira_lakehouse.extract.settings import Settings
from jira_lakehouse.specs import (
    ALL_ENTITIES,
    FULL_REFRESH_ENTITIES,
    INCREMENTAL_ENTITIES,
    RAW_ONLY_ENTITIES,
)

# --------------------------------------------------------------------------
# 1. The timestamp format `from` / `to` want
# --------------------------------------------------------------------------

T = datetime(2026, 8, 10, 2, 30, 45, 123456, tzinfo=UTC)
assert audit_timestamp(T) == "2026-08-10T02:30:45.000+0000", audit_timestamp(T)
# The same instant in another zone must render identically. This is the difference
# from a JQL literal, which Jira evaluates in the token owner's timezone.
assert audit_timestamp(T.astimezone(ZoneInfo("Asia/Singapore"))) == audit_timestamp(T)
print("audit_timestamp     :", audit_timestamp(T), "- UTC, explicit offset, no tz lookup")


# --------------------------------------------------------------------------
# 2. Fakes
# --------------------------------------------------------------------------

STAMP = "%Y-%m-%dT%H:%M:%S.%f%z"


def _parse(text):
    return datetime.strptime(text, STAMP)  # noqa: DTZ007 - STAMP ends in %z


class FakeState:
    def __init__(self):
        self.marks = {}
        self.advances = []

    def watermark(self, entity, default=None):
        return self.marks.get(entity, default)

    def advance(self, entity, watermark_utc, *, run_id, rows_landed=0, notes=""):
        self.advances.append((entity, watermark_utc, rows_landed, notes))
        current = self.marks.get(entity)
        if current is None or watermark_utc > current:  # mirrors the MERGE
            self.marks[entity] = watermark_utc


class FakeJira:
    """`/rest/api/3/auditing/record` as documented.

    Newest first, `offset`/`limit` paging, a `total` for the whole filter, and both
    date bounds honoured - the combination the extractor's closed upper bound
    exists to make safe.
    """

    def __init__(self, records, status=200, error=None):
        self.records = records  # {id: created}
        self.status = status
        self.error = error
        self.calls = []

    def request(self, method, path, *, params=None, json_body=None, allow_status=()):
        assert method == "GET", method
        assert path == audit.AUDIT_PATH, path
        self.calls.append(dict(params or {}))

        if self.error is not None:
            raise self.error
        if self.status != 200:
            # The extractor must have asked to handle this status itself.
            # Otherwise the real client raises and the whole run dies here.
            assert self.status in allow_status, f"{self.status} is not tolerated"
            return self.status, None

        p = self.calls[-1]
        lo, hi = _parse(p["from"]), _parse(p["to"])
        window = sorted(
            ((rid, made) for rid, made in self.records.items() if lo <= made <= hi),
            key=lambda kv: kv[1],
            reverse=True,
        )
        page = window[p["offset"] : p["offset"] + p["limit"]]
        return 200, {
            "offset": p["offset"],
            "limit": p["limit"],
            "total": len(window),
            "records": [
                {
                    "id": rid,
                    "created": made.strftime(STAMP),
                    "summary": f"record {rid}",
                    "category": "user management",
                }
                for rid, made in page
            ],
        }


def make_cfg(**over):
    base = {
        "site_url": "https://acme.atlassian.net", "email": "a@b.c", "api_token": "t",
        "catalog": "main", "schema": "bronze", "volume": "jira_raw", "run_id": "test",
        "lookback_minutes": 90, "backfill_chunk_days": 30,
    }
    base.update(over)
    return Settings(**base)


def landed(root):
    """Every audit record in the volume, as `{record id: rows landed for it}`."""
    counts = {}
    for path in glob.glob(f"{root}/{ENTITY}/**/*.jsonl.gz", recursive=True):
        with gzip.open(path, "rt") as fh:
            for line in fh:
                if line.strip():
                    rec = json.loads(line)
                    assert rec["_entity"] == ENTITY
                    assert rec["_op"] == "U", "audit records are never tombstoned"
                    assert rec["_parent_key"] is None, "audit records have no parent"
                    counts[rec["_key"]] = counts.get(rec["_key"], 0) + 1
    return counts


def run(jira, state, cfg, root, run_id, *, clock):
    """One audit-log extraction through the real entry point, clock frozen."""
    real = audit.floor_to_minute
    audit.floor_to_minute = lambda _dt: clock
    try:
        with LandingWriter(root, run_id) as writer:
            return extract_audit_log(jira, writer, state, cfg)
    finally:
        audit.floor_to_minute = real


# --------------------------------------------------------------------------
# 3. Steady state: one window, everything in it, watermark at run_start
# --------------------------------------------------------------------------

CLOCK = datetime(2026, 8, 10, 12, 0, tzinfo=UTC)
RECENT = {str(500 + i): CLOCK - timedelta(minutes=10 * (i + 1)) for i in range(5)}

root = tempfile.mkdtemp()
state = FakeState()
state.marks[ENTITY] = CLOCK - timedelta(hours=1)
jira = FakeJira(RECENT)

total = run(jira, state, make_cfg(), root, "steady", clock=CLOCK)
assert total == 5, total
assert set(landed(root)) == set(RECENT), landed(root)
assert len(jira.calls) == 1, f"one window, one page, got {len(jira.calls)} calls"
assert state.marks[ENTITY] == CLOCK, state.marks[ENTITY]

# The lookback overlap is applied, and the upper bound is the frozen clock.
call = jira.calls[0]
assert _parse(call["from"]) == CLOCK - timedelta(hours=1, minutes=90), call["from"]
assert _parse(call["to"]) == CLOCK, call["to"]
assert call["limit"] == audit.PAGE_SIZE and call["offset"] == 0
print("steady state        : 1 request, 5 records, watermark ->", CLOCK.isoformat())

# Running again re-reads the overlap on purpose. The same records land a second
# time with a higher `_seq`, which is why reading raw_audit_log means "newest row
# per _key" rather than "every row".
assert run(jira, state, make_cfg(), root, "again", clock=CLOCK) == 5
assert set(landed(root).values()) == {2}, landed(root)
assert state.marks[ENTITY] == CLOCK
print("re-run              : overlap re-read, 2 rows per record, dedupe on _key")

# A watermark ahead of the clock plans no windows at all and asks nothing.
ahead = FakeState()
ahead.marks[ENTITY] = CLOCK + timedelta(hours=3)
jira_ahead = FakeJira(RECENT)
assert run(jira_ahead, ahead, make_cfg(), tempfile.mkdtemp(), "ahead", clock=CLOCK) == 0
assert jira_ahead.calls == [], "nothing to do means no requests"
print("watermark ahead     : 0 windows, 0 requests")


# --------------------------------------------------------------------------
# 4. Offset pagination: no skips, no duplicates, offsets advance
# --------------------------------------------------------------------------
# The feed answers newest first, so an unbounded read would shift every row down
# as records arrive - which an offset cursor cannot see. The closed upper bound is
# what makes the cursor safe; pages of 2 over 7 records prove it walks.

MANY = {str(900 + i): CLOCK - timedelta(minutes=i + 1) for i in range(7)}

root2 = tempfile.mkdtemp()
state2 = FakeState()
state2.marks[ENTITY] = CLOCK - timedelta(hours=2)
jira2 = FakeJira(MANY)

real_page = audit.PAGE_SIZE
audit.PAGE_SIZE = 2
try:
    total = run(jira2, state2, make_cfg(), root2, "paged", clock=CLOCK)
finally:
    audit.PAGE_SIZE = real_page

counts = landed(root2)
assert total == 7, total
assert set(counts) == set(MANY), counts
assert set(counts.values()) == {1}, f"a record landed twice: {counts}"
assert [c["offset"] for c in jira2.calls] == [0, 2, 4, 6], jira2.calls
print("offset pagination   : 7 records over pages of 2, offsets",
      [c["offset"] for c in jira2.calls], "- each landed once")


# --------------------------------------------------------------------------
# 5. A first run is windowed and check-pointed per window
# --------------------------------------------------------------------------
# With no watermark the floor is `audit_log_initial_days` back - not the start of
# the site's history, because Jira discards audit records long before that.

root3 = tempfile.mkdtemp()
state3 = FakeState()
OLD = {
    "1": CLOCK - timedelta(days=80),   # inside a 90-day floor
    "2": CLOCK - timedelta(days=40),
    "3": CLOCK - timedelta(days=1),
    "4": CLOCK - timedelta(days=400),  # older than the floor: never asked for
}
jira3 = FakeJira(OLD)

total = run(jira3, state3, make_cfg(audit_log_initial_days=90), root3, "first", clock=CLOCK)
assert total == 3, f"expected the three records inside the floor, got {total}"
assert set(landed(root3)) == {"1", "2", "3"}, landed(root3)
assert len(jira3.calls) == 3, f"90 days at 30-day chunks is 3 windows, got {len(jira3.calls)}"
assert _parse(jira3.calls[0]["from"]) == CLOCK - timedelta(days=90)
assert _parse(jira3.calls[-1]["to"]) == CLOCK
# One check-point per window, at that window's end, and never backwards.
marks = [w for _e, w, _r, _n in state3.advances]
assert len(marks) == 3 and marks == sorted(marks) and marks[-1] == CLOCK, marks
print("first run           : 3 windows over 90 days, 3 check-points, 3 records "
      "(a fourth predates the floor)")

# An explicit initial_load_from that is *later* than the floor wins: both are
# floors, and the later one holds.
jira3b = FakeJira(OLD)
run(jira3b, FakeState(),
    make_cfg(audit_log_initial_days=365, initial_load_from="2026-08-01"),
    tempfile.mkdtemp(), "explicit", clock=CLOCK)
assert _parse(jira3b.calls[0]["from"]) == datetime(2026, 8, 1, tzinfo=UTC)
print("initial_load_from   : the later floor wins ->", jira3b.calls[0]["from"])


# --------------------------------------------------------------------------
# 6. THE ONE THAT MATTERS: a refused token does not fail the run
# --------------------------------------------------------------------------

for status in (401, 403, 404):
    root4 = tempfile.mkdtemp()
    state4 = FakeState()
    jira4 = FakeJira({}, status=status)

    total = run(jira4, state4, make_cfg(), root4, f"refused{status}", clock=CLOCK)

    assert total == 0, total
    assert landed(root4) == {}, "nothing should land"
    assert ENTITY not in state4.marks, "a refusal must not advance the watermark"
    # Asked once, not once per window: 365 days at 30-day chunks would be 13.
    assert len(jira4.calls) == 1, f"{status}: asked {len(jira4.calls)} times"
    # And the landing directory exists anyway, so Auto Loader has a path to read.
    assert os.path.isdir(f"{root4}/{ENTITY}"), "the entity directory must exist"
print("refused token       : 401/403/404 each -> logged, 1 request, run intact, "
      "watermark untouched, directory present")

# The extractor itself still raises - it is `extract_audit_log` that decides a
# refusal is survivable, and that decision is the feature.
with LandingWriter(tempfile.mkdtemp(), "direct") as w:
    ex = AuditLogExtractor(FakeJira({}, status=403), w, FakeState(), make_cfg())
    ex.run_start = CLOCK
    try:
        ex.run()
    except AuditLogUnavailable as exc:
        assert exc.status == 403, exc
    else:
        raise AssertionError("the extractor should surface a refusal to its caller")
print("the class itself    : raises AuditLogUnavailable(403); the wrapper absorbs it")

# Any other failure is swallowed too - a side feed must not cost an hour of issue
# ingestion - but it is logged as an error rather than a warning.
root5 = tempfile.mkdtemp()
state5 = FakeState()
jira5 = FakeJira({}, error=JiraError(500, audit.AUDIT_PATH, "internal server error"))
assert run(jira5, state5, make_cfg(), root5, "boom", clock=CLOCK) == 0
assert ENTITY not in state5.marks
print("5xx after retries   : swallowed, watermark untouched, run continues")

jira6 = FakeJira({}, error=RuntimeError("something nobody predicted"))
assert run(jira6, FakeState(), make_cfg(), tempfile.mkdtemp(), "unforeseen", clock=CLOCK) == 0
print("unforeseen error    : swallowed, run continues")

# Switched off: no requests at all, but the directory is still created.
root7 = tempfile.mkdtemp()
jira7 = FakeJira(RECENT)
assert run(jira7, FakeState(), make_cfg(audit_log=False), root7, "off", clock=CLOCK) == 0
assert jira7.calls == [], "disabled means no requests"
assert os.path.isdir(f"{root7}/{ENTITY}")
print("--audit-log=false   : 0 requests, directory still present")


# --------------------------------------------------------------------------
# 7. Records without an id are dropped rather than landed unkeyed
# --------------------------------------------------------------------------

class NoIdJira(FakeJira):
    def request(self, method, path, **kw):
        self.calls.append(dict(kw.get("params") or {}))
        return 200, {"total": 2, "records": [{"summary": "no id"}, {"id": 7, "summary": "ok"}]}


root8 = tempfile.mkdtemp()
state8 = FakeState()
state8.marks[ENTITY] = CLOCK - timedelta(minutes=30)
assert run(NoIdJira({}), state8, make_cfg(), root8, "noid", clock=CLOCK) == 1
assert set(landed(root8)) == {"7"}, landed(root8)
print("record with no id   : dropped, the keyed one still lands")


# --------------------------------------------------------------------------
# 8. The entity stops at the landing layer
# --------------------------------------------------------------------------

assert RAW_ONLY_ENTITIES == (ENTITY,), RAW_ONLY_ENTITIES
assert ENTITY in ALL_ENTITIES, "00_raw.py iterates ALL_ENTITIES - no landing table otherwise"
assert ENTITY not in INCREMENTAL_ENTITIES
assert ENTITY not in FULL_REFRESH_ENTITIES, "would publish a curated table and a dimension"
print(f"registry            : {ENTITY} is raw-only - no curated table, no silver view")
print("\nAUDIT LOG OK        : incremental, windowed, check-pointed, and unable to "
      "fail the run")
