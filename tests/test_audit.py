"""Audit-log extraction and the issue deletes read out of it.

Delete detection is the most dangerous code path in the repo, and moving it from
reconciliation to the audit log changed *which* mistakes are possible, not
whether they matter. The old failure was destructive - a permission change read
as a mass deletion - and is now structurally impossible, because a permission
change does not write an `ISSUE_DELETE` record. The new failures are quieter and
all point the same way: a delete that is reported and silently not applied.

So these tests are mostly about not losing deletes: the 1000-record ceiling the
endpoint refuses to page past, the key-to-id resolution `bronze_issues` is needed
for, and the run ordering that stops a stale search hit from resurrecting an
issue that was just tombstoned.

No Jira, no Spark - a fake client serving a fixed set of audit records and an
in-memory stand-in for the two Delta tables.
"""

import glob
import gzip
import json
import sys
import tempfile
import types
from datetime import UTC, datetime, timedelta

sys.path.insert(0, "src")

from jira_lakehouse.extract import settings as settings_mod
from jira_lakehouse.extract.audit import (
    ISSUE_DELETE_TYPE,
    AuditExtractor,
    BronzeIssuesUnreadable,
    audit_timestamp,
    extract_audit,
)
from jira_lakehouse.extract.landing import LandingWriter
from jira_lakehouse.extract.settings import Settings

PARAM_FMT = "%Y-%m-%dT%H:%M:%S.%f%z"
NOW = datetime.now(UTC).replace(second=0, microsecond=0)

# --------------------------------------------------------------------------
# Fakes
# --------------------------------------------------------------------------


def record(rid, created, type_name, name, *, category="issue", summary=None, item_id=None):
    """One audit record, in the shape /auditing/record actually returns.

    Note what `objectItem` carries: a `name` (the issue key) and no `id`. That is
    the observed shape for ISSUE_DELETE, and it is the whole reason a bronze
    lookup exists.
    """
    object_item = {"name": name, "typeName": type_name}
    if item_id is not None:
        object_item["id"] = item_id
    return {
        "_created": created,
        "id": rid,
        "summary": summary or "Deleted Jira issue",
        "remoteAddress": "127.0.0.1",
        "authorAccountId": "5b10a2844c20165700ede21g",
        "created": created.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "+0000",
        "category": category,
        "eventSource": "",
        "objectItem": object_item,
    }


class FakeClient:
    """Serves audit records out of a window, honouring offset/limit.

    `total` is site-wide, exactly as the real endpoint reports it: `from`/`to`
    filter the records and are then ignored by the count (pitfall §20). An
    implementation that decides anything on `total` sees "over the ceiling" on
    every window forever.

    `page_cap` models the other trap in `_sweep`: a site that returns fewer rows
    than the `limit` asked for, which must not be read as the end of the window.
    """

    def __init__(self, records, page_cap=1000):
        self.records = sorted(records, key=lambda r: r["_created"])
        self.page_cap = page_cap
        self.calls = []

    def get(self, path, *, params=None, **kw):
        assert path == "/rest/api/3/auditing/record", path
        assert "from" in params and "to" in params, "every sweep must be bounded"
        start = datetime.strptime(params["from"], PARAM_FMT)
        end = datetime.strptime(params["to"], PARAM_FMT)
        self.calls.append((start, end, params["offset"], params["limit"]))

        window = [r for r in self.records if start <= r["_created"] <= end]
        page = window[params["offset"] : params["offset"] + min(params["limit"], self.page_cap)]
        return {
            "offset": params["offset"],
            "limit": params["limit"],
            "total": len(self.records),
            "records": [{k: v for k, v in r.items() if k != "_created"} for r in page],
        }


class FakeSpark:
    """Stands in for the bronze issues table, which is append-only.

    The sweep does not get "the current issues" handed to it - it reads landed
    payloads and works out which id a key belongs to itself. This fake checks the
    shape of that read rather than executing it: that the key comes out of the
    payload VARIANT, that the tombstone test is by arrival descending, that
    tombstoned ids are excluded, and that the read is *not* narrowed to the newest
    row per issue - keeping every key an id ever carried is what lets the
    ambiguity guard see two claimants for a vacated key.

    `issue_rows` takes `(issue_key, issue_id)` or `(issue_key, issue_id,
    observed_at)`. Without a third element the pairing has no observation time,
    which is the "we cannot tell" case, and the staleness guard leaves it alone.
    """

    def __init__(self, issue_rows, readable=True, error="[TABLE_OR_VIEW_NOT_FOUND]"):
        self.issue_rows = [tuple(r) + (None,) * (3 - len(r)) for r in issue_rows]
        self.readable = readable
        #: Spark puts the condition in front of the message, and the extractor
        #: reads it to tell "not created yet" (defer) from "read failed" (raise).
        self.error = error
        self.reads = 0

    def table(self, name):
        if not self.readable:
            raise RuntimeError(f"{self.error} {name}")
        self.reads += 1
        rows = list(self.issue_rows)

        class DF:
            def __init__(self, stage="raw"):
                self.stage = stage

            def selectExpr(self, *cols):  # noqa: N802 - Spark's spelling
                if self.stage == "raw":
                    sql = " ".join(cols)
                    assert "_key AS issue_id" in sql, cols
                    assert "'$.key'" in sql, "the issue key must come off the payload"
                    assert "_seq DESC, _row_seq DESC" in sql, "not ranked by arrival"
                    assert "observed_at" in sql, "no observation time to date a key by"
                    assert "_rn" not in sql, (
                        "narrowed to the newest row per issue - that erases the "
                        "vacated key the ambiguity guard exists to catch"
                    )
                    return DF("projected")
                assert self.stage == "aggregated", self.stage
                assert list(cols) == [
                    "issue_key",
                    "issue_id",
                    "`max(observed_at)` AS observed_at",
                ], cols
                return DF("final")

            def where(self, cond):
                assert "_rn = 1" not in cond, "still the newest row per issue only"
                assert "_newest_op" in cond, "tombstoned issues are not excluded"
                return self

            def groupBy(self, *cols):  # noqa: N802 - Spark's spelling
                assert list(cols) == ["issue_key", "issue_id"], cols
                return self

            def agg(self, spec):
                assert spec == {"observed_at": "max"}, spec
                return DF("aggregated")

            def collect(self):
                return rows

        return DF()


class FakeState:
    def __init__(self, spark, watermarks=None):
        self.spark = spark
        self.advances = []
        self.watermarks = watermarks or {}

    def watermark(self, entity, default=None):
        return self.watermarks.get(entity, default)

    def advance(self, entity, wm, *, run_id, rows_landed=0, notes=""):
        self.advances.append((entity, wm, rows_landed, notes))


def cfg(**over):
    base = dict(
        site_url="https://acme.atlassian.net", email="a@b.c", api_token="t",
        catalog="main", schema="bronze", volume="jira_raw", run_id="r1",
        max_deletes_per_run=5000, audit_chunk_days=1, audit_initial_days=30,
    )
    base.update(over)
    return Settings(**base)


def landed(root):
    """Every record written to the volume, by entity."""
    out = {}
    for path in glob.glob(f"{root}/**/*.jsonl.gz", recursive=True):
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    rec = json.loads(line)
                    out.setdefault(rec["_entity"], []).append(rec)
    return out


def run(records, spark, conf=None, watermarks=None, page_cap=1000):
    conf = conf or cfg()
    root = tempfile.mkdtemp()
    client = FakeClient(records, page_cap=page_cap)
    state = FakeState(spark, watermarks or {"audit_records": NOW - timedelta(hours=2)})
    with LandingWriter(root, conf.run_id) as writer:
        stats = extract_audit(client, writer, state, conf)
    return stats, landed(root), client, state


# --------------------------------------------------------------------------
# 1. The happy path: a delete resolves through bronze and is tombstoned
# --------------------------------------------------------------------------

spark = FakeSpark([("UTS-3", "10500"), ("UTS-4", "10501")])
stats, files, client, state = run([record(56466, NOW - timedelta(minutes=30), "ISSUE_DELETE", "UTS-3")], spark)

tombstones = [r for r in files.get("issues", []) if r["_op"] == "D"]
print("1. ISSUE_DELETE for UTS-3, which bronze holds as id 10500")
print(f"   tombstones           : {[r['_key'] for r in tombstones]}")
print(f"   audit records landed : {len(files.get('audit_records', []))}")
assert stats["tombstoned"] == 1
assert [r["_key"] for r in tombstones] == ["10500"], "the tombstone must carry the numeric id"
assert len(files["audit_records"]) == 1, "the audit record itself must land too"
assert files["audit_records"][0]["_key"] == "56466"
print("   PASS - key resolved to id, both rows landed\n")

# --------------------------------------------------------------------------
# 2. THE QUESTION: the deleted issue was never ingested
#
# Created and deleted between two runs, so it never entered a search window and
# bronze has no row for it. There is no id to tombstone and nothing to delete.
# The audit record still lands - the evidence is kept even though no action
# follows from it - and the run does not fail.
# --------------------------------------------------------------------------

spark = FakeSpark([("UTS-3", "10500")])
stats, files, client, state = run(
    [record(56467, NOW - timedelta(minutes=20), "ISSUE_DELETE", "UTS-99")], spark
)

print("2. ISSUE_DELETE for UTS-99, which was never ingested")
print(f"   issue deletes seen : {stats['issue_deletes']}")
print(f"   unresolved         : {stats['unresolved']}")
print(f"   tombstones         : {len([r for r in files.get('issues', []) if r['_op'] == 'D'])}")
assert stats["issue_deletes"] == 1
assert stats["unresolved"] == 1
assert stats["tombstoned"] == 0
assert "issues" not in files, "no tombstone may be written for an id we do not have"
assert len(files["audit_records"]) == 1, "the audit record still lands"
print("   PASS - no tombstone, no error, evidence retained\n")

# --------------------------------------------------------------------------
# 3. objectItem.id short-circuits the lookup entirely
# --------------------------------------------------------------------------

spark = FakeSpark([])
stats, files, client, state = run(
    [record(56468, NOW - timedelta(minutes=10), "ISSUE_DELETE", "UTS-7", item_id="10777")], spark
)
print("3. the same record, but Jira populated objectItem.id")
print(f"   tombstones      : {[r['_key'] for r in files['issues']]}")
print(f"   bronze reads    : {spark.reads}")
assert [r["_key"] for r in files["issues"]] == ["10777"]
assert spark.reads == 0, "an id on the record means bronze never needs to be read"
print("   PASS - id used directly, no Spark read\n")

# --------------------------------------------------------------------------
# 4. One key, two ids: refuse rather than delete the wrong issue
#
# Reachable when an issue leaves a project and a later issue takes the key it
# vacated. Deleting the wrong one is worse than deleting neither.
# --------------------------------------------------------------------------

spark = FakeSpark([("UTS-3", "10500"), ("UTS-3", "20500")])
stats, files, client, state = run(
    [record(56469, NOW - timedelta(minutes=5), "ISSUE_DELETE", "UTS-3")], spark
)
print("4. UTS-3 maps to two issue ids in bronze")
print(f"   ambiguous  : {stats['ambiguous']}")
print(f"   tombstones : {len(files.get('issues', []))}")
assert stats["ambiguous"] == 1 and stats["tombstoned"] == 0 and "issues" not in files
print("   PASS - refused to guess\n")

# --------------------------------------------------------------------------
# 5. typeName decides, not the summary or the category
#
# `summary` and `category` are display text and are localised to the site's admin
# language. Keying on either would stop delete detection dead on a non-English
# site, and it would look like a site with no deletions.
# --------------------------------------------------------------------------

spark = FakeSpark([("UTS-3", "10500"), ("UTS-5", "10505")])
stats, files, client, state = run(
    [
        # Same summary and category, different event: an issue being *updated*.
        record(1, NOW - timedelta(minutes=40), "ISSUE_UPDATED", "UTS-3"),
        # A different category entirely - the kind of record that explains why
        # issues disappear from view without being deleted.
        record(2, NOW - timedelta(minutes=39), "PERMISSION_SCHEME", "Default scheme",
               category="permissions", summary="Permission scheme updated"),
        record(3, NOW - timedelta(minutes=38), ISSUE_DELETE_TYPE, "UTS-5"),
    ],
    spark,
)
print("5. three records, one of them an actual delete")
print(f"   audit records landed : {len(files['audit_records'])}")
print(f"   tombstones           : {[r['_key'] for r in files['issues']]}")
assert len(files["audit_records"]) == 3, "every category is landed, not just issue events"
assert [r["_key"] for r in files["issues"]] == ["10505"]
assert stats["issue_deletes"] == 1
print("   PASS - only the ISSUE_DELETE acted on, all three kept\n")

# --------------------------------------------------------------------------
# 6. The 1000-record ceiling: bisect the window rather than truncate it
#
# The endpoint refuses to page past 1000 and offers no cursor. An implementation
# that took the ceiling page and moved on would lose the rest of the window
# silently - including any deletes in it. The signal has to be the number of
# records actually handed over, since `total` cannot be believed.
# --------------------------------------------------------------------------

base = NOW - timedelta(hours=2)
bulk = [
    record(1000 + i, base + timedelta(seconds=i * 3), "ISSUE_UPDATED", f"UTS-{i}")
    for i in range(1500)
]
bulk.append(record(9999, base + timedelta(seconds=10), ISSUE_DELETE_TYPE, "UTS-3"))

spark = FakeSpark([("UTS-3", "10500")])
stats, files, client, state = run(bulk, spark)

ids = [r["_key"] for r in files["audit_records"]]
print("6. 1501 records in the window, ceiling is 1000")
print(f"   windows swept   : {stats['windows']} (split {stats['windows_split']} time(s))")
print(f"   api calls       : {len(client.calls)}")
print(f"   records landed  : {len(ids)} distinct: {len(set(ids))}")
assert stats["windows_split"] >= 1, "a window over the ceiling must be split"
# Halves share their seam, so a record landing on one is written twice. Landing
# it twice is the safe direction, and `silver_audit_records` keeps the newest row
# per record id; landing it zero times is the failure this test exists for.
assert set(ids) == {str(r["id"]) for r in bulk}, "every record must be collected"
assert len(ids) >= len(set(ids)), "duplicates at a seam are expected, gaps are not"
assert stats["tombstoned"] == 1, "the delete buried in the overflow must still be found"
for _start, _end, offset, limit in client.calls:
    assert limit <= 1000 and offset < 1000, "never ask past the documented ceiling"
print("   PASS - split until each half fit, nothing dropped\n")

# --------------------------------------------------------------------------
# 7. A page shorter than the limit is not the end of the window
#
# Jira is under no obligation to send 1000 rows just because we asked for 1000.
# Paging until a page comes back *empty* survives that; stopping on a short page
# does not, and the window is under the ceiling so no split would rescue it.
# --------------------------------------------------------------------------

spark = FakeSpark([("UTS-3", "10500")])
capped = [
    record(2000 + i, base + timedelta(seconds=i * 5), "ISSUE_UPDATED", f"UTS-{i}")
    for i in range(250)
]
capped.append(record(8888, base + timedelta(seconds=900), ISSUE_DELETE_TYPE, "UTS-3"))
stats, files, client, state = run(capped, spark, page_cap=100)

print("7. the site caps pages at 100 while 251 records sit in the window")
print(f"   api calls      : {len(client.calls)}")
print(f"   records landed : {len(files['audit_records'])}")
assert len(files["audit_records"]) == 251, "must page until the window is exhausted"
assert stats["tombstoned"] == 1
assert stats["windows_split"] == 0, "a window under the ceiling is never split"
print("   PASS - paged past the server-side cap\n")

# --------------------------------------------------------------------------
# 7b. `total` is site-wide, so nothing may be decided on it
#
# The regression this exists for: `from`/`to` filter the records but not the
# count, so `total` sits above the 1000 ceiling on any real site whatever window
# is asked for. Splitting on it bisects every window down to MIN_WINDOW - ~2^17
# requests for one day, an error logged at every leaf - while the window in front
# of it holds five records.
# --------------------------------------------------------------------------

spark = FakeSpark([("UTS-3", "10500")])
noisy = [
    # Long expired out of the swept window, but still counted by `total`.
    record(4000 + i, NOW - timedelta(days=20) + timedelta(seconds=i), "USER_CREATED", "u")
    for i in range(1200)
]
noisy += [
    record(5000 + i, NOW - timedelta(minutes=30 - i), "ISSUE_UPDATED", f"UTS-{i}")
    for i in range(4)
]
noisy.append(record(5999, NOW - timedelta(minutes=10), ISSUE_DELETE_TYPE, "UTS-3"))
stats, files, client, state = run(noisy, spark)

print("7b. total=1205 site-wide, 5 records inside the swept window")
print(f"   api calls       : {len(client.calls)} (split {stats['windows_split']} time(s))")
print(f"   records landed  : {len(files['audit_records'])}")
assert stats["windows_split"] == 0, "a site-wide total must not trigger a single split"
assert stats["windows_truncated"] == 0, "nothing was truncated - nothing to alert on"
assert len(client.calls) <= 4, f"one window, one page, one empty page: {len(client.calls)}"
assert len(files["audit_records"]) == 5, "the five records in the window, once each"
assert stats["tombstoned"] == 1
print("   PASS - the split decision reads records handed over, not `total`\n")

# --------------------------------------------------------------------------
# 8. Deletes outrank the issue rows landed earlier in the same run
#
# The resurrection hazard: Jira's search index is eventually consistent and every
# run re-reads a lookback overlap, so a run can still see an issue that was
# deleted minutes ago. AUTO CDC sequences on (_seq, _row_seq), so whichever
# landed last wins - which is why the audit sweep runs after the issue
# extraction and never before.
# --------------------------------------------------------------------------

root = tempfile.mkdtemp()
spark = FakeSpark([("UTS-3", "10500")])
state = FakeState(spark, {"audit_records": NOW - timedelta(hours=2)})
with LandingWriter(root, "r1") as writer:
    # What extract_incremental would land: a stale search hit for the very issue
    # that is about to be tombstoned.
    writer.write("issues", "10500", {"id": "10500", "key": "UTS-3"})
    AuditExtractor(
        FakeClient([record(56470, NOW - timedelta(minutes=30), ISSUE_DELETE_TYPE, "UTS-3")]),
        writer,
        state,
        cfg(),
    ).run()

rows = sorted(landed(root)["issues"], key=lambda r: (r["_seq"], r["_row_seq"]))
print("8. a stale search hit and a tombstone for the same issue, one run")
print(f"   order by (_seq, _row_seq): {[(r['_op'], r['_row_seq']) for r in rows]}")
assert rows[-1]["_op"] == "D", "the tombstone must be the newest row for the issue"
print("   PASS - the delete wins\n")

# --------------------------------------------------------------------------
# 9. "Could not read bronze" is not the same answer as "no deletes"
#
# The issues table is created by the *bronze pipeline*, which the job runs as the
# `publish_bronze` task, and `publish_bronze` depends on `extract`. So failing the
# extract task when that table is missing skips the pipeline update that would
# have created it, and every run after it fails in the same place: the job cannot
# heal itself. A missing table therefore defers - the deletes are counted, the
# watermark is held behind them, and the window is swept again once it exists.
# --------------------------------------------------------------------------

# 9a. First deployment, or any bronze_table_prefix rename: the name has never been
#     published. The run must survive it, resolve nothing, and check-point nothing.
stats, files, client, state = run(
    [record(56471, NOW - timedelta(minutes=30), ISSUE_DELETE_TYPE, "UTS-3")],
    FakeSpark([], readable=False),
    conf=cfg(bronze_table_prefix="xx_bronze"),
    watermarks={
        "audit_records": NOW - timedelta(hours=2),
        "issues": NOW - timedelta(hours=1),  # issues have landed before: not a first run
    },
)
print("9. the issues table has not been published yet")
print(f"   deferred / tombstoned : {stats['deferred']} / {stats['tombstoned']}")
print(f"   watermark advances    : {state.advances}")
assert stats["deferred"] == 1, "the delete must be counted, not silently dropped"
assert stats["tombstoned"] == 0, "nothing may be tombstoned on a lookup we could not make"
assert stats["unresolved"] == 0, "'not looked up yet' is not 'looked up and absent'"
assert state.advances == [], "a window holding a deferred delete must not check-point"
# The records themselves still land - they are keyed and idempotent, so the
# re-sweep costs requests and nothing else.
assert len(files["audit_records"]) == 1, "audit records land regardless"
print("   PASS - deferred, not dropped, and the watermark stayed put\n")

# 9b. A table that *exists* and still cannot be read is not something a later run
#     will fix, so that one still raises.
try:
    run(
        [record(56472, NOW - timedelta(minutes=30), ISSUE_DELETE_TYPE, "UTS-3")],
        FakeSpark([], readable=False, error="[INSUFFICIENT_PERMISSIONS] no SELECT on"),
        conf=cfg(bronze_table_prefix="bronze"),
        watermarks={
            "audit_records": NOW - timedelta(hours=2),
            "issues": NOW - timedelta(hours=1),
        },
    )
except BronzeIssuesUnreadable as exc:
    assert "main.bronze.bronze_issues" in str(exc), "must name the resolved table"
    assert "no later run" in str(exc), exc
    print("9b. the table exists and the read failed anyway -> raises")
else:
    raise AssertionError("an unreadable issues table must not pass silently")
print("   PASS - 'could not look' is still not 'nothing to delete'\n")

# 9c. Catching up across several windows. The ones before the delete are complete
#     and keep their check-points; the one holding it does not, and the sweep stops
#     there rather than reading windows it is only going to read again.
spark = FakeSpark([], readable=False)
stats, files, client, state = run(
    [record(56473, NOW - timedelta(days=1), ISSUE_DELETE_TYPE, "UTS-3")],
    spark,
    watermarks={
        "audit_records": NOW - timedelta(days=3),
        "issues": NOW - timedelta(hours=1),
    },
)
swept = [a[1] for a in state.advances]
print("9c. four windows to catch up, an unresolvable delete in the third")
print(f"   windows check-pointed : {stats['windows']} of 4, up to {swept[-1] if swept else None}")
assert stats["windows"] == 2, f"the two clean windows must check-point: {stats['windows']}"
# Two empty windows are one request each, the third pages once more for the record
# it found. A fourth window would have added at least one more.
assert len(client.calls) == 4, f"the fourth window must not be swept at all: {client.calls}"
assert swept[-1] < NOW - timedelta(days=1), "the watermark must stay behind the delete"
print("   PASS - the watermark stops at the window it could not resolve\n")

# --------------------------------------------------------------------------
# 10. Window bounds, watermarks and the parameter format
# --------------------------------------------------------------------------

assert audit_timestamp(datetime(2026, 8, 6, 7, 48, 49, tzinfo=UTC)) == "2026-08-06T07:48:49.000+0000"
# Seconds survive, unlike a JQL literal, which is floored to the minute - and so
# do milliseconds, or the two halves of a sub-second split would render as the
# same query and the recursion would spin without the request ever changing.
assert audit_timestamp(datetime(2026, 8, 6, 7, 48, 49, 976000, tzinfo=UTC)).endswith("07:48:49.976+0000")
# Finer than a millisecond floors down, which widens `to` into an overlap.
assert audit_timestamp(datetime(2026, 8, 6, 7, 48, 49, 976543, tzinfo=UTC)).endswith("07:48:49.976+0000")
print("10. from/to render as", audit_timestamp(datetime(2026, 8, 6, 7, 48, 49, tzinfo=UTC)))

spark = FakeSpark([])
stats, files, client, state = run([], spark, watermarks={"audit_records": NOW - timedelta(hours=2)})
entities = [a[0] for a in state.advances]
assert entities == ["audit_records"], entities
assert state.advances[0][1] <= NOW, "the watermark never claims past the run start"
# The lookback overlap is applied, exactly as it is for the issue search.
first_from = client.calls[0][0]
assert first_from < NOW - timedelta(hours=2), "the lookback overlap must be re-read"
print("    watermark advances per window; lookback overlap applied")

# A watermark already past the run start - even after the lookback is subtracted
# from it - is a no-op rather than a sweep of an empty window.
spark = FakeSpark([])
stats, files, client, state = run([], spark, watermarks={"audit_records": NOW + timedelta(hours=3)})
assert not client.calls and not state.advances
print("    a watermark past the run start does nothing")

# The safety cap still applies, even though the evidence is unambiguous.
spark = FakeSpark([(f"UTS-{i}", f"105{i:02d}") for i in range(5)])
stats, files, client, state = run(
    [
        record(3000 + i, NOW - timedelta(minutes=30 - i), ISSUE_DELETE_TYPE, f"UTS-{i}")
        for i in range(5)
    ],
    spark,
    conf=cfg(max_deletes_per_run=2),
)
assert stats["tombstoned"] == 2, stats
print("    --max-deletes-per-run caps tombstones at", stats["tombstoned"])
print("   PASS\n")

# --------------------------------------------------------------------------
# 11. The run order the whole design rests on
#
# Test 8 proves the writer gives the last landed row the highest sequence. This
# proves the entry point actually lands them in that order - issue family first,
# audit sweep after it. Rebinds module globals, so it runs last.
# --------------------------------------------------------------------------

import jira_lakehouse.extract.cli as cli_mod  # noqa: E402


class _NullWriter:
    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


def _order(full_refresh=True):
    calls = []
    cli_mod.build_settings = lambda argv: types.SimpleNamespace(
        site_url="https://acme.atlassian.net", email="a@b.c", api_token="t",
        requests_per_second=8.0, max_retries=6, state_table="main.bronze.jira_sync_state",
        landing_root="/Volumes/main/bronze/jira_raw", run_id="r1",
        full_refresh_reference=full_refresh,
    )
    cli_mod.JiraClient = lambda *a, **k: types.SimpleNamespace(
        request_count=0, close=lambda: None
    )
    cli_mod.SyncState = lambda table: object()
    cli_mod.LandingWriter = lambda root, run_id: _NullWriter()
    cli_mod.extract_incremental = lambda *a, **k: calls.append("incremental")
    cli_mod.extract_audit = lambda *a, **k: calls.append("audit")
    cli_mod.extract_full = lambda *a, **k: calls.append("full")
    cli_mod.extract([])
    return calls


assert _order() == ["incremental", "audit", "full"], _order()
assert _order(full_refresh=False) == ["incremental", "audit"]
print("11. jira-extract runs:", " -> ".join(_order()))
print("    the audit sweep is never ahead of the issue extraction")
print("   PASS\n")

# --------------------------------------------------------------------------
# 12. The knobs reach Settings, and the job passes them
# --------------------------------------------------------------------------

settings_mod._secret = lambda scope, key: "not-a-real-token"
ARGV = ["--site-url=https://acme.atlassian.net", "--secret-scope=s", "--catalog=main"]
built = settings_mod.build_settings([*ARGV, "--audit-chunk-days=7", "--audit-initial-days=90"])
assert (built.audit_chunk_days, built.audit_initial_days) == (7, 90)
# The CLI default must be the pipeline's default, or a hand-run extract looks for
# a table the pipeline never created.
assert settings_mod.build_settings(ARGV).issues_table == "main.bronze.bronze_issues"
assert (
    settings_mod.build_settings([*ARGV, "--bronze-table-prefix=landing"]).issues_table
    == "main.bronze.landing_issues"
)
assert (
    settings_mod.build_settings(
        [*ARGV, "--bronze-table-prefix=", "--bronze-table-suffix=v2"]
    ).issues_table
    == "main.bronze.issues_v2"
)

import os  # noqa: E402

RESOURCES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "resources")
job_yml = open(os.path.join(RESOURCES, "jira_lakehouse.job.yml"), encoding="utf-8").read()  # noqa: SIM115
# Globbed rather than named: the layers are two pipelines, and a third would have
# to satisfy the same contract. Hardcoding one filename hid a rename once already.
pipeline_ymls = {
    name: open(os.path.join(RESOURCES, name), encoding="utf-8").read()  # noqa: SIM115
    for name in sorted(os.listdir(RESOURCES))
    if name.endswith(".pipeline.yml")
}
assert pipeline_ymls, "no *.pipeline.yml under resources/"

# The audit sweep resolves issue keys against a table the *pipeline* names, so
# the extract task needs the same knobs the pipeline gets. Without them every
# delete silently becomes unresolvable.
for flag in ("--bronze-table-prefix=${var.bronze_table_prefix}",
             "--bronze-table-suffix=${var.bronze_table_suffix}"):
    assert flag in job_yml, f"the extract task must pass {flag}"
# ...and the same variable has to reach *every* pipeline, or the names diverge on
# a deploy rather than only on a hand-rolled job. Bronze composes the landing
# table names; silver reads them back, so a pipeline missing these reads or
# writes a table nobody else knows about - which builds cleanly and returns
# nothing.
#
# All four settings, not just bronze's pair. Every pipeline needs both pairs
# whatever it publishes, because `naming.assert_distinct` compares them to refuse
# a configuration where the two layers resolve to the same names - and a pipeline
# that only knew its own pair would compare against the *default* rather than
# against what the other pipeline is deployed with, and stop protecting anything.
# Both files say "keep the two in step" in a comment; this is what enforces it.
for layer in ("bronze", "silver"):
    for part in ("prefix", "suffix"):
        setting = f"jira.{layer}_table_{part}: ${{var.{layer}_table_{part}}}"
        for name, text in pipeline_ymls.items():
            assert setting in text, f"{name} must be configured with {setting}"
for name, text in pipeline_ymls.items():
    assert "raw_table_prefix" not in text, f"the raw layer is gone ({name})"
assert "jira-reconcile" not in job_yml, "the reconcile job is gone"
assert "delete-confirm-runs" not in job_yml, "the quarantine is gone"
print("12. --audit-chunk-days / --audit-initial-days reach Settings")
print(f"    extract task and all {len(pipeline_ymls)} pipelines read all four "
      "naming knobs from the same variables")
print("   PASS")

# --------------------------------------------------------------------------
# 13. The tombstone carries Jira's own delete instant, not the sweep's clock
#
# A tombstone has no payload, so `_event_at` is the only business time it will
# ever have. Without it silver closes the interval at `_extracted_at` - when the
# sweep noticed - and the history claims the issue lived until then.
# --------------------------------------------------------------------------

deleted_at = NOW - timedelta(minutes=10)
spark = FakeSpark([("UTS-3", "10500", NOW - timedelta(hours=2))])
stats, files, client, state = run(
    [record(56480, deleted_at, "ISSUE_DELETE", "UTS-3")], spark
)
tomb = [r for r in files["issues"] if r["_op"] == "D"]
print("13. the tombstone's own timestamp")
print(f"    _event_at     : {tomb[0]['_event_at']}")
print(f"    _extracted_at : {tomb[0]['_extracted_at']}")
assert len(tomb) == 1 and tomb[0]["_key"] == "10500"
assert tomb[0]["_event_at"] is not None, "no delete instant on the tombstone"
assert datetime.fromisoformat(tomb[0]["_event_at"]) == deleted_at.replace(microsecond=(deleted_at.microsecond // 1000) * 1000)
assert tomb[0]["_event_at"] != tomb[0]["_extracted_at"], "Jira's clock, not ours"
print("    PASS - dated from the audit record's `created`\n")

# --------------------------------------------------------------------------
# 14. A key whose other claimant is still alive resolves rather than refusing
#
# The vacated-key case, which is only visible because `_by_key` keeps every key
# an id ever carried. 10500 held UTS-3 and moved away - we have gone on seeing it
# long after the delete, so it is not what died. 20500 is.
# --------------------------------------------------------------------------

deleted_at = NOW - timedelta(hours=3)
spark = FakeSpark([
    # Seen 2h55m after the delete - well past the 90-minute lookback that would
    # explain it as a stale read, so this id is not what died.
    ("UTS-3", "10500", NOW - timedelta(minutes=5)),
    ("UTS-3", "20500", NOW - timedelta(hours=4)),      # last seen before the delete
])
stats, files, client, state = run(
    [record(56481, deleted_at, "ISSUE_DELETE", "UTS-3")], spark
)
print("14. UTS-3 has two claimants; one is demonstrably still alive")
print(f"    stale_candidate : {stats['stale_candidate']}")
print(f"    tombstones      : {[r['_key'] for r in files.get('issues', [])]}")
assert stats["stale_candidate"] == 1
assert stats["ambiguous"] == 0, "the guard should resolve this, not refuse it"
assert [r["_key"] for r in files["issues"]] == ["20500"]
print("    PASS - the live id dropped, the dead one tombstoned\n")

# --------------------------------------------------------------------------
# 15. Being seen just after the delete is index lag, not a moved key
#
# Jira's JQL index is eventually consistent, so a copy read minutes after the
# delete is a stale hit rather than evidence. One `lookback` is the tolerance.
# --------------------------------------------------------------------------

deleted_at = NOW - timedelta(minutes=40)
spark = FakeSpark([("UTS-3", "10500", NOW - timedelta(minutes=35))])
stats, files, client, state = run(
    [record(56482, deleted_at, "ISSUE_DELETE", "UTS-3")], spark
)
print("15. last seen 5 minutes after the delete, inside the 90-minute lookback")
print(f"    stale_candidate : {stats['stale_candidate']}")
print(f"    tombstones      : {[r['_key'] for r in files.get('issues', [])]}")
assert stats["stale_candidate"] == 0, "index lag must not look like a moved key"
assert [r["_key"] for r in files["issues"]] == ["10500"]
print("    PASS - stale read tolerated, delete applied\n")
