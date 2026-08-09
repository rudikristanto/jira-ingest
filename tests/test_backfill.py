"""Proof that a from-the-beginning backfill converges.

No Jira, no Spark. A fake client serves synthetic issues by `updated` date and a
fake state table holds watermarks in a dict, so we can run the extractor over and
over, interrupt it, and assert that it always makes forward progress and never
loses an issue.
"""

import sys
import glob
import gzip
import json
import re
import tempfile
from datetime import UTC, datetime, timedelta

sys.path.insert(0, "src")

from jira_lakehouse.extract.incremental import (
    DEFAULT_BACKFILL_FROM,
    IncrementalExtractor,
    plan_windows,
)
from jira_lakehouse.extract.landing import LandingWriter
from jira_lakehouse.extract.settings import Settings

# --------------------------------------------------------------------------
# 1. plan_windows
# --------------------------------------------------------------------------

NOW = datetime(2026, 7, 30, 12, 0, tzinfo=UTC)

full = plan_windows(DEFAULT_BACKFILL_FROM, NOW, 30)
print(f"1990 -> 2026 @ 30d  : {len(full)} windows")
assert full[0][0] == DEFAULT_BACKFILL_FROM
assert full[-1][1] == NOW
# gap-free: every window ends exactly where the next begins
assert all(full[i][1] == full[i + 1][0] for i in range(len(full) - 1)), "gap in coverage"
assert all(a < b for a, b in full), "empty or inverted window"

steady = plan_windows(NOW - timedelta(hours=2, minutes=30), NOW, 30)
assert len(steady) == 1, steady
print(f"steady state (2.5h) : {len(steady)} window  <- no behaviour change")

assert plan_windows(NOW, NOW, 30) == []
assert plan_windows(NOW + timedelta(hours=1), NOW, 30) == []
print("watermark at/ahead  : 0 windows (no-op, no negative range)")

exact = plan_windows(NOW - timedelta(days=60), NOW, 30)
assert len(exact) == 2 and exact[-1][1] == NOW
print("exact multiple      : clean split, no zero-length tail")
print()

# --------------------------------------------------------------------------
# 2. Fakes
# --------------------------------------------------------------------------

JQL_RE = re.compile(r'updated >= "([^"]+)" AND updated <= "([^"]+)"')


def _parse(text):
    return datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=UTC)


class FakeState:
    """In-memory stand-in for the Delta watermark table."""

    def __init__(self):
        self.marks = {}
        self.advance_calls = 0

    def watermark(self, entity, default=None):
        return self.marks.get(entity, default)

    def advance(self, entity, watermark_utc, *, run_id, rows_landed=0, notes=""):
        self.advance_calls += 1
        current = self.marks.get(entity)
        # mirrors the MERGE: never moves backwards
        if current is None or watermark_utc > current:
            self.marks[entity] = watermark_utc


class FakeJira:
    def __init__(self, issues):
        self.issues = issues  # {id: updated_datetime}
        self.account_timezone = "UTC"
        self.served = []
        self.origin_probes = 0

    def paginate_token(self, path, *, json_body, values_key, page_size, **kw):
        if "search/jql" in path:
            lo, hi = JQL_RE.search(json_body["jql"]).groups()
            lo, hi = _parse(lo), _parse(hi)
            for iid, upd in sorted(self.issues.items(), key=lambda kv: kv[1]):
                if lo <= upd <= hi:
                    self.served.append(iid)
                    yield {
                        "id": iid,
                        "key": f"ABC-{iid}",
                        "fields": {
                            "summary": f"issue {iid}",
                            "updated": upd.strftime("%Y-%m-%dT%H:%M:%S.000+0000"),
                            "watches": {"watchCount": 0},
                            "comment": {"comments": [], "total": 0},
                        },
                    }
        return

    def paginate_offset(self, *a, **kw):
        return iter(())

    def request(self, method, path, **kw):
        return 200, {}

    def get(self, path, params=None):
        # both worklog feeds: empty and already on the last page
        return {"values": [], "lastPage": True, "until": (params or {}).get("since", 0)}

    def post(self, path, body, **kw):
        if "search/jql" in path and body.get("maxResults") == 1:
            self.origin_probes += 1
            oldest = min(self.issues.values())
            return {"issues": [{"id": "x", "fields": {
                "created": oldest.strftime("%Y-%m-%dT%H:%M:%S.000+0000")}}]}
        return []


def make_cfg(**over):
    base = dict(
        site_url="https://acme.atlassian.net", email="a@b.c", api_token="t",
        catalog="main", schema="bronze", volume="jira_raw", run_id="test",
        lookback_minutes=90, backfill_chunk_days=30,
    )
    base.update(over)
    return Settings(**base)


class Killed(RuntimeError):
    """Stands in for the job's timeout_seconds killing the task."""


class KilledExtractor(IncrementalExtractor):
    """Dies after `limit` completed windows, deterministically.

    The extractor has no wall-clock budget any more, so the only thing that ends
    a run early is the platform killing it. That is what these tests simulate:
    the kill lands *after* a window has been check-pointed, which is precisely
    the boundary the per-window watermark exists to make safe.
    """

    def __init__(self, *a, limit=2, **kw):
        super().__init__(*a, **kw)
        self.limit = limit
        self.windows_done = 0

    def _extract_window(self, *a, **kw):
        if self.windows_done >= self.limit:
            raise Killed(f"killed after {self.windows_done} windows")
        total = super()._extract_window(*a, **kw)
        self.windows_done += 1
        return total


def run_until_killed(jira, state, cfg, root, run_id, limit):
    """One run that either completes or is killed. Returns True if it finished."""
    try:
        with LandingWriter(root, run_id) as w:
            ex = KilledExtractor(jira, w, state, cfg, limit=limit)
            ex.run_start = CLOCK  # freeze the clock so the test is deterministic
            ex.run()
        return True
    except Killed:
        return False


def landed_issue_ids(root):
    ids = set()
    for f in glob.glob(f"{root}/issues/**/*.jsonl.gz", recursive=True):
        with gzip.open(f, "rt") as fh:
            for line in fh:
                if line.strip():
                    ids.add(json.loads(line)["_key"])
    return ids


# --------------------------------------------------------------------------
# 3. A backfill repeatedly killed part-way still gets everything
# --------------------------------------------------------------------------

# 40 issues spread across ~3 years -> ~37 windows at 30 days
ORIGIN = datetime(2023, 6, 1, tzinfo=UTC)
ISSUES = {str(1000 + i): ORIGIN + timedelta(days=i * 25) for i in range(40)}
EXPECTED = set(ISSUES)
LATEST = max(ISSUES.values())
CLOCK = LATEST + timedelta(days=5)

root = tempfile.mkdtemp()
state = FakeState()
jira = FakeJira(ISSUES)
cfg = make_cfg(initial_load_from="2023-01-01")

runs = 0
progress = []
while runs < 40:
    runs += 1
    # Killed after 3 windows every time, as the job timeout would do.
    finished = run_until_killed(jira, state, cfg, root, f"run{runs}", limit=3)
    progress.append(state.marks["issues"].date().isoformat())
    if finished or state.marks["issues"] >= CLOCK:
        break

got = landed_issue_ids(root)
print(f"runs needed         : {runs} (killed after 3 windows each, ~37 total)")
print(f"watermark per run   : {' -> '.join(progress[:6])} ... {progress[-1]}")
print(f"issues landed       : {len(got)}/{len(EXPECTED)}")
assert got == EXPECTED, f"missing {EXPECTED - got}, extra {got - EXPECTED}"
assert runs > 5, "test did not actually exercise multi-run resumption"
assert state.marks["issues"] >= CLOCK
print("BACKFILL CONVERGES  : every issue landed, watermark reached the present")
print()

# --------------------------------------------------------------------------
# 4. A crash *inside* a window does not lose the windows before it
# --------------------------------------------------------------------------
# Distinct from 3: there the run died on a window boundary, with every finished
# window already check-pointed. Here it dies mid-scan, so the current window is
# never check-pointed and must be re-read whole on the next run.


class ExplodingExtractor(KilledExtractor):
    def _emit_issue(self, issue):
        if self.windows_done >= 2:
            raise RuntimeError("simulated 5xx storm mid-window")
        return super()._emit_issue(issue)


root2 = tempfile.mkdtemp()
state2 = FakeState()
jira2 = FakeJira(ISSUES)

try:
    with LandingWriter(root2, "crash") as w:
        ex = ExplodingExtractor(jira2, w, state2, cfg, limit=99)
        ex.run_start = CLOCK
        ex.run()
    raise AssertionError("should have raised")
except RuntimeError as exc:
    print(f"crash simulated     : {exc}")

after_crash = state2.marks.get("issues")
assert after_crash is not None, "watermark lost - the whole point of the fix"
print(f"watermark survived  : {after_crash.isoformat()}  (completed windows kept)")

# resume to completion
runs2 = 0
while runs2 < 40 and state2.marks["issues"] < CLOCK:
    runs2 += 1
    run_until_killed(jira2, state2, cfg, root2, f"resume{runs2}", limit=5)

got2 = landed_issue_ids(root2)
assert got2 == EXPECTED, f"missing after resume: {EXPECTED - got2}"
print(f"resumed in          : {runs2} further runs, {len(got2)}/{len(EXPECTED)} issues")
print("CRASH RESUMPTION    : progress retained, backfill completed")
print()

# --------------------------------------------------------------------------
# 5. Steady state is unchanged: one window, one JQL call
# --------------------------------------------------------------------------

root3 = tempfile.mkdtemp()
state3 = FakeState()
state3.marks["issues"] = CLOCK - timedelta(hours=1)
jira3 = FakeJira(ISSUES)

with LandingWriter(root3, "steady") as w:
    ex = KilledExtractor(jira3, w, state3, cfg, limit=99)
    ex.run_start = CLOCK
    ex.run()

assert ex.windows_done == 1, ex.windows_done
assert state3.marks["issues"] == CLOCK
print(f"steady-state run    : {ex.windows_done} window, watermark -> {CLOCK.isoformat()}")
print("NO REGRESSION       : incremental behaviour identical to before")

print()

# --------------------------------------------------------------------------
# 6. Origin discovery: no initial_load_from, and it still does not walk 1990
# --------------------------------------------------------------------------

root4 = tempfile.mkdtemp()
state4 = FakeState()
jira4 = FakeJira(ISSUES)
cfg_auto = make_cfg()  # note: no initial_load_from at all

naive = len(plan_windows(DEFAULT_BACKFILL_FROM, CLOCK, 30))

runs4 = 0
while runs4 < 60 and state4.marks.get("issues", DEFAULT_BACKFILL_FROM) < CLOCK:
    runs4 += 1
    run_until_killed(jira4, state4, cfg_auto, root4, f"auto{runs4}", limit=5)

got4 = landed_issue_ids(root4)
assert got4 == EXPECTED, f"missing: {EXPECTED - got4}"
assert jira4.origin_probes == 1, f"origin probed {jira4.origin_probes} times, want 1"
print(f"anchored at 1990    : {naive} windows would be planned")
print(f"origin discovered   : backfill started at {min(ISSUES.values()).date()} instead")
print(f"runs needed         : {runs4} (5 windows each), {len(got4)}/{len(EXPECTED)} issues")
print(f"origin probes       : {jira4.origin_probes} (first run only, never again)")
assert runs4 < naive / 5, "origin discovery did not reduce the work"
print("ORIGIN DISCOVERY    : empty pre-history skipped, probe not repeated")
