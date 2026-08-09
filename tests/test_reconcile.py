"""Delete reconciliation, including the failure mode that motivated the rewrite.

The scenario that matters: Jira returns 404 for "deleted" *and* for "you can no
longer see this", so a permission change must not be able to erase a project.
These tests pin that behaviour down. No Jira, no Spark - a fake client and an
in-memory stand-in for the two Delta tables.
"""

import sys
import glob
import gzip
import json
import os
import tempfile
from datetime import UTC, datetime

sys.path.insert(0, "src")

from jira_lakehouse.extract import settings as settings_mod
from jira_lakehouse.extract.landing import LandingWriter
from jira_lakehouse.extract.reconcile import reconcile_deletes
from jira_lakehouse.extract.settings import Settings

# --------------------------------------------------------------------------
# Fakes
# --------------------------------------------------------------------------


class FakeClient:
    """Serves projects and per-project issue sweeps."""

    def __init__(self, projects, issues, fail_sweep_for=()):
        self.projects = projects  # {key: id} visible to the token
        self.issues = issues  # {project_key: {issue_id, ...}} visible
        self.fail_sweep_for = set(fail_sweep_for)
        self.sweeps = []
        self.jqls = []

    def paginate_offset(self, path, *, params=None, page_size=100, **kw):
        assert "project/search" in path, path
        assert (params or {}).get("status") == "live,archived", "must include archived"
        for key, pid in self.projects.items():
            yield {"key": key, "id": pid, "name": key}

    def paginate_token(self, path, *, json_body, values_key, page_size, **kw):
        jql = json_body["jql"]
        self.jqls.append(jql)
        key = jql.split('"')[1]
        self.sweeps.append(key)
        if key in self.fail_sweep_for:
            from jira_lakehouse.extract.client import JiraError

            raise JiraError(500, path, "boom")
        for iid in sorted(self.issues.get(key, set())):
            yield {"id": iid}


class FakeTable:
    def __init__(self, rows=None):
        self.rows = rows or []


class FakeSpark:
    """Just enough Spark to run the quarantine MERGE/DELETE logic."""

    def __init__(self, issues_rows):
        self.issues_rows = issues_rows  # [(project_key, issue_id)]
        self.quarantine = {}  # issue_id -> dict
        self._staged = []

    # -- table access ------------------------------------------------------
    def table(self, name):
        spark = self

        class DF:
            def __init__(self, rows, cols):
                self._rows, self._cols = rows, cols

            def select(self, *cols):
                names = [c if isinstance(c, str) else str(c) for c in cols]
                idx = [self._cols.index(n) for n in names]
                return DF([tuple(r[i] for i in idx) for r in self._rows], names)

            def where(self, cond):
                if "consecutive_misses >=" in cond:
                    n = int(cond.split(">=")[1])
                    return DF(
                        [r for r in self._rows if r[self._cols.index("consecutive_misses")] >= n],
                        self._cols,
                    )
                if "issue_id IS NOT NULL" in cond:
                    return DF(
                        [r for r in self._rows if r[self._cols.index("issue_id")] is not None],
                        self._cols,
                    )
                return self

            def collect(self):
                return self._rows

        if name.endswith("issues"):
            return DF(list(spark.issues_rows), ["project_key", "issue_id"])
        if "quarantine" in name:
            cols = ["issue_id", "project_key", "first_missing_at", "last_missing_at",
                    "consecutive_misses", "last_run_id"]
            return DF([tuple(v[c] for c in cols) for v in spark.quarantine.values()], cols)
        raise KeyError(name)

    # -- DDL / DML ---------------------------------------------------------
    def createDataFrame(self, rows, schema):
        spark = self

        class Staged:
            def createOrReplaceTempView(self, _name):
                spark._staged = list(rows)

        return Staged()

    def sql(self, q):
        q_norm = " ".join(q.split())
        if q_norm.upper().startswith("CREATE TABLE"):
            return None
        if q_norm.upper().startswith("MERGE INTO"):
            for iid, pkey, first, last, _misses, run in self._staged:
                if iid in self.quarantine:
                    e = self.quarantine[iid]
                    e["project_key"] = pkey
                    e["last_missing_at"] = last
                    e["consecutive_misses"] += 1
                    e["last_run_id"] = run
                else:
                    self.quarantine[iid] = {
                        "issue_id": iid, "project_key": pkey,
                        "first_missing_at": first, "last_missing_at": last,
                        "consecutive_misses": 1, "last_run_id": run,
                    }
            return None
        if "NOT IN (SELECT issue_id FROM _jira_quarantine_candidates)" in q_norm:
            keep = {r[0] for r in self._staged}
            self.quarantine = {k: v for k, v in self.quarantine.items() if k in keep}
            return None
        if q_norm.upper().startswith("DELETE FROM") and "IN (" in q_norm:
            ids = {s.strip().strip("'") for s in q_norm.split("IN (")[1].rstrip(")").split(",")}
            self.quarantine = {k: v for k, v in self.quarantine.items() if k not in ids}
            return None
        if q_norm.upper().startswith("DELETE FROM"):
            self.quarantine = {}
            return None
        raise AssertionError(f"unexpected SQL: {q_norm[:120]}")


class FakeState:
    def __init__(self, spark, watermarks=None):
        self.spark = spark
        self.advances = []
        # {entity: datetime}. Absence means the extractor has never landed that
        # entity, which is how a first run is told apart from a broken one.
        self.watermarks = watermarks or {}

    def advance(self, entity, wm, *, run_id, rows_landed=0, notes=""):
        self.advances.append((entity, rows_landed, notes))

    def watermark(self, entity, default=None):
        return self.watermarks.get(entity, default)


def cfg(**over):
    base = dict(
        site_url="https://acme.atlassian.net", email="a@b.c", api_token="t",
        catalog="main", schema="bronze", volume="jira_raw", run_id="r1",
        delete_confirm_runs=2, max_deletes_per_run=5000,
    )
    base.update(over)
    return Settings(**base)


def tombstones(root):
    out = set()
    for f in glob.glob(f"{root}/issues/**/*.jsonl.gz", recursive=True):
        with gzip.open(f, "rt") as fh:
            for line in fh:
                if line.strip():
                    r = json.loads(line)
                    if r["_op"] == "D":
                        out.add(r["_key"])
    return out


def run(client, spark, conf, run_id="r1", watermarks=None):
    root = tempfile.mkdtemp()
    state = FakeState(spark, watermarks)
    with LandingWriter(root, run_id) as w:
        stats = reconcile_deletes(client, w, state, conf)
    return stats, tombstones(root)


# --------------------------------------------------------------------------
# 1. THE REGRESSION: losing access to a project must delete nothing
# --------------------------------------------------------------------------

BRONZE = [("ABC", f"1{i:04d}") for i in range(1000)] + \
         [("XYZ", f"2{i:04d}") for i in range(1000)]

# token can no longer see ABC at all
client = FakeClient(
    projects={"XYZ": "20000"},
    issues={"XYZ": {f"2{i:04d}" for i in range(1000)}},
)
spark = FakeSpark(BRONZE)
stats, tombs = run(client, spark, cfg())

print("1. token loses Browse Projects on ABC (1000 of 2000 issues)")
print(f"   projects skipped as invisible : {stats['projects_skipped_invisible']}")
print(f"   tombstones emitted            : {len(tombs)}")
print(f"   sweeps attempted              : {client.sweeps}")
assert stats["projects_skipped_invisible"] == 1
assert len(tombs) == 0, f"DELETED {len(tombs)} ISSUES ON A PERMISSION CHANGE"
print("   PASS - nothing deleted\n")

# --------------------------------------------------------------------------
# 2. Permission change *inside* a project (issue security scheme)
# --------------------------------------------------------------------------

client = FakeClient(
    projects={"ABC": "10000", "XYZ": "20000"},
    issues={
        "ABC": {f"1{i:04d}" for i in range(100)},  # 900 of 1000 suddenly hidden
        "XYZ": {f"2{i:04d}" for i in range(1000)},
    },
)
spark = FakeSpark(BRONZE)
stats, tombs = run(client, spark, cfg())

print("2. issue security scheme hides 900 of ABC's 1000 issues")
print(f"   projects skipped on ratio : {stats['projects_skipped_ratio']}")
print(f"   quarantined               : {stats['quarantined']}")
print(f"   tombstones emitted        : {len(tombs)}")
assert stats["projects_skipped_ratio"] == 1
assert len(tombs) == 0
print("   PASS - per-project guardrail caught it (a global 50% check would not)\n")

# --------------------------------------------------------------------------
# 3. Real deletes: quarantined first, tombstoned on the second run
# --------------------------------------------------------------------------

deleted = {"10000", "10001", "10002"}
live_abc = {f"1{i:04d}" for i in range(1000)} - deleted
client = FakeClient(
    projects={"ABC": "10000", "XYZ": "20000"},
    issues={"ABC": live_abc, "XYZ": {f"2{i:04d}" for i in range(1000)}},
)
spark = FakeSpark(BRONZE)

stats1, tombs1 = run(client, spark, cfg(), "r1")
print("3. three issues genuinely deleted from ABC")
print(f"   run 1: quarantined={stats1['quarantined']} tombstoned={len(tombs1)}")
assert stats1["quarantined"] == 3 and len(tombs1) == 0, "must not delete on first sighting"

stats2, tombs2 = run(client, spark, cfg(), "r2")
print(f"   run 2: quarantined={stats2['quarantined']} tombstoned={len(tombs2)} -> {sorted(tombs2)}")
assert tombs2 == deleted, f"expected {deleted}, got {tombs2}"
print("   PASS - confirmed across two runs, then tombstoned\n")

# --------------------------------------------------------------------------
# 4. A transient miss recovers and is never tombstoned
# --------------------------------------------------------------------------

spark = FakeSpark(BRONZE)
flaky = FakeClient(
    projects={"ABC": "10000", "XYZ": "20000"},
    issues={"ABC": {f"1{i:04d}" for i in range(1000)} - {"10500"},
            "XYZ": {f"2{i:04d}" for i in range(1000)}},
)
s1, t1 = run(flaky, spark, cfg(), "r1")
healthy = FakeClient(
    projects={"ABC": "10000", "XYZ": "20000"},
    issues={"ABC": {f"1{i:04d}" for i in range(1000)},
            "XYZ": {f"2{i:04d}" for i in range(1000)}},
)
s2, t2 = run(healthy, spark, cfg(), "r2")
print("4. one issue briefly invisible (index lag), then back")
print(f"   run 1 quarantined={s1['quarantined']}, run 2 quarantined={s2['quarantined']}")
print(f"   quarantine now holds: {list(spark.quarantine)}")
assert len(t1) == 0 and len(t2) == 0
assert not spark.quarantine, "recovered issue should be released"
print("   PASS - released, never tombstoned\n")

# --------------------------------------------------------------------------
# 5. A moved issue is not a deleted issue
# --------------------------------------------------------------------------

spark = FakeSpark(BRONZE)
moved = FakeClient(
    projects={"ABC": "10000", "XYZ": "20000"},
    # 10500 left ABC and now lives in XYZ; bronze still records it under ABC
    issues={"ABC": {f"1{i:04d}" for i in range(1000)} - {"10500"},
            "XYZ": {f"2{i:04d}" for i in range(1000)} | {"10500"}},
)
stats, tombs = run(moved, spark, cfg(), "r1")
print("5. issue 10500 moved ABC -> XYZ")
print(f"   detected as moved : {stats['moved']}")
print(f"   quarantined       : {stats['quarantined']}")
assert stats["moved"] == 1 and stats["quarantined"] == 0 and not tombs
print("   PASS - move recognised, not deleted\n")

# --------------------------------------------------------------------------
# 6. A failed sweep skips that project rather than emptying it
# --------------------------------------------------------------------------

spark = FakeSpark(BRONZE)
broken = FakeClient(
    projects={"ABC": "10000", "XYZ": "20000"},
    issues={"ABC": set(), "XYZ": {f"2{i:04d}" for i in range(1000)}},
    fail_sweep_for=["ABC"],
)
stats, tombs = run(broken, spark, cfg(), "r1")
print("6. sweep of ABC raises a 500")
print(f"   projects skipped (sweep failed): {stats['projects_skipped_sweep_failed']}")
print(f"   tombstones emitted            : {len(tombs)}")
assert stats["projects_skipped_sweep_failed"] == 1 and not tombs
print("   PASS - failure is not read as emptiness\n")

# --------------------------------------------------------------------------
# 7. Every sweep JQL is bounded
# --------------------------------------------------------------------------

assert all(j.startswith("project = ") for j in moved.jqls), moved.jqls
print("7. all sweep JQL bounded by project:", moved.jqls[:2])
print("   PASS")

# --------------------------------------------------------------------------
# 8. The curated issues table follows the pipeline's naming knobs
# --------------------------------------------------------------------------

assert cfg().issues_table == "main.bronze.issues"
assert cfg(bronze_table_prefix="bronze").issues_table == "main.bronze.bronze_issues"
assert cfg(bronze_table_suffix="v2").issues_table == "main.bronze.issues_v2"
assert (
    cfg(bronze_table_prefix="bronze", bronze_table_suffix="v2").issues_table
    == "main.bronze.bronze_issues_v2"
)
print("8. issues_table follows bronze_table_prefix/suffix:",
      cfg(bronze_table_prefix="bronze", bronze_table_suffix="v2").issues_table)
print("   PASS\n")

# --------------------------------------------------------------------------
# 9. A table it cannot read is not the same answer as "no deletes"
#
# The trap this closes: point reconcile at a table that is not there - a naming
# mismatch, a permission loss - and it used to log a warning, find nothing to
# compare against, and report a clean run with zero deletes. Delete detection
# stops and nothing says so. The watermark distinguishes the one case where an
# absent table is expected.
# --------------------------------------------------------------------------

# 9a. First run: extractor has landed nothing, so no table is normal.
missing = FakeSpark(BRONZE)
missing.table = lambda name: (_ for _ in ()).throw(KeyError(f"no such table {name}"))
stats, tombs = run(FakeClient({}, {}), missing, cfg(), "r1", watermarks={})
assert stats["bronze_issues"] == 0 and not tombs
print("9a. first run, no issues watermark -> skipped quietly")

# 9b. Same missing table, but the extractor has landed issues before. That is a
#     broken deployment, not a first run.
try:
    run(
        FakeClient({}, {}),
        missing,
        cfg(bronze_table_prefix="bronze"),
        "r1",
        watermarks={"issues": datetime(2026, 1, 1, tzinfo=UTC)},
    )
except RuntimeError as exc:
    assert "not a first run" in str(exc), exc
    assert "main.bronze.bronze_issues" in str(exc), "message must name the resolved table"
    assert "bronze_table_prefix" in str(exc), "message must name the setting"
    print("9b. watermark exists but table missing -> raises, naming the resolved table")
else:
    raise AssertionError("a missing issues table on a non-first run must not pass silently")

print("   PASS - 'could not look' is no longer reported as 'nothing to delete'\n")

# --------------------------------------------------------------------------
# 10. The knob reaches issues_table from the command line, and the job passes it
#
# 8 proves the property given a Settings; this proves the wiring that produces
# one. Without it, dropping the argparse plumbing or the job parameter would
# leave every other test green and reconciliation pointed at the wrong table.
# --------------------------------------------------------------------------

# build_settings reads the API token from a Databricks secret scope, which does
# not exist off-platform. Everything else about it is pure argument parsing.
settings_mod._secret = lambda scope, key: "not-a-real-token"
ARGV = ["--site-url=https://acme.atlassian.net", "--secret-scope=s", "--catalog=main"]

assert settings_mod.build_settings(ARGV).issues_table == "main.bronze.issues"
assert (
    settings_mod.build_settings(
        [*ARGV, "--bronze-table-prefix=bronze", "--bronze-table-suffix=v2"]
    ).issues_table
    == "main.bronze.bronze_issues_v2"
)
print("10. --bronze-table-prefix/--bronze-table-suffix reach issues_table")

JOB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "resources",
                   "jira_lakehouse.job.yml")
job_yml = open(JOB, encoding="utf-8").read()  # noqa: SIM115
for flag in ("--bronze-table-prefix=${var.bronze_table_prefix}",
             "--bronze-table-suffix=${var.bronze_table_suffix}"):
    assert flag in job_yml, (
        f"the reconcile task must pass {flag} - the pipeline and the extractor "
        "have to resolve the curated issues table to the same name"
    )
print("    reconcile task passes both, from the same variables as the pipeline")
print("   PASS")
