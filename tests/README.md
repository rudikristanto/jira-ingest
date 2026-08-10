# Tests

Pure-Python tests. They do not touch Databricks or a real Jira site.

```bash
pip install -e ".[dev]"
python tests/test_registry_and_landing.py   # SPECS registry, reference coverage, timezone, landing files
python tests/test_client.py                 # mock Jira: auth, 429 retry, 410, pagination, loop guard
python tests/test_backfill.py               # window planning, kill/crash resumption
python tests/test_reconcile.py              # delete safety: permission loss, quarantine, moves
python tests/test_audit_log.py              # audit log: windows, offset paging, refused token
```

`test_client.py` stands up a local HTTP server and asserts the client's
rate-limit, retry and pagination behaviour. `test_registry_and_landing.py`
asserts that every table in the Lakeflow Connect Jira reference is covered, that
fan-out specs are declared after their parents, and that landed NDJSON has a
well-formed envelope.

`test_backfill.py` is the one to run after touching windowing or watermarks. It
drives the extractor against a fake Jira and an in-memory watermark table, kills
it repeatedly — once on a window boundary, once mid-scan — and asserts that every
issue still lands exactly once and the watermark never goes backwards. Since the
extractor has no wall-clock budget, being killed by the job's `timeout_seconds` is
the only thing that ends a run early, so that is what the fakes simulate. It also
asserts that steady state is still a single window, so the backfill machinery
cannot silently regress normal incremental runs.

`test_reconcile.py` guards the most dangerous code path in the repo. Jira returns
404 for both "deleted" and "you cannot see this", so a naive reconciler will
delete a whole project when a permission scheme changes. Test 1 is exactly that
scenario and asserts zero tombstones; the rest cover the per-project ratio guard,
quarantine across runs, cross-project moves, and a failed sweep. Run it after any
change to `jira_lakehouse/extract/reconcile.py`.

`test_audit_log.py` covers the one feed that is allowed to come back empty. A token
with Browse Projects but not *Administer Jira* is refused by
`/rest/api/3/auditing/record`, which is the common case rather than a fault, so the
test asserts that all three refusal codes are logged and skipped, that the run stays
intact, that the watermark does not move, and that the landing directory exists
anyway. It also proves offset pagination neither skips nor duplicates a record —
which only holds because every read is bounded at `run_start`, since the feed grows
at the head — and that the entity is registered raw-only, with no curated table and
no dimension view.

`test_table_naming.py`, `test_reference_projection.py` and
`test_child_projection.py` are the three that reach into
`src/jira_lakehouse/pipelines/`. They stub `spark` and `pyspark.pipelines` and
execute those sources for real, which is the only way to exercise a file the
pipeline runtime loads as a notebook. If you move or rename a pipeline source,
these are what will tell you.
