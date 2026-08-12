# Tests

Pure-Python tests. They do not touch Databricks or a real Jira site.

```bash
pip install -e ".[dev]"
python tests/test_registry_and_landing.py   # SPECS registry, reference coverage, timezone, landing files
python tests/test_client.py                 # mock Jira: auth, 429 retry, 410, pagination, loop guard
python tests/test_backfill.py               # window planning, kill/crash resumption
python tests/test_audit.py                  # deletes: record ceiling, key lookup, run order
python tests/test_fieldmap.py               # conf/<env>.yml: precedence, extract grammar, tracked columns
python tests/test_table_naming.py           # bronze_*/silver_* names and every read between them
python tests/test_reference_projection.py   # the 22 dimension projections
python tests/test_child_projection.py       # the per-issue projections and the worklog CDC source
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

`test_audit.py` guards the most dangerous code path in the repo. Reading deletes
out of Jira's audit log instead of inferring them from absence changed *which*
mistakes are possible, not whether they matter: the old failure was destructive
(a permission change read as a mass deletion) and is now structurally impossible,
because a permission change writes no `ISSUE_DELETE` record. The new failures are
quieter and all point the same way — a delete that is reported and silently not
applied.

So the tests are mostly about not losing deletes: the 1000-record ceiling the
endpoint refuses to page past, a site that returns shorter pages than it was
asked for, the issue key → id lookup against `bronze_issues`, and the run ordering
that stops a stale search hit from resurrecting an issue that was just
tombstoned. Test 2 is the one to read first — a delete for an issue that was never
ingested. Run the file after any change to `jira_lakehouse/extract/audit.py` or to
the order of calls in `extract/cli.py`.

That key lookup reads an **append-only** table, so the fake Spark in
`test_audit.py` checks the *shape* of the read rather than executing it: the key
has to come off the payload VARIANT, rows have to be ranked by arrival
descending, and tombstones have to be excluded. Drop any one of those and the
sweep resolves a key to an id that no longer holds it.

`test_table_naming.py` and `test_child_projection.py` are the two that reach into
`src/jira_lakehouse/pipelines/`. They stub `spark` and `pyspark.pipelines` and
execute those sources for real, which is the only way to exercise a file the
pipeline runtime loads as a notebook. If you move or rename a pipeline source,
these are what will tell you.

`test_table_naming.py` is the broadest of the eight. It executes every pipeline
module under each configuration in its `CONFIGS` table and asserts that every
cross-table read resolves to something the pipeline defines — the failure it
exists for is a rename that lands on the table definitions but not on the reads
between them, which builds cleanly and returns empty tables.

`test_reference_projection.py` needs no stubbing at all any more: the 22 dimension
projections live in `jira_lakehouse/silver/reference.py`, in the wheel, so they
are an ordinary import.
