# Tests

Pure-Python tests. They do not touch Databricks or a real Jira site.

```bash
pip install -e ".[dev]"
python tests/test_registry_and_landing.py   # SPECS registry, the entity set, timezone, landing files
python tests/test_client.py                 # mock Jira: auth, 429 retry, 410, pagination, loop guard
python tests/test_backfill.py               # window planning, kill/crash resumption
python tests/test_audit.py                  # deletes: record ceiling, key lookup, run order
python tests/test_fieldmap.py               # conf/<env>.yml: precedence, validity windows, extract grammar, tracked columns
python tests/test_restatement.py            # restatement/<env>.yml: correction scope, typed literals, and the order the digest is taken in
python tests/test_scd2_intervals.py         # the SCD2 validity interval: boundaries, dating, no version of zero width
python tests/test_table_naming.py           # bronze_*/silver_* names and every read between them
python tests/test_reference_projection.py   # the 22 dimension projections
python tests/test_child_projection.py       # the per-issue link and watcher projections
```

`test_client.py` stands up a local HTTP server and asserts the client's
rate-limit, retry and pagination behaviour. `test_registry_and_landing.py`
pins the set of Jira entities the extractor lands, asserts that fan-out specs
are declared after their parents, and that landed NDJSON has a well-formed
envelope.

`test_backfill.py` is the one to run after touching windowing or watermarks. It
drives the extractor against a fake Jira and an in-memory watermark table, kills
it repeatedly — once on a window boundary, once mid-scan — and asserts that every
issue still lands exactly once and the watermark never goes backwards. Since the
extractor has no wall-clock budget, being killed by the job's `timeout_seconds` is
the only thing that ends a run early, so that is what the fakes simulate. It also
asserts that steady state is still a single window, so the backfill machinery
cannot silently regress normal incremental runs.

`test_scd2_intervals.py` is about a row set rather than an expression. An SCD2
interval of zero width is a state that was valid at no point in time — no `as of`
query can return one, so it is invisible where it matters and visible where it
does not — and before `SilverConfig.state_dated_at_sql` it was the *normal*
outcome of a window boundary in `conf/<env>.yml` or `restatement/<env>.yml`.
Asserting the SQL string would prove nothing about that, so the file drives real
payloads through SQLite and a simulator of `create_auto_cdc_flow(stored_as_scd_type
=2)` and asserts which versions exist. Run it after touching the dating, the
boundaries, or the view's filter. See
[docs/scd2-intervals.md](../docs/scd2-intervals.md).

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

`test_restatement.py` guards a feature whose every failure is quiet. A correction
declared in `restatement/<env>.yml` leaves no mark on the rows it changes — that
is the design, so a corrected value is indistinguishable from one Jira always had
right — which means an entry scoped a little too widely silently rewrites history
nobody asked it to touch, and one scoped a little too narrowly silently does
nothing. So the scope predicate is pinned shape by shape, and every literal is
checked against the column's declared type: a `CASE` whose branches disagree
about type is resolved by Spark's coercion rules rather than by anything in the
file, and could widen the published column.

Its last section is the one to read first. A correction can *merge* the two
`silver_issue_scd2` versions either side of a Jira fix, and the only reason it can
is that the correction is applied **before** the state digest is taken. Reverse
those two and every value is still corrected while the row set stops moving — a
table that is right in every spot check and wrong about when things changed. That
section executes `10_issue_tables.py` for real and asserts the order.

`test_table_naming.py`, `test_child_projection.py` and `test_restatement.py` are
the three that reach into `src/jira_lakehouse/pipelines/`. They stub `spark` and
`pyspark.pipelines` and execute those sources for real, which is the only way to
exercise a file the pipeline runtime loads as a notebook. If you move or rename a
pipeline source, these are what will tell you.

`test_table_naming.py` is the broadest of them. It executes every pipeline
module under each configuration in its `CONFIGS` table and asserts that every
cross-table read resolves to something the pipeline defines — the failure it
exists for is a rename that lands on the table definitions but not on the reads
between them, which builds cleanly and returns empty tables.

`test_reference_projection.py` needs no stubbing at all any more: the 22 dimension
projections live in `jira_lakehouse/silver/reference.py`, in the wheel, so they
are an ordinary import.
