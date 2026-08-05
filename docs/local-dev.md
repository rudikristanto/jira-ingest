# Local development

The extractor is ordinary Python and the pipeline is not — so they are developed
in two different ways. Knowing which is which saves a lot of confused deploys.

## The extractor: run it locally

`client.py`, `landing.py`, `specs.py` and `state.py` have no Spark dependency
except `SyncState`, so most of the extractor runs on your laptop.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
python tests/test_client.py                  # mock Jira, no network
python tests/test_registry_and_landing.py    # registry + envelope
python tests/test_silver_dimensions.py       # silver registry + table naming
```

`test_silver_dimensions.py` is the exception to "pipeline code cannot run
locally": it stubs `spark` and `pyspark.pipelines` and executes
`pipelines/silver/10_dimensions.py` for real, which catches an entity added to
`specs.py` and forgotten in silver, a duplicated column alias, or an unbalanced
paren in a hand-written SQL string. It cannot check that the VARIANT paths match
Jira's payloads — only a query against `raw_*` can.

To hit your real Jira site but write to a local directory instead of a Volume,
drive the pieces directly rather than going through `main.extract` (which expects
Databricks secrets and a Spark session):

```python
from jira_bronze.client import JiraClient
from jira_bronze.landing import LandingWriter
from jira_bronze.extract_full import extract_full

client = JiraClient("https://acme.atlassian.net", "svc@example.com", "ATATT...",
                    requests_per_second=2)          # be gentle against prod Jira
with LandingWriter("/tmp/jira-landing", "local") as w:
    extract_full(client, w)                          # reference data only
```

Then inspect what a real payload looks like — invaluable when you are adding a
column to a projection:

```bash
zcat /tmp/jira-landing/projects/*/*.jsonl.gz | head -1 | python -m json.tool
```

Add `--requests-per-second=2` habit early. Your laptop shares the same per-tenant
burst bucket as the production job.

For the incremental path you need `SyncState`, which needs Spark. Either use
Databricks Connect (`pip install databricks-connect` and
`DatabricksSession.builder.getOrCreate()`), or just run the job in a `dev` target —
usually faster.

## The pipeline: run it in the workspace

Declarative pipeline code cannot run locally. `spark` is injected, `dp` decorators
are interpreted by the pipeline engine, and `parse_json`/`try_variant_get` are
server-side. Iterate like this:

1. `databricks bundle deploy -t dev` — dev mode prefixes the pipeline with your
   username, so you get your own copy of every table.
2. Open the pipeline in the workspace UI and click **Validate** first. It builds
   the graph without moving data and catches the whole class of errors you
   actually make here: a typo in a VARIANT path, a missing column in an
   `except_column_list`, a `cluster_by` on a column you renamed.
3. Then **Start** for a real update. In dev mode the pipeline keeps its state
   between runs, so re-running is cheap.
4. Changed a projection and want the table rebuilt from the raw layer? **Full
   refresh** the affected table. It replays from the Volume — no Jira calls. That
   is the whole point of keeping `raw_*` append-only.

The VS Code extension's Resource Explorer will deploy and run both the job and the
pipeline, so you rarely need the CLI directly.

## A tight edit loop for projections

Most of your time will go on `10_issues.py` / `20_issue_children.py` column lists.
Don't iterate through pipeline runs for that — the raw table is already there:

```sql
SELECT try_variant_get(payload, '$.fields.customfield_10020', 'double') AS story_points,
       payload:fields.status.statusCategory.key::string                 AS cat
FROM   main.bronze.raw_issues
LIMIT 20;
```

Get the expression right in a SQL editor, then paste it into the projection.

## Before you open a PR

```bash
ruff check src tests pipelines/silver
python tests/test_client.py && python tests/test_registry_and_landing.py
python tests/test_silver_dimensions.py
databricks bundle validate -t dev
```

`bundle validate` catches YAML and variable-interpolation mistakes, which are the
other half of what breaks. It does not validate the pipeline graph — that is what
the pipeline's own **Validate** button is for.

## Adding a table

Reference/lookup entity — one entry, no other changes:

```python
# src/jira_bronze/specs.py
FullSpec(entity="labels", path="/rest/api/3/label", page_size=100),
```

`00_raw.py`, `30_reference.py` and `pipelines/silver/10_dimensions.py` all iterate
the registry, so the raw streaming table, the curated materialized view and a
silver dimension all appear on the next deploy. The silver one starts out with a
generic `id`/`name`/`description` projection and a comment saying so — give it
real columns by adding a `DIMENSIONS` entry. See [silver.md](silver.md).

A new per-issue child needs two edits: emit it in
`extract_incremental._emit_issue`, then add a `CHILDREN` entry in
`20_issue_children.py`. It inherits snapshot-based child deletes and cascade
deletes automatically.

> One caveat from the LDP docs: the list you loop over must only ever grow. Remove
> an entity from `ALL_ENTITIES` and the pipeline **drops** the corresponding table
> from the schema on the next update. Retire tables deliberately.
