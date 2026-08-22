# Local development

The extractor is ordinary Python and the pipeline is not — so they are developed
in two different ways. Knowing which is which saves a lot of confused deploys.

## The extractor: run it locally

Everything under `jira_lakehouse.extract` has no Spark dependency except
`state.SyncState`, so most of the extractor runs on your laptop.

```bash
python -m venv .venv && source .venv/bin/activate
# The distribution was renamed jira_bronze -> jira_lakehouse; uninstall the old
# one first or both stay importable and a missed reference looks like it works.
pip uninstall -y jira_bronze 2>/dev/null
pip install -e ".[dev]"
python tests/test_client.py                  # mock Jira, no network
python tests/test_registry_and_landing.py    # registry + envelope
```

To hit your real Jira site but write to a local directory instead of a Volume,
drive the pieces directly rather than going through `extract.cli.extract` (which
expects Databricks secrets and a Spark session):

```python
from jira_lakehouse.extract.client import JiraClient
from jira_lakehouse.extract.landing import LandingWriter
from jira_lakehouse.extract.full import extract_full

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

The six files under `src/jira_lakehouse/pipelines/` are **not importable Python
modules**, even though they sit inside the package. The pipeline runtime executes
them as notebooks — `spark` is injected, there is no `__file__`, and the leading
digits mean `import` could not reach them anyway. The numeric prefixes are reading
order only; LDP derives the refresh order from the table reads themselves.

Three consequences worth knowing before you edit anything in there:

- **They are excluded from the wheel** (`pyproject.toml`,
  `tool.setuptools.packages.find.exclude`). The pipeline reads them from the
  workspace files a bundle deploy syncs. The wheel is installed into that same
  environment, which is how these files import `jira_lakehouse.naming`,
  `jira_lakehouse.specs` and `jira_lakehouse.silver.*` — that is what keeps the
  entity registry and the naming rules defined in exactly one place.
- **Keep non-source files out of that directory.** The pipelines API only accepts
  a bare trailing `**` in a `libraries.glob` — a single asterisk anywhere in the
  path is rejected with `INVALID_PARAMETER_VALUE`, so the glob cannot be narrowed
  to `**/*.py`. Everything under `pipelines/` is a pipeline source, full stop.
- **Anything worth unit-testing belongs in the wheel instead.** A module needing a
  live `spark` at import time can only ever be exercised against a stub;
  `jira_lakehouse.naming` and the four `silver/` modules exist
  precisely so the naming rules, the mapping precedence and the column
  definitions do not.

Declarative pipeline code cannot run locally. `spark` is injected, `dp` decorators
are interpreted by the pipeline engine, and `parse_json`/`try_variant_get` are
server-side. Iterate like this:

1. `databricks bundle deploy -t dev` — dev mode prefixes both pipelines with your
   username, so you get your own copy of every table.
2. Open the pipeline you changed in the workspace UI and click **Validate** first.
   It builds the graph without moving data and catches the whole class of errors
   you actually make here: a typo in a VARIANT path, a missing column in an
   `except_column_list`, a `cluster_by` on a column you renamed.
3. Then **Start** for a real update. In dev mode the pipeline keeps its state
   between runs, so re-running is cheap.
4. Changed a projection and want the table rebuilt from the raw layer? **Full
   refresh** the affected table. It replays from the landing layer — no Jira
   calls. That is the whole point of keeping `bronze_*` append-only.

Which pipeline you touch matters. `jira_lakehouse_silver` is the one you iterate
on: full-refreshing all of it rebuilds from the landing tables in minutes.
`jira_lakehouse_bronze` re-reads the entire Volume, and breaks silver's two
streaming tables until they are refreshed too — see
[pipeline.md §7](pipeline.md#7-refresh-semantics--read-this-before-clicking-anything).

The VS Code extension's Resource Explorer will deploy and run the job and both
pipelines, so you rarely need the CLI directly.

## A tight edit loop for projections

Most of your time will go on column lists — `schema.SYSTEM_COLUMNS`,
`reference.REFERENCE`, the `CHILDREN` dicts. Don't iterate through pipeline runs
for that; the bronze table is already there:

```sql
SELECT try_variant_get(payload, '$.fields.customfield_10020', 'double') AS story_points,
       payload:fields.status.statusCategory.key::string                 AS cat
FROM   main.bronze.bronze_issues
LIMIT 20;
```

Get the expression right in a SQL editor, then paste it into the projection.

## Before you open a PR

```bash
rm -rf build dist src/*.egg-info          # see below before you skip this
ruff check src tests                      # the pipeline sources live under src/ too
python tests/test_client.py && python tests/test_registry_and_landing.py
python tests/test_reference_projection.py && python tests/test_fieldmap.py
python tests/test_child_projection.py && python tests/test_table_naming.py
databricks bundle validate -t dev
```

`build/` is setuptools' staging directory and **it is never cleaned between
builds**, so anything you rename or delete stays there and gets zipped into the
next wheel. The `jira_bronze` -> `jira_lakehouse` rename made that concrete: the
first wheel built afterwards contained *both* packages. `dist/` is worse, because
the job and the pipeline install `../dist/*.whl` as a **glob** — a stale wheel
next to the new one means the deploy installs two distributions that both claim
the `jira-extract` console script. Clear both whenever a name changes.

`test_table_naming.py` and `test_child_projection.py` are the exception to
"pipeline code cannot run locally": they stub `spark` and `pyspark.pipelines` and
execute the transformation modules for real.

`test_reference_projection.py` needs no stubbing at all — the dimension
projections live in the wheel, so it is a plain import. It catches an entity added
to `specs.py` and forgotten, a duplicated column alias, an unbalanced paren, a key
column typed BIGINT, and — the bug the old generic projection had on eighteen
tables — a fan-out stamp read on an entity whose `FullSpec` never writes one.

`test_table_naming.py` executes every pipeline module — bronze and silver — *calls
every flow body*, and asserts no read points at a table nobody defines. That is
the check that catches a prefix/suffix rename landing on the table definitions
but not on the cross-table reads, which builds cleanly and silently empties the
child tables. It also runs the real `conf/dev.yml` through the silver modules, so
a mapping file that cannot be loaded fails here rather than on deploy.

`test_child_projection.py` pins the per-issue column lists: aliases unique and
balanced, every projection reading a bronze entity the extractor actually lands,
every `cluster_by` naming a column the dataset really publishes, and the
traceability tail - `payload` and the extraction stamps - still on the end of
each one. It runs the dataset bodies to get those column lists, so what it
checks is the projection the **table** gets rather than the constant the module
starts from: `silver_issue_link` reshapes twice, and only the second one ships.

`test_fieldmap.py` covers the custom field mapping without Spark: the four
precedence rules and the validity windows that scope them in time, the whole
`extract` grammar, `tracked_columns` validation, and the invariant the design
rests on — that `dev.yml`, `uat.yml` and `prd.yml` declare the *same canonical
names with the same types and different field ids*. A canonical name in one file
and not another is a silver column that appears and disappears with the deploy
target.

None of them can check that the VARIANT paths match Jira's payloads.

`bundle validate` catches YAML and variable-interpolation mistakes, which are the
other half of what breaks. It does not validate the pipeline graph — that is what
the pipeline's own **Validate** button is for.

## Adding a table

Reference/lookup entity — one entry, no other changes:

```python
# src/jira_lakehouse/specs.py
FullSpec(entity="labels", path="/rest/api/3/label", page_size=100),
```

`bronze/00_landing.py` and `silver/30_dimensions.py` both iterate the registry, so
the landing streaming table and the dimension view appear on the next deploy. The
dimension starts on the generic `id`/`name`/`description` projection and says so
in its table comment; promote the fields you actually use by adding a `REFERENCE`
entry in `jira_lakehouse/silver/reference.py`, using the edit loop above to get
the paths right first.

A new per-issue child needs three edits: emit it in `extract/incremental.py`'s
`_emit_issue`, add the entity to `specs.INCREMENTAL_ENTITIES` so it gets a landing
table, then add a projection and a materialized view in
`silver/20_issue_children.py`. Pass `ISSUE_CURRENT` to `latest_child_snapshot` and
it inherits snapshot-based child deletes and cascade deletes automatically.

## Adding a custom field to silver

No pipeline code changes — it is configuration. One entry in **each** of
`conf/dev.yml`, `conf/uat.yml` and `conf/prd.yml`, each naming that
environment's own `customfield_NNNNN`:

```yaml
  - name: acceptance_criteria
    type: string
    sources:
      - projects: ["*"]
        field_id: customfield_11402
```

Find the id per environment with:

```sql
SELECT field_id, field_name, field_type
FROM   main.bronze.silver_issue_fields
WHERE  is_custom AND field_name ILIKE '%acceptance%';
```

Then `python tests/test_fieldmap.py`, deploy, and full-refresh both issue tables.
Until you do, the field is already reachable —
`silver_issue_current.payload:fields.customfield_10105` works today. Mapping it
buys a stable name, a real type, and a column that survives a rename in Jira.

The precedence rules and the supported `extract` forms are in
[silver.md §2](silver.md). The one to know before you scope a rule to a project:
a named project beats another canonical field's `*` for the same field id, which
is how one `customfield_11016` can be story points everywhere and a T-shirt size
in OPS. The same rules also run across *time* — `effective_from` and
`effective_until` bound a rule to a window over the payload's `_extracted_at`,
which is what lets the file be simplified after a Jira admin moves a field
without blanking the history bronze still holds; [silver.md §2.6](silver.md) is
the procedure.

> One caveat from the LDP docs: the list you loop over must only ever grow. Remove
> an entity from `ALL_ENTITIES` and the pipeline **drops** the corresponding table
> from the schema on the next update. Retire tables deliberately.
