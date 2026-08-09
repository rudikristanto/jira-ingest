# Pipeline sources

Lakeflow declarative pipeline (LDP) source files. Both layers, one pipeline:

```
bronze/   00_raw  10_issues  20_issue_children  30_reference
silver/   00_field_map  10_issue_tables  20_issue_facts  30_dimensions
```

**These are not importable Python modules.** They are executed by the pipeline
runtime as notebooks, with `spark` injected into the namespace and no `__file__`,
and their filenames start with digits so `import` could not reach them anyway.
The numeric prefixes are for reading order only — LDP derives the refresh order
from the table reads themselves, not from the file names.

Two consequences worth knowing before you edit anything here:

- **They are excluded from the wheel** (`pyproject.toml`,
  `tool.setuptools.packages.find.exclude`). The pipeline reads them from the
  workspace files a bundle deploy syncs, which is what
  `resources/jira_lakehouse.pipeline.yml` points `root_path` and its `glob` at.
  The wheel is installed into the same pipeline environment, so these files
  import `jira_lakehouse.naming`, `jira_lakehouse.specs` and
  `jira_lakehouse.silver.*` from it — that is how the entity registry and the
  naming rules stay defined in exactly one place.
- **Anything worth unit-testing belongs in the wheel, not here.** A module that
  needs a live `spark` at import time can only be exercised against a stub;
  `jira_lakehouse.naming`, `jira_lakehouse.silver.fieldmap` and
  `jira_lakehouse.silver.schema` exist precisely so the naming rules, the
  mapping precedence and the column definitions do not.

`tests/test_table_naming.py` executes all eight files against a stubbed `spark`
and `pyspark.pipelines` and calls every flow body, so a broken import or a
renamed read fails there rather than on a deploy.
