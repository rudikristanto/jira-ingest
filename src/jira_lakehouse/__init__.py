"""Jira Cloud -> Databricks ingestion (REST API, not Lakeflow Connect).

Two runtimes share this package, which is why it is laid out the way it is:

``extract/``
    The wheel's job side. Pulls Jira over REST and lands gzipped NDJSON in a
    Unity Catalog Volume. Plain Python - no Spark at import time except in
    `state`, which owns the watermark table. `extract.cli` holds the
    `jira-extract` entry point.

``silver/``
    The silver layer's vocabulary: `conf/<env>.yml` parsing, precedence and the
    windows that scope a rule in time (`silver.fieldmap`), the standardised
    column set (`silver.schema`), the
    dimension projections (`silver.reference`) and the rules for reading an
    append-only bronze table as "current" (`silver.sources`). Importable without
    a `spark`, which is what makes all four unit-testable.

``pipelines/``
    Lakeflow declarative pipeline sources - one bronze module that lands the
    Volume into `bronze_*` streaming tables, and the silver modules that derive
    everything else from them. These are *executed* by the pipeline as notebooks,
    never imported, and are excluded from the wheel. Nothing but pipeline sources
    may live in there: the pipelines API only accepts a bare trailing `**` in its
    `libraries.glob`, so the glob cannot be narrowed to `.py`. See
    `docs/local-dev.md`.

``naming`` and ``specs``
    The contract both runtimes read. `naming` composes every table name;
    `specs` is the registry of Jira entities the extractor pulls and the
    pipeline publishes. They sit at the top level because neither side owns
    them - a change to either moves the extractor and the pipeline together.
"""

__version__ = "1.0.0"
