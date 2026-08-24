"""The silver layer's vocabulary, with no Spark in it.

==============  ===========================================================
`fieldmap`      `conf/<env>.yml`: loading, the precedence rules, the
                `extract` grammar, the validity windows that scope a rule in
                time, and the SQL each canonical field resolves to - over the
                issue `payload`, and over `_extracted_at` where a rule is bounded
`restatement`   `restatement/<env>.yml`: values Jira got wrong, what they
                should have been, and the scoped `CASE` that asserts it - which
                is what carries a correction into history rather than only into
                the present
`schema`        what a standardised issue looks like: dataset names, the
                system column set, the SCD2 change hash, `SilverConfig`
`reference`     one projection per reference entity - the columns the 22
                dimension views publish over bronze's VARIANT payloads
`sources`       how silver reads bronze: newest-row, latest-snapshot and
                newest-run, the recipes every module here shares
==============  ===========================================================

All five are importable without a `spark`, which is the point of them living in
the wheel rather than beside the pipeline sources: the precedence rules, the
expression grammar and the definition of "current" are the parts that produce a
*plausible* wrong answer when they are wrong, so they are unit-tested
off-platform. `sources` takes `spark` as an argument rather than reaching for a
global, for the same reason. The pipeline sources in `..pipelines.silver` are
thin by comparison - they decide what to publish, these decide what the columns
are and where the rows come from.

Nothing is re-exported: `from jira_lakehouse.silver.schema import ISSUE_CURRENT`
names where the constant lives, and there is exactly one path to each name.
"""
