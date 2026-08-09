"""The silver layer's vocabulary, with no Spark in it.

==============  ===========================================================
`fieldmap`      `conf/<env>.yml`: loading, the precedence rules, the
                `extract` grammar, and the SQL each canonical field resolves
                to over the issue `payload`
`schema`        what a standardised issue looks like: dataset names, the
                system column set, the SCD2 change hash, `SilverConfig`
==============  ===========================================================

Both are importable without a `spark`, which is the point of them living in the
wheel rather than beside the pipeline sources: the precedence rules and the
expression grammar are the parts that produce a *plausible* wrong answer when
they are wrong, so they are unit-tested off-platform. The pipeline sources in
`..pipelines.silver` are thin by comparison - they decide what to publish, these
decide what the columns are.

Nothing is re-exported: `from jira_lakehouse.silver.schema import ISSUE_CURRENT`
names where the constant lives, and there is exactly one path to each name.
"""
