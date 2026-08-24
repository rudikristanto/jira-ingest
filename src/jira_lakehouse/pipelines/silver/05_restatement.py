"""The corrections made visible: `silver_restatement`.

One row per entry in `restatement/<env>.yml` that survived validation - what it
asserts, where, when, why, and **how much of the history it actually reached**.

That last part is the reason this table exists rather than the file being
documentation enough. A restatement leaves no mark on the rows it corrects: the
whole design is that a corrected `team_name` is indistinguishable from one Jira
always had right, so that a query written against silver needs no opinion about
which is which. The cost of that is a correction which quietly does nothing -
a mistyped issue key, a project that was renamed, a window that closed before
the payloads it meant to cover - looks exactly like one that worked.

So the counts are the check::

    SELECT restatement_id, issues_in_scope, states_asserting_value,
           states_still_matching
    FROM   main.bronze.silver_restatement
    ORDER  BY restatement_id;

``issues_in_scope``
    Distinct issues in `silver_issue_scd2` the entry names - its `issues` and its
    `projects`. **Zero is a mistake**, and gets an `error` row in
    `silver_field_mapping_error` saying so; it is the typo'd key, and it is the
    failure this feature has.

``states_in_scope``
    The same, at state grain: how many rows of the history belong to those
    issues.

``states_asserting_value``
    How many of those now carry the value the entry asserts.

``states_still_matching``
    How many still carry the value its `match` guards on. NULL for an entry with
    no guard. **This is the one to read after a refresh**: zero means the
    correction reached everything it was written for, and anything above zero
    means it did not - a window that closed too early, or a project the scope
    left out.

Time is deliberately not in any of them
---------------------------------------
The counts use the entry's issues and projects and never its window, which looks
like an omission and is the opposite of one.

A state row carries the audit tail of the *newest* payload that produced it,
because an untracked change updates the open row in place rather than opening a
version. So on an interval a correction has **merged** - the whole point of the
feature, two versions either side of a Jira fix collapsing into one -
`_extracted_at` is the post-fix payload's, which is outside the window that
produced the merge. Counting the history through the window would therefore
report zero for exactly the entries that worked best, and the `error` row below
would fire on a correction that did its job perfectly.

Nor the guard, for the first three: once a correction has been applied the column
no longer holds the value `match` names. That is what `states_still_matching` is
*for* - it counts what the correction failed to reach, which is the half of the
question that stays answerable afterwards.

None of these is "rows this entry changed". Nothing here can be: the row it
changed and the row it did not are the same row. What they bound is *the entry
names real issues, this much of their history now agrees with it, and this much
still does not*.

Counted in one pass
-------------------
One scan of `silver_issue_scd2` with four conditional aggregates per entry,
unpivoted back to one row per entry with `stack`. A filter per entry would be a
scan per entry over the largest table silver publishes, for a table that is
usually empty and never has more than a handful of rows.
"""

from pyspark import pipelines as dp

from jira_lakehouse.naming import silver_namer
from jira_lakehouse.silver import schema as S
from jira_lakehouse.silver.restatement import (
    RESTATEMENT,
    RESTATEMENT_SCHEMA,
    restatement_rows,
)

silver_name = silver_namer(spark)  # noqa: F821

# `globals().get`, not `__file__`: a notebook-loaded module has no `__file__`.
CFG = S.silver_config(spark, globals().get("__file__"))  # noqa: F821

RESTATEMENT_TABLE = silver_name(RESTATEMENT)
ISSUE_SCD2 = silver_name(S.ISSUE_SCD2)

#: What `restatement_rows` produced, minus the join key. Spelled out because the
#: projection below has to name them in an order the schema string agrees with,
#: and reading them off a frame would put that agreement thirty lines away.
DECLARED = [
    "restatement_id",
    "column_name",
    "column_type",
    "reason",
    "issue_keys",
    "issue_ids",
    "project_keys",
    "match_is_set",
    "match_value",
    "restated_value",
    "effective_from",
    "effective_until",
    "is_tracked_column",
    "identity_sql",
    "scope_sql",
    "predicate_sql",
    "value_sql",
]

#: The four counts, per entry, as they come back out of `stack`.
COUNTS = [
    "issues_in_scope",
    "states_in_scope",
    "states_asserting_value",
    "states_still_matching",
]


def lit(value: str) -> str:
    """A Python string as a SQL literal. Same helper, same reason, as 00_field_map."""
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


ENV = lit(CFG.environment)

#: Whether the entry is in force at read time, on the same terms
#: `silver_field_mapping.is_current_rule` uses. An expired correction is not a
#: broken one - it is one that stopped applying because Jira itself was fixed -
#: so the two want telling apart wherever either is being triaged.
IS_CURRENT_RULE = (
    "(effective_from IS NULL OR effective_from <= current_timestamp()) "
    "AND (effective_until IS NULL OR effective_until > current_timestamp())"
)


def _counts(entries):
    """`stack` arguments: one group of five per entry, ordinal first.

    Built as a string rather than as columns because `stack` is a table-valued
    expression and takes its arguments positionally - there is no DataFrame API
    spelling of it that is any clearer than the SQL.
    """
    groups = ", ".join(
        f"{index}, issues_{index}, states_{index}, asserting_{index}, matching_{index}"
        for index in range(len(entries))
    )
    return f"stack({len(entries)}, {groups}) AS (ordinal, {', '.join(COUNTS)})"


def _aggregates(entries):
    """Four conditional aggregates per entry, over one scan of the history.

    `identity_sql`, not `scope_sql` - the entry's issues and projects without its
    window. See the module docstring: a merged interval carries the audit tail of
    the payload that *ended* it, so filtering the history by the window would
    score zero for the corrections that worked.

    `count(DISTINCT ...)` only for the issue count. The other three are plain
    counts, so the whole expression collapses to a single shuffle-free partial
    aggregate however many entries there are.
    """
    aggregates = []
    for index, resolved in enumerate(entries):
        scope = resolved.identity_sql
        aggregates += [
            f"count(DISTINCT CASE WHEN {scope} THEN issue_id END) AS issues_{index}",
            f"count(CASE WHEN {scope} THEN 1 END) AS states_{index}",
            (
                f"count(CASE WHEN {scope} AND {resolved.asserts_sql} THEN 1 END) "
                f"AS asserting_{index}"
            ),
            # NULL rather than zero for an unguarded entry: "nothing still holds
            # the old value" and "there was no old value to name" are different
            # answers, and only one of them is evidence the correction landed.
            (
                f"count(CASE WHEN {scope} AND {resolved.guard_sql} THEN 1 END) "
                f"AS matching_{index}"
                if resolved.guard_sql
                else f"CAST(NULL AS BIGINT) AS matching_{index}"
            ),
        ]
    return aggregates


@dp.materialized_view(
    name=RESTATEMENT_TABLE,
    comment=(
        "One row per value correction declared in restatement/<env>.yml: which column "
        "it asserts a different value for, for which issues and projects, over which "
        "window of observation time, and why. Empty is the normal state. "
        "`issues_in_scope` is how many issues the entry names in "
        f"{S.ISSUE_SCD2}; zero means it reaches nothing and is reported as an error in "
        "the mapping-error table. `states_still_matching` is the one to read after a "
        "refresh: zero means the correction reached everything it was written for, and "
        "anything above zero means a window closed too early or a scope left something "
        "out. The counts use the entry's issues and projects and deliberately not its "
        "window - a merged interval carries the audit tail of the payload that ended "
        "it, so counting through the window would score zero for the corrections that "
        "worked best. A correction is carried into history by a full refresh of this "
        "pipeline, never by an update to the tables themselves."
    ),
    cluster_by=["restatement_id"],
)
def restatement():
    entries = CFG.corrections.entries
    declared = spark.createDataFrame(  # noqa: F821
        restatement_rows(CFG.corrections), RESTATEMENT_SCHEMA
    )

    if not entries:
        # No `stack` to build and nothing to count. The table still exists, with
        # the same columns, so a dashboard or a check written against it does not
        # start failing when the last correction is withdrawn.
        counted = declared.selectExpr(
            *DECLARED, *[f"CAST(NULL AS BIGINT) AS {name}" for name in COUNTS]
        )
    else:
        history = spark.read.table(ISSUE_SCD2)  # noqa: F821
        counts = history.selectExpr(*_aggregates(entries)).selectExpr(_counts(entries))
        counted = declared.join(counts, ["ordinal"], "left").selectExpr(*DECLARED, *COUNTS)

    return counted.selectExpr(
        f"{ENV} AS environment",
        f"{CFG.corrections.version} AS restatement_version",
        *DECLARED,
        f"{IS_CURRENT_RULE} AS is_current_rule",
        *COUNTS,
        "current_timestamp() AS resolved_at",
    )
