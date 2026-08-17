"""The gold layer's vocabulary: what the business means by what silver landed.

Bronze answers "what did Jira say". Silver answers "what does the business call
it". Gold answers "what does it *mean*" - which project is this work under, is it
on track, when was the commitment made, how long did it sit in review.

Every one of those is a definition somebody owns, and the whole reason they live
here is that there is exactly one place to argue with them. The three modules:

===============  ==========================================================
``model``        ``conf/gold.yml`` parsed, validated and compiled to SQL
``lineage``      the portfolio chain: parent climb + issue-link hops
``schema``       dataset names, column lists, and the derived-column SQL
===============  ==========================================================

All three are plain importable Python with no ``spark`` at import time, the same
split silver uses: ``jira_lakehouse.gold`` decides what the columns are,
``jira_lakehouse.pipelines.gold`` decides what to publish. That is what lets
``tests/test_gold_model.py`` check the role resolution, the date precedence and
the generated SQL without a Databricks.
"""
