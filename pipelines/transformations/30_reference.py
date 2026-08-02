"""Reference / full-refresh entities.

Every run re-reads these endpoints in full, so "current" means "the rows from the
newest extractor run". That single rule makes deletes correct for all 22 tables:
a project, component, sprint or group that no longer comes back is simply absent
from the newest snapshot.

The projection is deliberately generic - `id`, `name`, the fan-out foreign keys,
and the whole object as VARIANT. Twenty-two bespoke column lists would be a lot
of code to maintain for lookup tables nobody joins on more than one or two
columns. Query anything else straight out of the VARIANT::

    SELECT id, payload:lead.displayName::string AS project_lead
    FROM   bronze.projects
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import max as sql_max

from jira_bronze.specs import SPECS

# Columns the extractor stamps onto fan-out rows so they can be joined back.
REFERENCE_COLS = [
    "_key AS id",
    "try_variant_get(payload, '$.name', 'string')        AS name",
    "try_variant_get(payload, '$.description', 'string') AS description",
    "try_variant_get(payload, '$._projectId', 'string')  AS project_id",
    "try_variant_get(payload, '$._projectKey', 'string') AS project_key",
    "try_variant_get(payload, '$._boardId', 'string')    AS board_id",
    "try_variant_get(payload, '$._roleId', 'string')     AS role_id",
    "try_variant_get(payload, '$._groupId', 'string')    AS group_id",
    "try_variant_get(payload, '$._groupName', 'string')  AS group_name",
    "try_variant_get(payload, '$._schemeId', 'string')   AS scheme_id",
    "payload",
    "_extracted_at",
    "_seq",
    "_run_id",
]


def define_reference(entity: str, note: str) -> None:
    @dp.materialized_view(
        name=entity,
        comment=f"Jira `{entity}` as of the latest extractor run. {note}".strip(),
    )
    def _ref(e: str = entity):
        raw = spark.read.table(f"raw_{e}")  # noqa: F821
        # Whole-table max: these entities are re-extracted in full every run.
        newest = raw.groupBy().agg(sql_max("_seq").alias("_seq"))
        return raw.join(newest, ["_seq"], "inner").selectExpr(*REFERENCE_COLS)


for _spec in SPECS:
    if _spec.entity.startswith("_"):
        continue  # internal fan-out helper, not published
    define_reference(_spec.entity, _spec.comment)
