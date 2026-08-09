"""Raw landing -> bronze.raw_* streaming tables.

One streaming table per entity, append-only, schema-stable. The Jira object is
kept whole in a VARIANT column, so a new custom field or a changed field type
never breaks ingestion and never loses data. Everything downstream projects out
of that VARIANT.

Reading as `text` + `parse_json` rather than `cloudFiles.format=json` is
deliberate: JSON schema inference on Jira payloads produces thousands of columns
and drifts every time somebody adds a custom field. Text + VARIANT gives one
fixed schema forever, and `payload:fields.summary::string` is still ergonomic to
query.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import expr

from jira_lakehouse.naming import raw_namer
from jira_lakehouse.specs import ALL_ENTITIES

LANDING_ROOT = spark.conf.get("jira.landing_root")  # noqa: F821 - injected by the pipeline

# `{prefix}_<entity>_{suffix}`, from `jira.raw_table_{prefix,suffix}` - a
# different pair from the curated layer's, deliberately. The prefix defaults to
# `raw`, which is the only reason these are called `raw_issues` rather than
# `issues`; nothing below hardcodes the infix.
#
# Renaming these is the expensive one: they are streaming tables, so a rename
# drops the old table and creates a new one with a fresh Auto Loader checkpoint,
# which re-reads every file in the Volume, and the AUTO CDC flows consuming the
# issues and worklog landing tables reset with it. See docs/pipeline.md 5.5.
raw_name = raw_namer(spark)  # noqa: F821

# Envelope columns written by jira_lakehouse.extract.landing.LandingWriter.
ENVELOPE = [
    "try_variant_get(rec, '$._entity', 'string')           AS _entity",
    "try_variant_get(rec, '$._op', 'string')               AS _op",
    "try_variant_get(rec, '$._key', 'string')              AS _key",
    "try_variant_get(rec, '$._parent_key', 'string')       AS _parent_key",
    "try_variant_get(rec, '$._seq', 'bigint')              AS _seq",
    "try_variant_get(rec, '$._row_seq', 'bigint')          AS _row_seq",
    "try_variant_get(rec, '$._extracted_at', 'timestamp')  AS _extracted_at",
    "try_variant_get(rec, '$._run_id', 'string')           AS _run_id",
    "try_variant_get(rec, '$._payload')                    AS payload",
    "_metadata.file_path                                   AS _source_file",
]


def define_raw_table(entity: str) -> None:
    """Factory so each closure captures its own entity (see LDP for-loop caveat)."""

    @dp.table(
        name=raw_name(entity),
        comment=f"Append-only raw Jira `{entity}` payloads landed from the REST API.",
        cluster_by=["_parent_key", "_key"],
    )
    @dp.expect_or_drop("has_key", "_key IS NOT NULL")
    @dp.expect_or_drop("has_sequence", "_seq IS NOT NULL")
    def _raw(source_entity: str = entity):
        return (
            spark.readStream.format("cloudFiles")  # noqa: F821
            .option("cloudFiles.format", "text")
            # Only pick up files the writer has finished moving into place.
            .option("pathGlobFilter", "*.jsonl.gz")
            .option("cloudFiles.includeExistingFiles", "true")
            # Directory listing is fine here: the writer creates few large files.
            # File notification mode would need extra SNS/SQS setup on AWS.
            .option("cloudFiles.useIncrementalListing", "auto")
            .load(f"{LANDING_ROOT}/{source_entity}")
            .withColumn("rec", expr("parse_json(value)"))
            .selectExpr(*ENVELOPE)
        )


for _entity in ALL_ENTITIES:
    define_raw_table(_entity)
