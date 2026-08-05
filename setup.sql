-- One-time setup. Run once per environment before the first bundle deploy.
--
-- Deliberately NOT managed by the bundle:
--   * in `mode: development` bundles prefix resource names, which would give
--     you `bronze_<your_name>` instead of `bronze`;
--   * `databricks bundle destroy` would drop the schema and take the landing
--     volume - and therefore your replay history - with it.
--
-- Replace `main` if you use a different catalog.

CREATE SCHEMA IF NOT EXISTS main.bronze
  COMMENT 'Raw + curated bronze layer. Jira lands here via the REST API extractor.';

CREATE VOLUME IF NOT EXISTS main.bronze.jira_raw
  COMMENT 'Landing zone for gzipped NDJSON Jira payloads. Auto Loader source.';

CREATE SCHEMA IF NOT EXISTS main.silver
  COMMENT 'Curated silver dimensions, projected from bronze.raw_* by the jira-silver pipeline.';

-- The identity that runs the job needs write on the volume and the schema.
-- Swap in your service principal application id for prod.
GRANT USE CATALOG              ON CATALOG main            TO `jira-ingest-sp`;
GRANT USE SCHEMA, CREATE TABLE ON SCHEMA  main.bronze     TO `jira-ingest-sp`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME main.bronze.jira_raw TO `jira-ingest-sp`;
-- Silver reads bronze and writes silver, so it needs both.
GRANT USE SCHEMA, CREATE TABLE ON SCHEMA  main.silver     TO `jira-ingest-sp`;
GRANT SELECT                   ON SCHEMA  main.bronze     TO `jira-ingest-sp`;

-- Readers only need the curated tables. Point analysts at silver first; bronze
-- stays readable for the VARIANT payloads and the raw replay history.
GRANT USE CATALOG ON CATALOG main        TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA main.silver TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA main.bronze TO `analysts`;
