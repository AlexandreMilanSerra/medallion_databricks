-- One-off setup, run by a metastore or workspace admin in the SQL editor.
-- Creates one catalog per environment and grants the identities that use them.
-- Safe to re-run.
--
-- Replace before running:
--   <ci-sp-application-id>    application ID of the CI service principal
--   <prod-sp-application-id>  application ID of the prod service principal
-- Groups used below (create them in the account console if they do not exist):
--   data_engineers  builds and owns the pipeline, sees unmasked PII
--   analysts        reads Gold and the metric view, sees masked PII in Silver
--
-- Free Edition and workspaces with default storage: CREATE CATALOG works as written.
-- Workspaces without default storage: add MANAGED LOCATION 's3://...' (or abfss://...)
-- to each CREATE CATALOG.

-- ---------------------------------------------------------------- catalogs
CREATE CATALOG IF NOT EXISTS tpch_dev  COMMENT 'TPC-H medallion: development';
CREATE CATALOG IF NOT EXISTS tpch_ci   COMMENT 'TPC-H medallion: CI builds from pull requests';
CREATE CATALOG IF NOT EXISTS tpch_prod COMMENT 'TPC-H medallion: production';

-- The source data. samples is read-only and readable by every user by default.
-- SELECT * FROM samples.tpch.lineitem LIMIT 10;

-- ---------------------------------------------------------------- engineers (dev)
GRANT USE CATALOG, CREATE SCHEMA, USE SCHEMA, CREATE TABLE, CREATE FUNCTION, CREATE MODEL,
      SELECT, MODIFY, EXECUTE
  ON CATALOG tpch_dev TO `data_engineers`;

-- ---------------------------------------------------------------- CI service principal
GRANT USE CATALOG, CREATE SCHEMA, USE SCHEMA, CREATE TABLE, CREATE FUNCTION, CREATE MODEL,
      SELECT, MODIFY, EXECUTE
  ON CATALOG tpch_ci TO `<ci-sp-application-id>`;

-- ---------------------------------------------------------------- prod service principal
-- The prod job runs as this principal (run_as in databricks.yml). It must also be a
-- member of data_engineers, otherwise it reads masked PII when Silver is rebuilt.
ALTER CATALOG tpch_prod OWNER TO `<prod-sp-application-id>`;

-- ---------------------------------------------------------------- analysts (prod)
-- Analysts read Silver, Gold and the metric view. Bronze, governance internals and
-- dq_failures are not granted. Run these after the first prod run created the schemas.
GRANT USE CATALOG ON CATALOG tpch_prod TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA tpch_prod.silver   TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA tpch_prod.gold     TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA tpch_prod.semantic TO `analysts`;
-- The PII mask function must be executable by anyone who reads a masked column
GRANT USE SCHEMA ON SCHEMA tpch_prod.governance TO `analysts`;
GRANT EXECUTE ON FUNCTION tpch_prod.governance.mask_pii TO `analysts`;
-- The anomaly review queue (ml.v_anomaly_review) is for finance/audit reviewers
-- GRANT USE SCHEMA, SELECT ON SCHEMA tpch_prod.ml TO `finance_reviewers`;

-- ---------------------------------------------------------------- lineage (optional)
-- Lineage is captured automatically. To query it with SQL, an account admin enables
-- the system.access schema (Account console or the system schemas API), then:
-- GRANT USE CATALOG ON CATALOG system TO `data_engineers`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA system.access TO `data_engineers`;
