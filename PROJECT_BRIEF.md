# Project brief: TPC-H Medallion on Databricks

A port of `../tpch_medallion` (dbt on Snowflake) to Databricks. Read that repo's
`README.md` and models for reference; reuse the design, not the Snowflake-specific code.

## Goal

A Bronze → Silver → Gold pipeline on the TPC-H sample data, with a star schema in
Gold, a semantic layer, governance, data-quality controls and CI/CD. A portfolio
project, so a clear structure and README matter as much as the code.

**Consumer:** sales and supply-chain managers.
**Questions:** revenue by region, segment and month; which customers and parts drive
revenue and margin; which suppliers deliver late; how discounts affect revenue.
**Fact grain:** one row per order line.

## What the Snowflake version has (carry these over)

| Layer | Snowflake version | Contents |
|---|---|---|
| Source | `SNOWFLAKE_SAMPLE_DATA.TPCH_SF1` | 8 TPC-H tables |
| Bronze | `brz_*` (8 models, one `bronze_copy` macro) | Raw copy plus `_loaded_at` and `_source` |
| Silver | `stg_*` (7 models) plus `rej_lineitem` | Renames, types, labels, row-level metrics, quarantine of bad rows |
| Gold | `fct_order_lines`, `dim_customer`, `dim_supplier`, `dim_part`, `dim_date` | Star schema; nation/region folded into customer and supplier |
| Semantic | `sv_sales_fulfilment` (Snowflake semantic view) | Metrics, dimensions and synonyms on Gold |
| Governance | Seeds in `governance` schema | Taxonomy and ontology seeds |
| Data quality | `dq_failures` schema | `store_failures` on all tests |

**Conventions:**
- Prefixes `brz_`, `stg_`, `rej_`, `dim_`, `fct_`. YAML docs for every model and column.
- Row-level logic goes in Silver; anything that aggregates across rows goes in Gold.
- All models are tables, rebuilt on every run (idempotent).
- Clean schema names via a `generate_schema_name` override.
- Model `meta`: `layer`, `domain`, `owner`, `certified`. Columns use `meta: pii: true`
  (customer/supplier `address` and `phone`).

**Data quality:** `unique`, `not_null`, `relationships`, `accepted_values`; a custom
`unique_combination` test for composite keys; reject rules in one macro
(`lineitem_reject_reason`, threshold variable `max_discount` default 0.10); the
reconciliation test `assert_lineitem_reconciles` (every Bronze row lands in exactly
one of `stg_lineitem` or `rej_lineitem`); `analyses/validation_set.sql` checks 10
business questions, semantic layer vs hand-written SQL.

**Governance:** `layer`/`domain`/`owner`/`certified` tags applied by a post-hook from
`meta`; a PII tag plus masking policy so only the engineering role sees real values;
`persist_docs` writes descriptions into the catalog.

**CI/CD:** GitHub Actions. CI runs `dbt deps`, `dbt build` and `dbt docs generate` on
every PR to `main` against an isolated CI database, using a limited role and a
service identity. CD runs after a merge, gated by a `production` environment
approval, with a concurrency lock. `main` is protected (PR plus passing check).
Secrets live only in GitHub; `profiles.yml` for local dev stays in `~/.dbt/`.

## Databricks mapping (starting point)

| Snowflake | Databricks |
|---|---|
| Database / schema | Unity Catalog catalog / schema (e.g. `tpch_dev`, `tpch_ci`, `tpch_prod`) |
| `SNOWFLAKE_SAMPLE_DATA.TPCH_SF1` | `samples.tpch` |
| Warehouse | SQL warehouse (serverless) |
| `dbt-snowflake` | `dbt-databricks` |
| Object tags | Unity Catalog tags (`ALTER TABLE ... SET TAGS`) |
| Tag-based masking policy | Column mask function (`ALTER TABLE ... ALTER COLUMN ... SET MASK`), or ABAC policies |
| Semantic view | Unity Catalog metric views |
| Cortex Analyst | AI/BI Genie space |
| Key-pair service user | Service principal with OAuth M2M (client ID/secret) |
| Setup SQL scripts | SQL scripts and/or Databricks Asset Bundles |

## Decisions still open (ask the user first)

1. dbt (`dbt-databricks`) like the original, or Lakeflow Declarative Pipelines?
2. Which workspace: Free Edition, or a trial/paid one? (This limits service
   principals, tags and masking.)
3. Semantic layer as metric views, plus an optional Genie space?
4. CD with Databricks Asset Bundles, or GitHub Actions alone?

## Working rules

- `main` will be protected: work on branches and open PRs.
- Never commit credentials, `.env`, `profiles.yml` with secrets, or `.claude/skills/`.
- Keep the README in the same style as the Snowflake one: use case, architecture
  table, design decisions, data quality, governance, CI/CD, how to run, roadmap.
