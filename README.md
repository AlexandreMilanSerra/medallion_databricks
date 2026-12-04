# TPC-H Medallion on Databricks

A Bronze → Silver → Gold pipeline on Databricks, built with PySpark notebooks that
run as a scheduled Lakeflow Job and write managed Delta tables in Unity Catalog. The
Gold layer is a star schema for sales and fulfilment performance, with a metric view
as the semantic layer, an ML layer that flags unusual order lines (transaction anomaly
detection with MLflow), governance (tags, PII masking, lineage), data-quality gates
between layers and a CI/CD pipeline around it.

It is a port of [tpch_medallion](https://github.com/AlexandreMilanSerra/tpch_medallion) (dbt on Snowflake). The design is
the same, but it is built with Databricks-native tools instead of dbt.

## Use case

**Consumer:** sales and supply-chain managers.
**Questions answered:** revenue by region, segment and month; which customers and
parts drive revenue and margin; which suppliers deliver late; how discounts affect
revenue.
**Grain of the fact table:** one row per order line.

**ML consumer:** finance and audit reviewers.
**Question answered:** which order lines look unusual (fraud-like pricing, extreme
discounts, sold at a loss, keying errors, backdated shipments) and should be reviewed?

## Architecture

![Architecture](docs/architecture.png)

| Layer | Schema | What it holds | How it is built |
|---|---|---|---|
| Source | `samples.tpch` | 8 TPC-H tables (read-only, built into every workspace) | Provided by Databricks |
| Bronze | `bronze` | Raw copy of each source table plus `_loaded_at` and `_source` | One notebook, run 8 times by a `for_each` task |
| Silver | `silver` | Renamed columns, fixed types, readable labels, line-level metrics, quarantine table | 7 notebooks writing 7 `stg_*` tables plus `rej_lineitem` |
| Gold | `gold` | `fct_order_lines` and 4 dimensions (customer, supplier, part, date) | 5 notebooks |
| Semantic | `semantic` | `mv_sales_fulfilment`, a Unity Catalog metric view on the Gold star | YAML definition plus one notebook |
| Governance | `governance` | Taxonomy and ontology tables, the `mask_pii` function | Setup task, loaded from `seeds/*.csv` |
| ML | `ml` | Order-line features, labelled evaluation set, anomaly scores, model metrics, review queue view | 3 notebooks; model tracked in MLflow and registered in Unity Catalog |
| Data quality | `dq_failures` | Rows that fail a check, plus the `dq_results` run log | Quality tasks between layers |

There is one catalog per environment: `tpch_dev`, `tpch_ci` and `tpch_prod`. Each one has the
same schemas.

### The job

```
setup ─► bronze (for_each × 8) ─► stg_geography ┐
                                  stg_customer  │
                                  stg_supplier  │
                                  stg_orders    ├─► dq_silver ─► dim_customer    ┐
                                  stg_part      │               dim_supplier    │
                                  stg_partsupp  │               dim_part        ├─► dq_gold ─► mv_sales_fulfilment ─► validation_set
                                  stg_lineitem  ┘               dim_date        │       │
                                                                fct_order_lines ┘       │
                                                                                        └─► ml_features ─► ml_train ─► ml_score ─► dq_ml
```

The job is defined in [resources/tpch_medallion.job.yml](resources/tpch_medallion.job.yml)
and deployed with a Databricks Asset Bundle ([databricks.yml](databricks.yml)). It runs daily
at 06:00 UTC in prod, on serverless compute, with one run at a time. Failures are emailed.

### Repository layout

```
databricks.yml                  bundle: targets dev / ci / prod and variables
resources/tpch_medallion.job.yml  the scheduled job and its task graph
notebooks/
  00_setup/setup.py             schemas, PII mask function, governance seeds
  01_bronze/brz_copy.py         one source table → bronze.brz_<table>
  02_silver/stg_*.py            one notebook per Silver table
  03_gold/{dim_*,fct_*}.py      one notebook per Gold table
  04_semantic/                  creates the metric view from semantic/*.yaml
  05_quality/run_checks.py      data-quality gate for one layer
  05_quality/validation_set.py  10 business questions: metric view vs SQL
  06_ml/ml_features.py          features + labelled evaluation set with injected anomalies
  06_ml/ml_train.py             train 3 detectors, log to MLflow, register the champion
  06_ml/ml_score.py             score every order line, build the review queue view
  99_ops/lineage_report.py      reads lineage from system tables (not scheduled)
src/medallion/
  transforms.py                 every Silver/Gold transformation, as pure functions
  rules.py                      lineitem reject rules
  metadata.py                   table registry: descriptions, PII, tags, checks
  quality.py                    check definitions and runner
  governance.py                 comments, tags, masks in Unity Catalog
  writer.py                     write_table(): Delta overwrite + governance
  ml/features.py                order-line features (Spark)
  ml/injection.py               labelled synthetic anomalies (Spark)
  ml/detectors.py               robust z-score, Isolation Forest, LOF (scikit-learn)
  ml/evaluation.py              average precision, precision/recall, recall per type
  ml/model.py                   MLflow pyfunc wrapper registered in Unity Catalog
semantic/mv_sales_fulfilment.yaml  metric view definition
seeds/                          taxonomy and ontology CSVs
setup/00_catalogs_and_grants.sql   one-off admin script: catalogs and grants
tests/                          pytest unit tests (PySpark local session, ML)
.github/workflows/              CI and CD
```

## Design decisions

- **Why Medallion:** each layer has one job, so a wrong number can be traced back
  layer by layer, and each layer can be tested on its own.
- **Bronze:** a copy we own, with load metadata and no business logic. The source is
  a read-only catalog that we do not control.
- **Silver:** cleaning and conforming (names, types, labels, derived line metrics).
  Anything that can be calculated from a single row lives here; anything that needs
  several rows or tables belongs in Gold.
- **Gold:** a star schema with a named consumer. Nation and region are folded into
  the customer and supplier dimensions to keep it simple for BI tools.
- **Notebooks thin, logic in a package:** notebooks only read, call a function from
  `src/medallion/transforms.py` and write. The transformations are pure DataFrame
  functions, so they are unit tested locally without a workspace.
- **Metadata as code:** `src/medallion/metadata.py` plays the role of dbt's
  `schema.yml`. It holds descriptions, PII flags, tags and checks for every table,
  and both the writer and the quality gates read it.
- **Delta, full rebuild:** every table is a managed Delta table, overwritten on
  every run, so re-running gives the same business data (only audit timestamps
  change). Delta keeps each overwrite as a version, so `DESCRIBE HISTORY` and time
  travel show earlier runs.
- **One task per table:** the job graph shows the real dependencies, independent
  tables build in parallel, and a failure points at one table.
- **Serverless:** no clusters to size or start. The same job runs on Free Edition
  and on paid workspaces.

## Data quality

Quality is checked between layers. A failing check fails its task, and the job
skips everything downstream, so Gold is never built on bad Silver data.

- **Checks:** `unique`, `not_null`, `relationships`, `accepted_values` and
  `unique_combination` for composite keys. They are declared per table in
  `metadata.py` and compiled to SQL that returns the failing rows.
- **Stored failures:** failing rows are saved to `dq_failures.<table>__<check>`, and
  every result is appended to `dq_failures.dq_results` with the job run ID.
- **Quarantine:** `stg_lineitem` holds only valid order lines. Rows that break a
  rule go to `rej_lineitem` with the reason (`discount out of range`,
  `receipt before ship`, `non-positive quantity`). The rules live in
  `rules.py`, and the discount limit is a job parameter (`max_discount`, default 0.10).
- **Reconciliation:** the check `assert_lineitem_reconciles` makes sure every Bronze
  row ends up in exactly one of the two tables.
- **Validation set:** the last task answers ten business questions two ways
  (`MEASURE()` on the metric view and hand-written SQL on Gold), and fails if any
  answer differs.

TPC-H is synthetic and clean, so no rows are rejected by default. To see the
quarantine working, run the job with a stricter threshold:

```bash
databricks bundle run tpch_medallion --params max_discount=0.05
```

## ML layer: transaction anomaly detection

### The use case

Finance and audit teams cannot check every order line, so they review a short queue
of the most unusual ones. The ML layer builds that queue every day: it scores every
order line in `fct_order_lines` and flags the most unusual 0.5% (the review budget,
`alert_rate`), each with the reason that made it stand out.

The anomalies it is meant to catch are typical control failures:

| Anomaly | What it looks like | Why it matters |
|---|---|---|
| Price inflation | Billed at 1.5x to 3x the part's list price | Overbilling, pricing errors |
| Extreme discount | 30% to 90% discount (policy maximum is 10%) | Unauthorised discounts, revenue leakage |
| Cost above price | Unit supply cost 1.5x to 3x the selling price | Sold at a loss, wrong cost or price master data |
| Quantity spike | 20x to 100x the usual quantity at a normal unit price | Keying errors, fake bulk orders |
| Backdated shipment | Shipped 1 to 30 days before the order was placed | Backdating, revenue recognition issues |

### The problem with TPC-H, and how it is solved

TPC-H is synthetic and clean: it has no fraud and no labels, so a detector's
accuracy cannot be measured on it directly. The fix is **labelled anomaly injection**:

1. Take a sample of real order lines (`eval_sample_size`, default 300 000).
2. Perturb about 1% of them (`anomaly_rate`) into one of the five anomaly types above,
   split evenly, and keep the label (`is_injected`, `anomaly_type`).
3. Measure every detector against those labels.

The injected rows only exist in `ml.anomaly_eval_set`. Gold is never modified, and
the production scores are computed on the real data only.

### Features

One row per order line, all computed from Gold (`src/medallion/ml/features.py`):

| Feature | Meaning | Normal range in TPC-H |
|---|---|---|
| `quantity` | Units ordered | 1 to 50 |
| `unit_price_to_list_ratio` | Unit price billed / list price | Exactly 1.0 |
| `discount_rate` | Discount | 0 to 0.10 |
| `unit_cost_to_price_ratio` | Unit supply cost / unit price | 0 to about 1.1 |
| `gross_margin_rate` | Gross margin / net revenue | |
| `log_extended_price` | log(1 + extended price) | |
| `days_order_to_ship` | Ship date − order date | 1 to 121 |
| `days_ship_to_receipt` | Receipt date − ship date | 1 to 30 |

Injected anomalies go through the same feature code as real lines, so the model
cannot tell them apart by anything except their values.

### Detectors

All three are unsupervised: they are trained on real lines only (200 000 lines not
in the evaluation set) and learn what "normal" looks like.

| Detector | How it works | Strengths | Weaknesses |
|---|---|---|---|
| **Robust z-score** | Distance from the median in MAD units, per feature; the score is the largest one | Simple, explainable, the baseline to beat | Looks at one feature at a time |
| **Isolation Forest** | Random trees; rare points are isolated in few splits | Scales to millions of rows, catches combinations | Splits only inside the training range (see below) |
| **Local Outlier Factor** | Compares a point's local density with its neighbours' | Catches local and out-of-range outliers | Memory grows with the training set, trained on a 20 000-row subsample |

Each detector's **alert threshold** is set on the training data so that 0.5% of
normal lines would be flagged (`alert_rate`), the size of the review queue.

**A finding worth knowing about Isolation Forest.** Its trees only draw split points
inside the range seen during training. A 70% discount, when training only saw 0% to
10%, ends up in the same leaf as the highest normal discount, so it is not isolated
any faster. Every injected anomaly here lies outside the normal range of at least one
feature, which is exactly Isolation Forest's blind spot. The unit test
`test_isolation_forest_misses_out_of_range_anomalies` documents this behaviour,
and the champion selection picks a better detector automatically.

### Evaluation and champion selection

`ml_train` logs everything to an MLflow experiment
(`/Shared/tpch_medallion_anomaly_detection_<catalog>`): one parent run per training,
and one child run per detector with its parameters, metrics and model.

| Metric | Meaning |
|---|---|
| `average_precision` | Area under the precision-recall curve. **Headline metric.** A random detector scores the anomaly rate (about 0.01) |
| `roc_auc` | Ranking quality. Looks good even for weak detectors when positives are rare, so it is secondary |
| `precision_at_k` | Share of injected anomalies in the top *k* scores, *k* = number injected |
| `precision_at_threshold`, `recall_at_threshold` | Quality at the alert threshold actually used in production |
| `recall__<anomaly_type>` | Share of each anomaly type caught at the threshold |

The detector with the best average precision becomes the **champion**. It is
registered in Unity Catalog as `<catalog>.ml.order_line_anomaly_detector`, with the
alias `@champion` and tags for the detector, its average precision and the job run.
**Quality gate:** if the best average precision is below `min_average_precision`
(default 0.5), the task fails, the alias is not moved, and scoring keeps the previous
champion.

On a simulation with TPC-H-like distributions (not the real data), Local Outlier
Factor scored an average precision of about 0.93, the robust z-score about 0.81
(it misses almost all backdated shipments, which are only slightly outside the
normal range) and Isolation Forest about 0.05. Check the MLflow experiment or
`ml.anomaly_model_metrics` for the numbers on the real data.

### Scoring and the review queue

`ml_score` loads `@champion` from Unity Catalog and scores all order lines in
parallel with an MLflow Spark UDF. The registered model always has the same
contract, whichever detector won: features in; `anomaly_score`, `is_anomaly` and
`top_feature` (the feature that deviates most, used as the reason) out.

| Object | Contents |
|---|---|
| `ml.order_line_features` | Features of every real order line |
| `ml.anomaly_eval_set` | Labelled evaluation sample with injected anomalies |
| `ml.anomaly_eval_scores` | Every detector's score on the evaluation set (latest run) |
| `ml.anomaly_model_metrics` | Every metric of every detector in every run (appended) |
| `ml.order_line_anomaly_scores` | Champion score for every real order line |
| `ml.v_anomaly_review` | Flagged lines with customer, supplier, part and amounts, the review queue |

`dq_ml` then checks that every line was scored exactly once, that the scores link
back to `fct_order_lines`, and that no more than 5% of lines are flagged (a sign of
drift or a broken threshold).

Because TPC-H is clean, every line flagged on the real data is a false positive by
construction: the queue shows what reviewers would see, while precision and recall
come from the labelled evaluation set.

### Running it on Free Edition

Everything runs on serverless CPU compute. The ML notebooks install scikit-learn and
MLflow with `%pip`, MLflow tracking and the Unity Catalog model registry are
included, and scoring is batch (no Model Serving endpoint needed).

To change the review budget or the injection rate for one run:

```bash
databricks bundle run tpch_medallion --params alert_rate=0.01,anomaly_rate=0.02
```

```sql
-- Review queue, most unusual first
SELECT * FROM tpch_dev.ml.v_anomaly_review ORDER BY anomaly_score DESC LIMIT 50;

-- Detector comparison in the latest training run
SELECT detector, metric, ROUND(value, 3) AS value, is_champion
FROM tpch_dev.ml.anomaly_model_metrics
WHERE job_run_id = (SELECT MAX_BY(job_run_id, trained_at) FROM tpch_dev.ml.anomaly_model_metrics)
  AND metric IN ('average_precision', 'precision_at_threshold', 'recall_at_threshold')
ORDER BY metric, value DESC;
```

## Governance

- **Unity Catalog:** one catalog per environment, created once by an admin
  (`setup/00_catalogs_and_grants.sql`); the job creates the schemas itself.
- **Tags:** `layer`, `domain`, `owner` and `certified` are set on every table by
  `write_table()`, right after it is written. Gold and the metric view are
  `certified = true`.
- **PII:** customer and supplier `address` and `phone` get the `pii` tag in
  Bronze and Silver. In Silver they also get the column mask
  `governance.mask_pii`: members of `data_engineers` see the real values,
  everyone else sees `*** MASKED ***`. Bronze is not masked, because only data
  engineering is granted access to it. Gold has no PII.
- **Documentation:** table and column descriptions from `metadata.py` are written
  as Unity Catalog comments, so they show up in Catalog Explorer and in Genie.
- **Lineage:** Unity Catalog captures table- and column-level lineage automatically,
  because every read and write uses table names. Nothing needs configuring. See
  it in Catalog Explorer → table → **Lineage**, or query
  `system.access.table_lineage` (`notebooks/99_ops/lineage_report.py`).
- **Models:** the anomaly model is a Unity Catalog object like the tables, with
  versions, the `@champion` alias, tags and lineage from its training tables.
- **Taxonomy and ontology:** stored in `governance.taxonomy_terms`,
  `governance.ontology_concepts` and `governance.ontology_relations`.

## CI/CD

**CI** (`.github/workflows/ci.yml`) runs on every pull request to `main`. It first runs
`ruff` and `pytest`, including the PySpark transform tests on a local Spark and the
ML tests (features, injection, detectors, metrics, model contract). It then
validates and deploys the bundle to the `ci` target and runs the whole job against the
isolated `tpch_ci` catalog, as the CI service principal. `main` is protected:
a pull request and a passing check are required.

**CD** (`.github/workflows/cd.yml`) runs after a merge to `main` and can also be
started by hand. It uses the GitHub environment `production`, which requires a
reviewer's approval, deploys the bundle to the `prod` target and runs the job once.
From then on the job runs on its daily schedule as the prod service principal
(`run_as`). A concurrency rule prevents two deployments from running at the same time.

**Secrets** (names only; the values live in GitHub, never in the repository):

- Repository: `DATABRICKS_HOST`, `DATABRICKS_CI_CLIENT_ID`, `DATABRICKS_CI_CLIENT_SECRET`.
- Environment `production`: `DATABRICKS_PROD_CLIENT_ID`, `DATABRICKS_PROD_CLIENT_SECRET`.

Both service principals authenticate with OAuth M2M (client ID and secret).

## How to run it

### Prerequisites

- A Databricks workspace with Unity Catalog and serverless compute (Free Edition is
  enough for the pipeline; service principals and CI/CD need a trial or paid workspace).
- The [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) (v0.250 or later).
- Python 3.11+ and Java 17 for the local tests.

### 1. Create the catalogs (once, as an admin)

Run `setup/00_catalogs_and_grants.sql` in the SQL editor. At minimum you need
`tpch_dev`; the CI, prod and analyst grants can wait until you set up CI/CD.

### 2. Log in with the CLI

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com
```

This stores a profile in `~/.databrickscfg`, outside the repository.

### 3. Deploy and run in dev

```bash
databricks bundle validate
databricks bundle deploy          # target dev, catalog tpch_dev
databricks bundle run tpch_medallion
```

You can also open any notebook in the workspace and run it on its own; each one
defaults to `catalog = tpch_dev`.

### 4. Explore

```sql
SELECT customer_region, MEASURE(total_revenue) AS revenue
FROM tpch_dev.semantic.mv_sales_fulfilment
GROUP BY ALL ORDER BY revenue DESC;

SELECT * FROM tpch_dev.dq_failures.dq_results ORDER BY checked_at DESC;
```

To ask questions in natural language, create an AI/BI Genie space on
`semantic.mv_sales_fulfilment`.

### 5. Run the tests locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
ruff check . && pytest
```

The Spark tests are skipped when no Java runtime is installed.

## Production roadmap

- **Incremental loads:** `MERGE` or Change Data Feed for `lineitem` instead of a
  full rebuild, and Auto Loader if real files replace `samples`.
- **History:** SCD Type 2 customer dimension.
- **Data quality:** write-audit-publish so consumers never read unvalidated data,
  quarantine for the other Silver tables, severity levels on checks.
- **Governance:** governed tags and ABAC policies instead of per-column masks,
  row filters by region.
- **Semantic layer:** a Genie space and an AI/BI dashboard deployed from the bundle.
- **CI:** a catalog or schema per pull request, so parallel PRs do not share `tpch_ci`.
- **ML:** a rule-based check for backdated shipments next to the model (the cheapest
  detector for a hard rule), Lakehouse Monitoring on the score distribution for drift,
  a feedback loop where reviewers label flagged lines so a supervised model can be
  trained later, and champion/challenger comparison against the current champion
  instead of a fixed gate.
