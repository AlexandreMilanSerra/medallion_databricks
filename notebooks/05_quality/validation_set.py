# Databricks notebook source
# MAGIC %md
# MAGIC # Validation set: metric view vs hand-written SQL
# MAGIC Ten business questions, each answered two ways:
# MAGIC - **Semantic route:** `MEASURE()` queries on `semantic.mv_sales_fulfilment`.
# MAGIC - **Reference route:** hand-written SQL on the Gold tables.
# MAGIC
# MAGIC A question passes when the semantic route returns rows and both routes return exactly
# MAGIC the same rows. The task fails if any question does not pass.

# COMMAND ----------

import os
import sys

import pandas as pd

sys.path.append(os.path.abspath("../../src"))

from medallion.params import get_param, identifier

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))
mv = f"{catalog}.semantic.mv_sales_fulfilment"
gold = f"{catalog}.gold"

REF_BASE = f"""
SELECT f.net_revenue, f.gross_margin, f.discount_rate, f.is_late_delivery,
       f.order_id, f.ship_mode, f.order_priority,
       c.customer_name, c.market_segment,
       c.region_name AS customer_region, c.nation_name AS customer_nation,
       s.nation_name AS supplier_nation, p.brand, p.manufacturer,
       d.year AS order_year, d.year_month AS order_month
FROM {gold}.fct_order_lines f
JOIN {gold}.dim_customer c ON f.customer_id = c.customer_id
JOIN {gold}.dim_supplier s ON f.supplier_id = s.supplier_id
JOIN {gold}.dim_part p     ON f.part_id     = p.part_id
JOIN {gold}.dim_date d     ON f.order_date  = d.date_day
"""

LATE = "CASE WHEN is_late_delivery THEN 1 ELSE 0 END"

# (question, semantic route, reference route)
QUESTIONS = [
    (
        "Revenue by region, 1995",
        f"SELECT customer_region, ROUND(MEASURE(total_revenue), 2) AS v FROM {mv} "
        "WHERE order_year = 1995 GROUP BY customer_region",
        "SELECT customer_region, ROUND(SUM(net_revenue), 2) AS v FROM ref_base "
        "WHERE order_year = 1995 GROUP BY customer_region",
    ),
    (
        "Top 5 customer nations by revenue",
        f"SELECT customer_nation, ROUND(MEASURE(total_revenue), 2) AS v FROM {mv} "
        "GROUP BY customer_nation ORDER BY v DESC LIMIT 5",
        "SELECT customer_nation, ROUND(SUM(net_revenue), 2) AS v FROM ref_base "
        "GROUP BY customer_nation ORDER BY v DESC LIMIT 5",
    ),
    (
        "Top 5 supplier nations by late rate",
        f"SELECT supplier_nation, ROUND(MEASURE(late_delivery_rate), 6) AS v FROM {mv} "
        "GROUP BY supplier_nation ORDER BY v DESC LIMIT 5",
        f"SELECT supplier_nation, ROUND(AVG({LATE}), 6) AS v FROM ref_base "
        "GROUP BY supplier_nation ORDER BY v DESC LIMIT 5",
    ),
    (
        "Average discount by segment",
        f"SELECT market_segment, ROUND(MEASURE(average_discount_rate), 6) AS v FROM {mv} GROUP BY market_segment",
        "SELECT market_segment, ROUND(AVG(discount_rate), 6) AS v FROM ref_base GROUP BY market_segment",
    ),
    (
        "Monthly revenue in Europe",
        f"SELECT order_month, ROUND(MEASURE(total_revenue), 2) AS v FROM {mv} "
        "WHERE customer_region = 'EUROPE' GROUP BY order_month",
        "SELECT order_month, ROUND(SUM(net_revenue), 2) AS v FROM ref_base "
        "WHERE customer_region = 'EUROPE' GROUP BY order_month",
    ),
    (
        "Top 10 brands by gross margin",
        f"SELECT brand, ROUND(MEASURE(total_gross_margin), 2) AS v FROM {mv} GROUP BY brand ORDER BY v DESC LIMIT 10",
        "SELECT brand, ROUND(SUM(gross_margin), 2) AS v FROM ref_base GROUP BY brand ORDER BY v DESC LIMIT 10",
    ),
    (
        "Urgent orders per year",
        f"SELECT order_year, MEASURE(order_count) AS v FROM {mv} WHERE order_priority = 'Urgent' GROUP BY order_year",
        "SELECT order_year, COUNT(DISTINCT order_id) AS v FROM ref_base "
        "WHERE order_priority = 'Urgent' GROUP BY order_year",
    ),
    (
        "Ship mode with most late lines",
        f"SELECT ship_mode, MEASURE(late_line_count) AS v FROM {mv} GROUP BY ship_mode ORDER BY v DESC LIMIT 1",
        f"SELECT ship_mode, SUM({LATE}) AS v FROM ref_base GROUP BY ship_mode ORDER BY v DESC LIMIT 1",
    ),
    (
        "Top 5 customers by revenue",
        f"SELECT customer_name, ROUND(MEASURE(total_revenue), 2) AS v FROM {mv} "
        "GROUP BY customer_name ORDER BY v DESC LIMIT 5",
        "SELECT customer_name, ROUND(SUM(net_revenue), 2) AS v FROM ref_base "
        "GROUP BY customer_name ORDER BY v DESC LIMIT 5",
    ),
    (
        "Gross margin by manufacturer",
        f"SELECT manufacturer, ROUND(MEASURE(total_gross_margin), 2) AS v FROM {mv} GROUP BY manufacturer",
        "SELECT manufacturer, ROUND(SUM(gross_margin), 2) AS v FROM ref_base GROUP BY manufacturer",
    ),
]

# COMMAND ----------

spark.sql(REF_BASE).createOrReplaceTempView("ref_base")

rows = []
for i, (question, semantic_sql, reference_sql) in enumerate(QUESTIONS, start=1):
    semantic = spark.sql(semantic_sql)
    reference = spark.sql(reference_sql)
    diff = semantic.exceptAll(reference).count() + reference.exceptAll(semantic).count()
    n_semantic = semantic.count()
    rows.append(
        {
            "q": i,
            "question": question,
            "rows_in_metric_view": n_semantic,
            "rows_with_difference": diff,
            "status": "pass" if diff == 0 and n_semantic > 0 else "fail",
        }
    )

result = pd.DataFrame(rows)
display(result)

failed = result[result.status == "fail"]
if not failed.empty:
    raise AssertionError(f"Validation set failed for: {', '.join(failed.question)}")
