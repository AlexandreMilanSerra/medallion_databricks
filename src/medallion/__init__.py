"""Shared code for the TPC-H medallion pipeline on Databricks.

The notebooks under ``notebooks/`` stay thin: they read their inputs, call a
transform from this package and write the result with ``write_table``. Business
rules, table metadata and data-quality checks live here so they can be unit tested.
"""

SOURCE_CATALOG = "samples"
SOURCE_SCHEMA = "tpch"

SOURCE_TABLES = (
    "customer",
    "orders",
    "lineitem",
    "part",
    "partsupp",
    "supplier",
    "nation",
    "region",
)

SCHEMAS = {
    "bronze": "Raw copy of samples.tpch with load metadata. Restricted to data engineering.",
    "silver": "Cleaned, typed and labelled tables, plus the rej_lineitem quarantine table.",
    "gold": "Star schema for sales and fulfilment: fct_order_lines and its dimensions.",
    "semantic": "Unity Catalog metric views on top of the Gold star schema.",
    "governance": "Taxonomy and ontology reference tables, and the PII mask function.",
    "dq_failures": "Rows that failed a data-quality check, plus the dq_results run log.",
    "ml": "Anomaly detection on order lines: features, labelled evaluation set, scores, model metrics.",
}
