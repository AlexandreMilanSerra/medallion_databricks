"""Table registry: descriptions, governance metadata and quality checks.

This is the Databricks counterpart of the dbt ``schema.yml`` files. ``write_table``
reads it to write comments, tags and masks into Unity Catalog after every write,
and the quality task reads it to know which checks to run.
"""

from __future__ import annotations

from dataclasses import dataclass

from medallion.ml.features import FEATURES
from medallion.ml.injection import ANOMALY_TYPES
from medallion.quality import (
    Check,
    accepted_values,
    custom,
    not_null,
    relationships,
    unique,
    unique_combination,
)
from medallion.rules import REJECT_REASONS

OWNER = "data_engineering"
DOMAIN = "sales"
CERTIFIED_LAYERS = {"gold"}
# Silver is what analysts read, so PII is masked there. Bronze is tagged but not
# masked: only data engineering is granted access to the bronze schema.
MASKED_LAYERS = {"silver"}


@dataclass(frozen=True)
class Column:
    name: str
    description: str
    pii: bool = False


@dataclass(frozen=True)
class Table:
    name: str
    layer: str  # also the schema name
    description: str
    columns: tuple[Column, ...] = ()
    checks: tuple[Check, ...] = ()
    # False when only some columns are documented (raw Bronze copies, quarantine)
    documents_all_columns: bool = True
    domain: str = DOMAIN
    owner: str = OWNER

    def fqn(self, catalog: str) -> str:
        return f"{catalog}.{self.layer}.{self.name}"

    @property
    def certified(self) -> bool:
        return self.layer in CERTIFIED_LAYERS

    @property
    def tags(self) -> dict[str, str]:
        return {
            "layer": self.layer,
            "domain": self.domain,
            "owner": self.owner,
            "certified": str(self.certified).lower(),
        }

    @property
    def pii_columns(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns if c.pii)

    @property
    def masks_pii(self) -> bool:
        return self.layer in MASKED_LAYERS and bool(self.pii_columns)


C = Column  # short alias for the registry below

AUDIT_COLUMNS = (
    C("_loaded_at", "When the row was copied into Bronze."),
    C("_source", "Fully qualified name of the source table."),
)

# --------------------------------------------------------------------------- #
# Bronze: raw copies. Only audit and PII columns are documented.
# --------------------------------------------------------------------------- #

_BRONZE_PII = {
    "customer": (C("c_address", "Customer address.", pii=True), C("c_phone", "Customer phone.", pii=True)),
    "supplier": (C("s_address", "Supplier address.", pii=True), C("s_phone", "Supplier phone.", pii=True)),
}

BRONZE = [
    Table(
        name=f"brz_{src}",
        layer="bronze",
        description=f"Raw copy of samples.tpch.{src} with load metadata. No business logic.",
        columns=_BRONZE_PII.get(src, ()) + AUDIT_COLUMNS,
        documents_all_columns=False,
    )
    for src in ("customer", "orders", "lineitem", "part", "partsupp", "supplier", "nation", "region")
]

# --------------------------------------------------------------------------- #
# Silver
# --------------------------------------------------------------------------- #

RECONCILIATION_SQL = """
SELECT src_rows, valid_rows, rejected_rows
FROM (
  SELECT
    (SELECT COUNT(*) FROM {catalog}.bronze.brz_lineitem) AS src_rows,
    (SELECT COUNT(*) FROM {catalog}.silver.stg_lineitem) AS valid_rows,
    (SELECT COUNT(*) FROM {catalog}.silver.rej_lineitem) AS rejected_rows
)
WHERE src_rows != valid_rows + rejected_rows
"""

SILVER = [
    Table(
        "stg_geography",
        "silver",
        "Nation joined to its region. One row per nation.",
        (
            C("nation_id", "Nation identifier."),
            C("nation_name", "Name of the nation."),
            C("region_id", "Region identifier."),
            C("region_name", "Name of the region the nation belongs to."),
        ),
        (unique("nation_id"), not_null("nation_id"), not_null("region_name")),
    ),
    Table(
        "stg_customer",
        "silver",
        "Cleaned customers with standardised names and types. One row per customer.",
        (
            C("customer_id", "Customer identifier."),
            C("customer_name", "Customer name."),
            C("address", "Customer address. Personal data.", pii=True),
            C("nation_id", "Nation where the customer is located."),
            C("phone", "Customer phone number. Personal data.", pii=True),
            C("account_balance", "Account balance of the customer."),
            C("market_segment", "Market segment of the customer."),
        ),
        (
            unique("customer_id"),
            not_null("customer_id"),
            relationships("nation_id", "silver.stg_geography", "nation_id"),
            accepted_values(
                "market_segment",
                ["AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"],
            ),
        ),
    ),
    Table(
        "stg_supplier",
        "silver",
        "Cleaned suppliers. One row per supplier.",
        (
            C("supplier_id", "Supplier identifier."),
            C("supplier_name", "Supplier name."),
            C("address", "Supplier address. Personal data.", pii=True),
            C("nation_id", "Nation where the supplier is located."),
            C("phone", "Supplier phone number. Personal data.", pii=True),
            C("account_balance", "Account balance of the supplier."),
        ),
        (
            unique("supplier_id"),
            not_null("supplier_id"),
            relationships("nation_id", "silver.stg_geography", "nation_id"),
        ),
    ),
    Table(
        "stg_orders",
        "silver",
        "Cleaned orders with readable status and priority. One row per order.",
        (
            C("order_id", "Order identifier."),
            C("customer_id", "Customer who placed the order."),
            C("order_status", "Open, Fulfilled or Partially fulfilled."),
            C("total_price", "Total price of the order as stated in the source."),
            C("order_date", "Date the order was placed."),
            C("order_priority_code", "Priority code, 1 (urgent) to 5 (low)."),
            C("order_priority", "Priority label: Urgent, High, Medium, Not Specified or Low."),
            C("clerk", "Clerk who handled the order."),
        ),
        (
            unique("order_id"),
            not_null("order_id"),
            relationships("customer_id", "silver.stg_customer", "customer_id"),
            accepted_values("order_status", ["Open", "Fulfilled", "Partially fulfilled"]),
            accepted_values("order_priority", ["Urgent", "High", "Medium", "Not Specified", "Low"]),
        ),
    ),
    Table(
        "stg_part",
        "silver",
        "Cleaned parts. One row per part.",
        (
            C("part_id", "Part identifier."),
            C("part_name", "Part name."),
            C("manufacturer", "Manufacturer of the part."),
            C("brand", "Brand of the part."),
            C("part_type", "Type of part."),
            C("part_size", "Size of the part."),
            C("container", "Container the part is shipped in."),
            C("retail_price", "Retail price of the part."),
        ),
        (unique("part_id"), not_null("part_id")),
    ),
    Table(
        "stg_partsupp",
        "silver",
        "Which supplier offers which part, at what cost. One row per part and supplier.",
        (
            C("part_id", "Part identifier."),
            C("supplier_id", "Supplier identifier."),
            C("available_quantity", "Quantity the supplier has available."),
            C("supply_cost", "Cost per unit charged by the supplier."),
        ),
        (
            unique_combination(["part_id", "supplier_id"]),
            not_null("part_id"),
            not_null("supplier_id"),
        ),
    ),
    Table(
        "stg_lineitem",
        "silver",
        "Valid order lines with labels and line-level metrics. Rows that break a rule "
        "are in rej_lineitem instead. One row per order line.",
        (
            C("order_line_id", "Unique key of the order line (order id plus line number)."),
            C("order_id", "Order the line belongs to."),
            C("line_number", "Line number within the order."),
            C("part_id", "Part sold on the line."),
            C("supplier_id", "Supplier that delivers the line."),
            C("quantity", "Quantity ordered."),
            C("extended_price", "Quantity times unit price, before discount."),
            C("discount_rate", "Discount as a fraction, for example 0.05."),
            C("tax_rate", "Tax as a fraction."),
            C("return_status", "Returned, Accepted or Not yet received."),
            C("line_status", "Open or Fulfilled."),
            C("ship_date", "Date the line was shipped."),
            C("commit_date", "Date delivery was committed for."),
            C("receipt_date", "Date the goods were received."),
            C("ship_mode", "Transport mode."),
            C("net_revenue", "Extended price after discount."),
            C("net_revenue_with_tax", "Net revenue plus tax."),
            C("days_ship_to_receipt", "Days between shipping and receipt."),
            C("is_late_delivery", "True when received after the committed date."),
            C("days_late", "Days received after the committed date, 0 if on time."),
        ),
        (
            unique("order_line_id"),
            not_null("order_line_id"),
            unique_combination(["order_id", "line_number"]),
            relationships("order_id", "silver.stg_orders", "order_id"),
            accepted_values("return_status", ["Returned", "Accepted", "Not yet received"]),
            accepted_values("line_status", ["Open", "Fulfilled"]),
            custom("assert_lineitem_reconciles", RECONCILIATION_SQL),
        ),
    ),
    Table(
        "rej_lineitem",
        "silver",
        "Quarantine table. Bronze order lines that broke a quality rule, with the "
        "reason. Empty when the data is clean.",
        (
            C("reject_reason", "Which rule the row broke."),
            C("_rejected_at", "When the row was quarantined."),
        ),
        (accepted_values("reject_reason", REJECT_REASONS),),
        documents_all_columns=False,
    ),
]

# --------------------------------------------------------------------------- #
# Gold
# --------------------------------------------------------------------------- #

GOLD = [
    Table(
        "dim_customer",
        "gold",
        "Customer dimension with nation and region folded in. One row per customer.",
        (
            C("customer_id", "Customer identifier."),
            C("customer_name", "Customer name."),
            C("market_segment", "Customer market segment."),
            C("account_balance", "Account balance of the customer."),
            C("nation_name", "Nation of the customer."),
            C("region_name", "Region of the customer."),
        ),
        (unique("customer_id"), not_null("customer_id"), not_null("region_name")),
    ),
    Table(
        "dim_supplier",
        "gold",
        "Supplier dimension with nation and region folded in. One row per supplier.",
        (
            C("supplier_id", "Supplier identifier."),
            C("supplier_name", "Supplier name."),
            C("account_balance", "Account balance of the supplier."),
            C("nation_name", "Nation of the supplier."),
            C("region_name", "Region of the supplier."),
        ),
        (unique("supplier_id"), not_null("supplier_id"), not_null("region_name")),
    ),
    Table(
        "dim_part",
        "gold",
        "Part dimension. One row per part.",
        (
            C("part_id", "Part identifier."),
            C("part_name", "Part name."),
            C("manufacturer", "Manufacturer of the part."),
            C("brand", "Brand of the part."),
            C("part_type", "Type of part."),
            C("part_size", "Size of the part."),
            C("container", "Container the part is shipped in."),
            C("retail_price", "Retail price of the part."),
        ),
        (unique("part_id"), not_null("part_id")),
    ),
    Table(
        "dim_date",
        "gold",
        "Calendar dimension, 1992 to 1998. One row per day.",
        (
            C("date_day", "Calendar date."),
            C("year", "Calendar year."),
            C("quarter", "Calendar quarter, 1 to 4."),
            C("month_number", "Month number, 1 to 12."),
            C("month_name", "Month name, for example January."),
            C("year_month", "Year and month as YYYY-MM."),
            C("day_of_month", "Day of the month."),
            C("day_of_week_number", "ISO day of week, 1 = Monday to 7 = Sunday."),
            C("day_name", "Day name, for example Monday."),
            C("is_weekend", "True on Saturday and Sunday."),
        ),
        (unique("date_day"), not_null("date_day")),
    ),
    Table(
        "fct_order_lines",
        "gold",
        "Fact table at order-line grain. Revenue, discount, margin proxy and delivery "
        "performance, linked to the customer, supplier, part and date dimensions.",
        (
            C("order_line_id", "Unique key of the order line (order id plus line number)."),
            C("order_id", "Order the line belongs to."),
            C("line_number", "Line number within the order."),
            C("customer_id", "Link to dim_customer."),
            C("part_id", "Link to dim_part."),
            C("supplier_id", "Link to dim_supplier."),
            C("order_date", "Link to dim_date."),
            C("ship_date", "Date the line was shipped."),
            C("commit_date", "Date delivery was committed for."),
            C("receipt_date", "Date the goods were received."),
            C("order_status", "Status of the order."),
            C("order_priority", "Priority of the order."),
            C("line_status", "Status of the line."),
            C("return_status", "Return status of the line."),
            C("ship_mode", "Transport mode."),
            C("quantity", "Quantity ordered."),
            C("extended_price", "Quantity times unit price, before discount."),
            C("discount_rate", "Discount as a fraction."),
            C("discount_amount", "Money given away in discount."),
            C("net_revenue", "Extended price after discount."),
            C("net_revenue_with_tax", "Net revenue plus tax."),
            C("supply_cost_total", "Supply cost times quantity."),
            C("gross_margin", "Net revenue minus supply cost. A proxy, not accounting margin."),
            C("days_ship_to_receipt", "Days between shipping and receipt."),
            C("is_late_delivery", "True when received after the committed date."),
            C("days_late", "Days received after the committed date, 0 if on time."),
        ),
        (
            unique("order_line_id"),
            not_null("order_line_id"),
            not_null("customer_id"),
            relationships("customer_id", "gold.dim_customer", "customer_id"),
            not_null("part_id"),
            relationships("part_id", "gold.dim_part", "part_id"),
            not_null("supplier_id"),
            relationships("supplier_id", "gold.dim_supplier", "supplier_id"),
            not_null("order_date"),
            relationships("order_date", "gold.dim_date", "date_day"),
        ),
    ),
]

# --------------------------------------------------------------------------- #
# ML: transaction anomaly detection on order lines
# --------------------------------------------------------------------------- #

FEATURE_COLUMNS = (
    C("quantity", "Quantity ordered."),
    C("unit_price_to_list_ratio", "Unit price billed divided by the part's list price. 1.0 in clean TPC-H data."),
    C("discount_rate", "Discount as a fraction."),
    C("unit_cost_to_price_ratio", "Unit supply cost divided by unit price. Above 1 means sold at a loss."),
    C("gross_margin_rate", "Gross margin divided by net revenue."),
    C("log_extended_price", "Natural log of 1 plus the extended price."),
    C("days_order_to_ship", "Days from order to shipment. Negative means shipped before it was ordered."),
    C("days_ship_to_receipt", "Days from shipment to receipt."),
)
assert tuple(c.name for c in FEATURE_COLUMNS) == FEATURES

LABEL_COLUMNS = (
    C("is_injected", "True when the row was perturbed on purpose to create a known anomaly."),
    C("anomaly_type", "Which anomaly was injected, null for unchanged rows."),
)

ALERT_RATE_SQL = """
SELECT flag_rate
FROM (SELECT AVG(CAST(is_anomaly AS DOUBLE)) AS flag_rate FROM {catalog}.ml.order_line_anomaly_scores)
WHERE flag_rate > 0.05
"""

SCORES_COMPLETE_SQL = """
SELECT fct_rows, scored_rows
FROM (
  SELECT
    (SELECT COUNT(*) FROM {catalog}.gold.fct_order_lines) AS fct_rows,
    (SELECT COUNT(*) FROM {catalog}.ml.order_line_anomaly_scores) AS scored_rows
)
WHERE fct_rows != scored_rows
"""

INJECTED_PRESENT_SQL = """
SELECT injected FROM (
  SELECT COUNT_IF(is_injected) AS injected FROM {catalog}.ml.anomaly_eval_set
) WHERE injected = 0
"""

ML = [
    Table(
        "order_line_features",
        "ml",
        "Model features for every real order line, computed from Gold. One row per order line.",
        (C("order_line_id", "Order line the features describe."),) + FEATURE_COLUMNS,
        (unique("order_line_id"), not_null("order_line_id")),
    ),
    Table(
        "anomaly_eval_set",
        "ml",
        "Labelled evaluation set: a sample of real order lines with a small share perturbed "
        "into known anomalies. Used only to measure the detectors; never joined to Gold.",
        (C("order_line_id", "Order line the row was sampled from."),) + FEATURE_COLUMNS + LABEL_COLUMNS,
        (
            unique("order_line_id"),
            accepted_values("anomaly_type", ANOMALY_TYPES),
            custom("has_injected_rows", INJECTED_PRESENT_SQL),
        ),
    ),
    Table(
        "anomaly_eval_scores",
        "ml",
        "Scores of every detector on the labelled evaluation set, from the latest training run.",
        (
            C("order_line_id", "Order line the row was sampled from."),
            *LABEL_COLUMNS,
            C("detector", "Detector that produced the score."),
            C("anomaly_score", "Anomaly score, higher is more unusual."),
            C("is_flagged", "True when the score is at or above the detector's alert threshold."),
        ),
        (unique_combination(["order_line_id", "detector"]),),
    ),
    Table(
        "anomaly_model_metrics",
        "ml",
        "Evaluation metrics of every detector in every training run (long format, appended).",
        (
            C("job_run_id", "Job run that trained the detectors."),
            C("trained_at", "When the training ran."),
            C("detector", "Detector name."),
            C("mlflow_run_id", "MLflow run with the parameters, metrics and model."),
            C("metric", "Metric name, for example average_precision."),
            C("value", "Metric value."),
            C("is_champion", "True for the detector registered as champion in this run."),
        ),
        (not_null("detector"), not_null("metric")),
    ),
    Table(
        "order_line_anomaly_scores",
        "ml",
        "Anomaly score for every real order line from the champion model. Lines with "
        "is_anomaly = true form the review queue (see ml.v_anomaly_review).",
        (
            C("order_line_id", "Scored order line."),
            C("anomaly_score", "Anomaly score, higher is more unusual."),
            C("is_anomaly", "True when the score is at or above the champion's alert threshold."),
            C("top_feature", "Feature that deviates most from normal: the reason to review."),
            C("model_name", "Registered model in Unity Catalog."),
            C("model_version", "Model version that produced the score."),
            C("scored_at", "When the line was scored."),
        ),
        (
            unique("order_line_id"),
            not_null("order_line_id"),
            not_null("anomaly_score"),
            relationships("order_line_id", "gold.fct_order_lines", "order_line_id"),
            custom("assert_every_line_scored", SCORES_COMPLETE_SQL),
            custom("assert_flag_rate_below_5pct", ALERT_RATE_SQL),
        ),
    ),
]

# --------------------------------------------------------------------------- #
# Governance reference tables (loaded from seeds/*.csv)
# --------------------------------------------------------------------------- #

GOVERNANCE = [
    Table(
        "taxonomy_terms",
        "governance",
        "Business taxonomy: hierarchies and controlled vocabularies used in Gold.",
        (
            C("taxonomy", "Name of the taxonomy."),
            C("level", "Level in the hierarchy, 1 is the top."),
            C("term", "The term."),
            C("parent_term", "Parent term, empty at the top level."),
            C("definition", "What the term means."),
        ),
    ),
    Table(
        "ontology_concepts",
        "governance",
        "Business concepts and the Gold table that implements each one.",
        (
            C("concept", "Business concept."),
            C("definition", "What the concept means."),
            C("gold_model", "Gold table that holds the concept."),
        ),
    ),
    Table(
        "ontology_relations",
        "governance",
        "Relations between business concepts, with cardinality and source table.",
        (
            C("subject", "Concept the relation starts from."),
            C("relation", "Verb that links the two concepts."),
            C("object", "Concept the relation points to."),
            C("cardinality", "One to one, one to many, many to one or many to many."),
            C("source_model", "Silver table where the relation is defined."),
        ),
    ),
]

TABLES: dict[str, Table] = {t.name: t for t in BRONZE + SILVER + GOLD + ML + GOVERNANCE}


def get_table(name: str) -> Table:
    return TABLES[name]


def tables_in_layer(layer: str) -> list[Table]:
    return [t for t in TABLES.values() if t.layer == layer]
