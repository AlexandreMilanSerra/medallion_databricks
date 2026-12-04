# Databricks notebook source
# MAGIC %md
# MAGIC # Setup
# MAGIC First task of every run. Everything here is idempotent:
# MAGIC 1. Checks that the catalog exists. It is created once by an admin with
# MAGIC    `setup/00_catalogs_and_grants.sql`, because creating catalogs needs metastore rights
# MAGIC    that the job identity should not have.
# MAGIC 2. Creates the schemas (`bronze`, `silver`, `gold`, `semantic`, `governance`, `dq_failures`).
# MAGIC 3. Creates the PII mask function `governance.mask_pii`.
# MAGIC 4. Loads the taxonomy and ontology seeds from `seeds/*.csv` into `governance`.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../../src"))

import pandas as pd

from medallion.governance import create_schemas, mask_function_sql
from medallion.params import get_param, identifier
from medallion.writer import write_table

catalog = identifier(get_param(dbutils, "catalog", "tpch_dev"))
pii_reader_group = identifier(get_param(dbutils, "pii_reader_group", "data_engineers"))

# COMMAND ----------

catalogs = {row[0] for row in spark.sql("SHOW CATALOGS").collect()}
if catalog not in catalogs:
    raise RuntimeError(
        f"Catalog {catalog!r} does not exist or is not visible to this identity. "
        "Run setup/00_catalogs_and_grants.sql as an admin first."
    )

create_schemas(spark, catalog)
spark.sql(mask_function_sql(catalog, pii_reader_group))

# COMMAND ----------

SEEDS_DIR = os.path.abspath("../../seeds")

for seed in ("taxonomy_terms", "ontology_concepts", "ontology_relations"):
    # keep_default_na=False keeps empty strings (for example a top-level parent_term)
    pdf = pd.read_csv(os.path.join(SEEDS_DIR, f"{seed}.csv"), keep_default_na=False)
    write_table(spark.createDataFrame(pdf), seed, catalog)
    print(f"Loaded {len(pdf)} rows into {catalog}.governance.{seed}")
