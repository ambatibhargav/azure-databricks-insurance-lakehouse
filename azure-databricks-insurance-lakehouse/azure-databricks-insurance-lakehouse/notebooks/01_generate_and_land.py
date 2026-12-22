# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Generate synthetic data and land it
# MAGIC Run in Databricks Free Edition after cloning this repo as a Git Folder.
# MAGIC Creates the catalog/schemas/volume (if your workspace allows it) and
# MAGIC writes synthetic CSVs to the landing volume. All data is invented.

# COMMAND ----------

import sys

# Make the src/ layout importable from the Git Folder checkout.
sys.path.insert(0, "/Workspace/Repos/<your-user>/azure-databricks-insurance-lakehouse/src")

from insurance_lakehouse import synthetic  # noqa: E402

CATALOG = "insurance_dev"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS insurance_dev;
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.gold;
# MAGIC CREATE SCHEMA IF NOT EXISTS insurance_dev.quarantine;
# MAGIC CREATE VOLUME IF NOT EXISTS insurance_dev.bronze.landing;

# COMMAND ----------

data = synthetic.generate(n_policies=500, seed=42)
for entity, rows in data.items():
    df = spark.createDataFrame(rows)  # noqa: F821 - spark is provided by Databricks
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(f"{LANDING}/{entity}")
    )
    print(entity, len(rows), "rows ->", f"{LANDING}/{entity}")
