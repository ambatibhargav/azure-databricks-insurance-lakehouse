# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Run Bronze -> Silver -> Gold and inspect the results
# MAGIC Same entry point the Lakeflow Job runs (`spark/pipeline.py`), called
# MAGIC interactively so you can explore each layer afterwards.

# COMMAND ----------

import sys
from datetime import date

sys.path.insert(0, "/Workspace/Repos/<your-user>/azure-databricks-insurance-lakehouse/src")

from insurance_lakehouse.config import LakehouseConfig  # noqa: E402
from insurance_lakehouse.spark import pipeline  # noqa: E402

config = LakehouseConfig()  # dev defaults: insurance_dev catalog
counts = pipeline.run(spark, config, batch_id=date.today().isoformat())  # noqa: F821
print(counts)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Headline Gold KPIs
# MAGIC SELECT * FROM insurance_dev.gold.product_month_kpis ORDER BY month, product;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Anything quarantined? (Expect zero rows on clean synthetic data.
# MAGIC -- Try corrupting a landing CSV and re-running to see DQ in action.)
# MAGIC SELECT * FROM insurance_dev.quarantine.policies;
