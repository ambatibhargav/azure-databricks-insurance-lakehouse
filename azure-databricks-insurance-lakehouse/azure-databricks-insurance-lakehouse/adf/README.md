# Azure Data Factory template

`pipeline_insurance_lakehouse.json` is an **orchestration template**, not a
deployed pipeline. It shows the standard Azure pattern:

1. ADF Copy activities land source files into ADLS Gen2 (parallel, with retries).
2. A `DatabricksJob` activity triggers the Lakeflow Job defined in
   `../databricks.yml` / `../resources/jobs.yml`, passing the batch date.
3. All transformation logic stays in Databricks/PySpark in this repo — ADF
   does not contain business rules.

To use it you would create, in your own Azure subscription:

- Linked services: ADLS Gen2 and Azure Databricks, both via **managed
  identity** (no keys in JSON, no secrets in git).
- Datasets `ds_source_*_csv` / `ds_landing_*_csv` pointing at your containers.
- A schedule trigger (e.g. daily 05:30 Europe/London, before the 06:00 job
  window) — or let ADF be the only scheduler and pause the Databricks one.

Honest status: this JSON is validated for syntax only. It has not been
deployed against a live ADF instance as part of this portfolio project.
