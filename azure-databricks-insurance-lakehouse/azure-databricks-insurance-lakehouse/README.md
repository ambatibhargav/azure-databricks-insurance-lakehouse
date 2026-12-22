# Azure Databricks Insurance Lakehouse

A flagship ELT **medallion lakehouse** (Bronze → Silver → Gold) for synthetic
insurance policies, claims and payments — built with **Azure Databricks,
Delta Lake, PySpark, Unity Catalog, Azure Data Factory orchestration and
GitHub Actions CI**.

By **Bhargav Ambati** — UK Data Engineer (6+ years; Azure Databricks, ADF,
PySpark, Delta Lake, data quality & governance).

> **Data disclaimer:** every record in this repo is synthetic and generated
> by [`synthetic.py`](src/insurance_lakehouse/synthetic.py) with a fixed seed.
> No real customers, no employer data, no secrets.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Sources (synthetic)"]
        SRC["Policy / claims /<br/>payments CSVs"]
    end
    subgraph Azure["Azure"]
        ADF["Azure Data Factory<br/>Copy + trigger (template)"]
        ADLS["ADLS Gen2 landing<br/>(UC Volume in Free Edition)"]
    end
    subgraph DBX["Azure Databricks — Unity Catalog + Delta Lake"]
        BRONZE["🥉 Bronze<br/>raw, append-only<br/>+ ingestion metadata"]
        SILVER["🥈 Silver<br/>typed, deduped, DQ-passed<br/>Delta MERGE upserts"]
        QUAR["⚠️ Quarantine<br/>failed rows +<br/>violated rule names"]
        GOLD["🥇 Gold<br/>product_month_kpis<br/>region_summary"]
        DIM["🥇 dim_policy<br/>SCD Type 2 history"]
    end
    BI["SQL / BI<br/>loss ratio, GWP,<br/>claim frequency"]

    SRC --> ADF --> ADLS --> BRONZE
    BRONZE -->|"cleanse + DQ rules"| SILVER
    BRONZE -->|"rule failures"| QUAR
    SILVER --> GOLD
    SILVER -->|"hash-change MERGE"| DIM
    GOLD --> BI
    DIM --> BI
```

**Orchestration:** Lakeflow Jobs (Databricks Asset Bundle in
[`databricks.yml`](databricks.yml), alternative in
[`resources/jobs.yml`](resources/jobs.yml)), optionally triggered by ADF
([`adf/`](adf/)). **CI:** GitHub Actions lint + tests + template validation
([`.github/workflows/ci.yml`](.github/workflows/ci.yml)).

### Design decisions worth talking about

| Decision | Why |
|---|---|
| Business rules in **pure Python**, Spark as a thin wrapper | Rules are unit-tested in CI in milliseconds with no cluster; Spark code mirrors the tested spec |
| **Quarantine, never drop** | Bad rows land with the names of the rules they broke — stewards can triage, reject rate is auditable |
| **Delta MERGE everywhere** in Silver/Gold | Idempotent: re-running a batch (retry, backfill) never duplicates rows |
| **SCD2 `dim_policy`** with row-hash change detection | "What was the policy status/premium on the day of the claim?" is answerable |
| Bronze append-only + ingestion metadata | Replayable source of truth; any Silver row traces to its source file/batch |
| Referential DQ (claims/payments → valid policies) | Orphans are quarantined, not silently joined away in Gold |
| Config via env/job parameters, **no secrets in git** | Key Vault + secret scopes in Azure; placeholders only in this repo |

---

## What's in here

```
├── src/insurance_lakehouse/
│   ├── synthetic.py      # deterministic synthetic data generator (seeded)
│   ├── quality.py        # DQ rules + quarantine split + de-duplication
│   ├── transforms.py     # Bronze->Silver cleansing (pure Python)
│   ├── scd2.py           # SCD2 merge + idempotent upsert logic
│   ├── kpis.py           # Gold KPI aggregates (loss ratio, GWP, ...)
│   ├── config.py         # env-based config, Unity Catalog table names
│   ├── cli.py            # local generate / run-local demo harness
│   └── spark/            # PySpark/Delta wrappers (bronze, silver, gold,
│                         #   merge, pipeline entry point for Lakeflow Jobs)
├── sql/                  # Gold marts, KPI queries, DQ monitoring queries
├── notebooks/            # Databricks Free Edition walkthrough (01, 02)
├── databricks.yml        # Asset Bundle: job as code (dev/prod targets)
├── resources/jobs.yml    # Lakeflow Jobs definition (multi-task DAG)
├── adf/                  # ADF pipeline JSON template + notes
├── config/               # example config / .env (placeholders, no secrets)
├── tests/                # pytest/unittest — no Spark required
└── .github/workflows/    # CI: ruff + pytest + JSON/YAML validation + smoke run
```

**Gold KPIs:** gross written premium, incurred claims (rejected excluded),
**loss ratio**, claim frequency, average claim, payment collection rate —
by inception month × product (cohort view), plus a region summary and
accident-month queries in [`sql/kpi_queries.sql`](sql/kpi_queries.sql).

---

## Run it locally (2 minutes, no cloud account)

Requires Python 3.10+. Core logic is standard-library only.

```bash
git clone <your-fork-url>/azure-databricks-insurance-lakehouse.git
cd azure-databricks-insurance-lakehouse
pip install -e ".[dev]"          # pytest + ruff (optional for the demo)

# 1. Generate synthetic Bronze CSVs (deterministic, seed 42)
python -m insurance_lakehouse.cli generate --out data/sample --policies 500

# 2. Run Bronze -> Silver -> Gold locally; prints DQ + row-count summary
python -m insurance_lakehouse.cli run-local --input data/sample --out data/output

# 3. Tests
python -m pytest -q              # or: python -m unittest discover -s tests
```

`data/output/` then contains Silver tables, quarantine tables and
`gold_product_month_kpis.csv`. Try corrupting a row in `data/sample/`
(e.g. a negative premium) and re-running — it lands in quarantine with
`premium_not_positive` attached instead of breaking the pipeline.

## Run it on Databricks Free Edition

1. Clone this repo into your workspace as a **Git Folder**.
2. Open `notebooks/01_generate_and_land.py`, fix the `sys.path` line to your
   Git Folder path, and run it — creates `insurance_dev` catalog/schemas/
   landing Volume and writes synthetic CSVs.
3. Run `notebooks/02_run_pipeline.py` — executes the same
   `spark/pipeline.py` entry point the scheduled job uses, then shows the
   Gold KPIs and quarantine tables.
4. Explore with the SQL in `sql/` (Databricks SQL editor).
5. Optional, with the Databricks CLI: `databricks bundle validate -t dev`
   then `databricks bundle deploy -t dev` to create the scheduled job
   (it deploys **paused** — unpause when you're ready).

On Azure (paid workspace), the same code targets ADLS Gen2 via an
`abfss://` landing path and a prod catalog — see the `prod` target in
`databricks.yml` and the ADF template in `adf/`.

---

## Honest status: what's tested vs what's a template

| Piece | Status |
|---|---|
| Synthetic generator, DQ rules, transforms, SCD2, KPIs, CLI | ✅ Unit-tested locally & in CI (no Spark needed) |
| JSON/YAML templates (ADF, bundle, jobs, CI) | ✅ Parse-validated in CI |
| PySpark/Delta wrappers (`spark/`) | 🟡 Written against Databricks Runtime APIs; run via notebooks 01–02 on Free Edition. Not executed against a live cluster as part of this repo's CI (no cluster in CI) |
| ADF pipeline JSON | 🟡 Template with placeholders; not deployed to a live ADF instance |
| Asset Bundle / Jobs YAML | 🟡 Validate/deploy with your own workspace host filled in |

I'd rather label templates as templates than pretend everything ran in
production. The logic that *can* be proven without a cluster, is.

---

## Interview talking points

- **Medallion layering:** Bronze = replayable truth, Silver = trusted &
  conformed, Gold = business-ready. Each layer has one job; failures are
  contained (bad source data never reaches Gold).
- **Idempotency as a first-class property:** Delta MERGE + key/`updated_at`
  de-duplication means retries and backfills are boring — which is the goal.
- **Data quality & governance:** named DQ rules, quarantine with reasons,
  reconciliation queries (Bronze keys = Silver + quarantine), Unity Catalog
  for access control/lineage. This mirrors data-stewardship practice:
  rejects are a workflow, not a log line.
- **SCD2 with hash-based change detection:** cheap change checks in the
  MERGE, exclusive `valid_to`, point-in-time joins for claims analysis.
- **Testability:** separating rules (pure Python) from execution (Spark)
  gives fast CI and a readable spec; the Spark layer is deliberately thin.
- **Cost awareness:** serverless compute, `availableNow` Auto Loader,
  aggregate Gold marts instead of scanning Silver from BI.

### Likely Q&A

**Q: Why not just overwrite Silver each run?**
A: Full overwrite loses late-arriving corrections handling and makes
backfills risky. MERGE upserts are idempotent and incremental; Bronze
retains history if a rebuild is ever needed.

**Q: How do you handle a claim arriving before its policy?**
A: It fails the referential DQ rule and is quarantined with
`policy_id_not_found`. When the policy lands, reprocessing Bronze (or just
the quarantine table) lets it through — nothing is lost.

**Q: Cohort vs accident-month loss ratio?**
A: Cohort (claims attributed to policy inception month) compares like with
like for underwriting; accident-month suits finance/reserving views. Both
are in `sql/kpi_queries.sql`, definitions documented.

**Q: How would this scale to billions of rows?**
A: Auto Loader incremental ingestion, liquid clustering / partitioning on
month+product, incremental Gold MERGE instead of full aggregate refresh,
and expectations (Lakeflow/DLT) for streaming DQ. The layer contracts
don't change.

**Q: How do you stop secrets leaking into git?**
A: No secrets in code/config examples; managed identity for ADF↔Databricks
and ADLS; Key Vault-backed secret scopes for anything else; `.gitignore`
covers `.env`/local config.

**Q: What would you add next?**
A: Lakeflow Declarative Pipeline (DLT) expectations, data-contract tests on
landing files, freshness/volume alerting, and a dbt-style documentation
site for Gold models.

---

## Licence

MIT — see [LICENSE](LICENSE).
