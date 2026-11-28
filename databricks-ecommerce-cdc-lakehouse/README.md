# Streaming CDC Lakehouse on Databricks

An end-to-end, **production-style** data pipeline for an e-commerce company, built with
**Lakeflow Declarative Pipelines (Delta Live Tables)**, **Auto Loader**, **Unity Catalog** and
**Databricks Asset Bundles**, with unit tests and GitHub Actions CI.

Three source systems (CRM, product catalogue, web shop) deliver messy data — duplicates,
late events, out-of-order updates, invalid rows and schema drift. The pipeline turns it into
trustworthy, history-aware analytics tables.

![CI](https://github.com/fauskd/databricks-ecommerce-cdc-lakehouse/actions/workflows/ci.yml/badge.svg)

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC[Landing volume - JSON]
        C[customers CDC]
        P[products CDC]
        O[orders events]
    end

    subgraph BRONZE[Bronze - Auto Loader]
        BC[bronze_customers]
        BP[bronze_products]
        BO[bronze_orders]
    end

    subgraph SILVER[Silver - quality + CDC]
        DC[silver_dim_customers<br/>SCD Type 2]
        DP[silver_dim_products<br/>SCD Type 1]
        FO[silver_fact_orders<br/>deduplicated]
        Q[silver_orders_quarantine]
    end

    subgraph GOLD[Gold - materialized views]
        GE[gold_orders_enriched<br/>point-in-time join]
        GR[gold_daily_revenue]
        GL[gold_customer_ltv]
        GQ[gold_data_quality_summary]
    end

    C --> BC --> DC
    P --> BP --> DP
    O --> BO --> FO
    BO --> Q
    DC --> GE
    DP --> GE
    FO --> GE --> GR
    DC --> GL
    FO --> GL
    Q --> GQ
```

## What this project demonstrates

| Skill | Where |
|---|---|
| Incremental ingestion with **Auto Loader**, schema hints, schema evolution (`_rescued_data`) | `src/pipeline/bronze.py` |
| Generating tables dynamically with a factory function | `src/pipeline/bronze.py` |
| **CDC** processing with `apply_changes` (inserts, updates, deletes, out-of-order events) | `src/pipeline/silver.py` |
| **SCD Type 2** (full history) and **SCD Type 1** dimensions | `src/pipeline/silver.py` |
| **Data-quality expectations**: drop vs. warn, plus a **quarantine** table with the failed rule names | `silver.py`, `ecom_lakehouse/rules.py` |
| **Streaming deduplication** with watermarks (`dropDuplicatesWithinWatermark`) | `silver.py` |
| **Point-in-time join** against an SCD2 dimension | `src/pipeline/gold.py` |
| Liquid clustering (`cluster_by`) | `silver_fact_orders` |
| Reusable, **unit-tested** PySpark code kept separate from pipeline code | `src/ecom_lakehouse/`, `tests/` |
| **Infrastructure-as-code** with Asset Bundles (dev/prod targets, job + pipeline) | `databricks.yml`, `resources/` |
| **CI/CD**: lint + tests on every push, manual deploy workflow | `.github/workflows/` |
| Pipeline observability via the **event log** | `src/analysis/explore.sql` |

## Project structure

```
.
├── databricks.yml                 # Asset Bundle: variables + dev/prod targets
├── resources/
│   ├── pipeline.yml               # Lakeflow pipeline (serverless, triggered)
│   └── jobs.yml                   # Job: setup -> generate data -> refresh pipeline
├── src/
│   ├── setup/00_setup.py          # Creates schema + landing volume
│   ├── data_generator/
│   │   └── generate_events.py     # Synthetic CRM / catalogue / shop data with realistic mess
│   ├── pipeline/
│   │   ├── bronze.py              # Auto Loader streaming tables
│   │   ├── silver.py              # DQ, CDC, SCD1/SCD2, dedup, quarantine
│   │   └── gold.py                # Business materialized views
│   ├── ecom_lakehouse/            # Pure PySpark package (tested locally)
│   │   ├── rules.py               # All data-quality rules in one place
│   │   └── transforms.py          # Normalisation + DQ helpers
│   └── analysis/explore.sql       # Validation & exploration queries
├── tests/                         # pytest + local Spark
└── .github/workflows/             # CI (lint + tests) and manual deploy
```

## The messy data the pipeline handles

Every batch from `generate_events.py` deliberately contains:

- **Duplicates** — ~2% of orders are re-sent (at-least-once delivery) → removed in silver
- **Late events** — ~2% of orders arrive up to 12 hours late → still accepted (watermark is 1 day)
- **Out-of-order CDC** — an older customer update arrives after a newer one → `sequence_by` ignores it
- **Deletes** — closed customer accounts → the SCD2 version is closed, gold LTV excludes them
- **Invalid rows** (~3%) — null keys, negative quantity/price, unknown channel, null timestamp → quarantined
- **Messy formatting** — extra spaces, mixed case → normalised
- **Schema drift** — a new `coupon_code` field from the 2nd batch on → captured in `_rescued_data`, no failure

## Quick start

Works on **Databricks Free Edition** (serverless + Unity Catalog). Default catalog: `workspace`.

### Option A — Databricks CLI + Asset Bundles (recommended)

```bash
# 1. Install the CLI and log in
#    https://docs.databricks.com/dev-tools/cli/install.html
databricks auth login --host https://<your-workspace>.cloud.databricks.com

# 2. Put your workspace URL in databricks.yml (both targets)

# 3. Deploy and run
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run ecom_cdc_job -t dev
```

Run the job **2–3 times**. The first run creates the initial snapshot; later runs produce
updates, deletes and schema drift, so you can watch SCD2 history build up.

### Option B — Workspace UI only

1. In Databricks: **Workspace → Create → Git folder** and paste this repo's URL.
2. Run `src/setup/00_setup.py`, then `src/data_generator/generate_events.py`.
3. **Jobs & Pipelines → Create → ETL pipeline**: add the three files in `src/pipeline/`,
   set catalog `workspace`, schema `ecom_lakehouse`, and add two configuration keys:
   - `bundle.sourcePath` = `/Workspace/Users/<you>/<repo-folder>/src`
   - `landing_path` = `/Volumes/workspace/ecom_lakehouse/landing`
4. Start the pipeline. Re-run the generator and the pipeline to add new batches.

### Run the tests locally

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt                  # needs Java 11 or 17 for Spark
ruff check .
pytest -v
```

## Check the results

Open `src/analysis/explore.sql` in the SQL editor. It contains queries to:

- follow row counts from bronze → silver → quarantine → gold
- see a customer's full SCD2 history (`__START_AT`, `__END_AT`)
- prove the point-in-time join (orders keep the city the customer lived in *at order time*)
- confirm zero duplicate `order_id`s
- inspect schema drift in `_rescued_data`
- read expectation pass/fail metrics from the pipeline **event log**

## Design decisions

- **Rules live in one Python module.** The pipeline uses them as expectations; the quarantine
  table uses the same rules to explain *why* a row failed. Tests guarantee every row lands in
  exactly one of the two.
- **Null-safe rules.** In SQL `NULL > 0` is `NULL`, not `FALSE`. Every rule is wrapped in
  `COALESCE(..., FALSE)` so a missing value always counts as a failure.
- **Customers are SCD2, products SCD1.** Analysts need to know where a customer lived when they
  ordered (regional revenue must not shift when someone moves); for products only the
  current catalogue matters.
- **Transformation logic is outside the pipeline files**, so it can be tested in seconds
  in CI without a Databricks cluster.

## Ideas to extend it (practice tasks)

1. Track product **price history** with SCD2 and compute revenue at the price valid at order time.
2. Add a `gold_cohort_retention` table (monthly cohorts by first order).
3. Replace the generator with a real feed: Kafka / Event Hubs, or files in your own S3 bucket.
4. Add a **Lakeview / AI/BI dashboard** on the gold tables and include it in the bundle.
5. Add an integration test job that runs the pipeline on a tiny fixed dataset and asserts row counts.
6. Use **Unity Catalog row filters / column masks** to hide customer emails from analysts.

## Tech stack

Databricks · Lakeflow Declarative Pipelines (DLT) · Auto Loader · Delta Lake · Unity Catalog ·
PySpark · Spark SQL · Databricks Asset Bundles · GitHub Actions · pytest · ruff

## Author

**Sajal Kumar Das** — Data Analyst · [github.com/fauskd](https://github.com/fauskd)
