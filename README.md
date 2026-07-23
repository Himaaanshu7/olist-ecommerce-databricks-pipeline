# olist-ecommerce-databricks-pipeline

# Olist E-Commerce Data Pipeline

An end-to-end data engineering pipeline built on **Databricks**, using the **Medallion architecture** (Bronze → Silver → Gold) to transform raw e-commerce data into business-ready analytics — fully orchestrated, quality-checked, and visualized in a live dashboard.

Built on the [Olist Brazilian E-Commerce public dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle) — 9 raw CSV files covering orders, customers, products, sellers, payments, and reviews.

---

## Architecture

```
Raw CSVs (9 files)
        │
        ▼
┌─────────────┐     COPY INTO, idempotent, schema inference
│   BRONZE    │     9 raw Delta tables — untouched, as-is
└─────────────┘
        │
        ▼
┌─────────────┐     Type casting, deduplication (ROW_NUMBER/PARTITION BY),
│   SILVER    │     referential integrity checks, text standardization,
└─────────────┘     data quality gate (fails loudly on bad data)
        │
        ▼
┌─────────────┐     Star schema: 4 dimensions + 1 fact table,
│    GOLD     │     3 business-answer aggregate tables,
└─────────────┘     own data quality gate
        │
        ▼
   Databricks SQL Dashboard (published, 4 visuals)
```

**Orchestration:** All three layers run as a single Databricks Workflow (`ecommerce_pipeline`) with dependency-chained tasks — Silver only runs if Bronze succeeds, Gold only runs if Silver succeeds.

---

## Tech stack

- **Platform:** Databricks (AWS, Unity Catalog enabled)
- **Storage:** Delta Lake
- **Governance:** Unity Catalog (catalog → schema → table/volume hierarchy)
- **Orchestration:** Databricks Workflows (Jobs)
- **Dashboarding:** Databricks SQL Dashboards
- **Languages:** PySpark, SQL

---

## Data model

### Bronze (`ecommerce_project.bronze`)
9 raw tables, loaded via `COPY INTO` — idempotent, safe to re-run, tracks already-loaded files.

### Silver (`ecommerce_project.silver`)
9 cleaned tables. Each follows a consistent pattern:
- Type casting (strings → proper timestamps, decimals, ints)
- Deduplication via `ROW_NUMBER() OVER (PARTITION BY <natural key> ...)`
- Referential integrity enforcement (`INNER JOIN` to drop orphaned rows where appropriate, `LEFT JOIN` + `COALESCE` fallbacks where rows should be preserved)
- Text standardization (`TRIM`, `INITCAP`, `UPPER`)
- A **data quality gate**: an explicit assertion cell that raises an exception and fails the job if row counts hit zero or key fields contain invalid values

### Gold (`ecommerce_project.gold`)
**Star schema:**
- `dim_customers`, `dim_sellers`, `dim_products`, `dim_date` (generated calendar dimension via `sequence()` + `explode()`)
- `fact_order_items` — one row per item sold, foreign keys to every dimension, plus computed measures (`total_item_value`, `delivery_days`, `delivery_days_vs_estimate`)

**Business-answer tables:**
- `monthly_revenue` — revenue and order volume trended by month
- `seller_performance` — revenue and delivery reliability per seller
- `top_products` — revenue and average review score per product category

Same data quality gate pattern as Silver.

---

## Dashboard

Published Databricks SQL Dashboard — **Olist E-Commerce Business Overview** — with 4 visuals:
1. Monthly Revenue Trend (line chart)
2. Top 10 Sellers by Revenue (bar chart)
3. Late Delivery Rate by Seller (bar chart)
4. Top Products by Revenue (bar chart)

https://dbc-be31f098-78aa.cloud.databricks.com/dashboardsv3/01f182ccb620136193b5974ed1dbe6e8/published?o=7474653590185403

---

## Real bugs hit and fixed

Two genuine data engineering problems came up during this build — documented here because debugging them was most of the actual learning.

**1. CSV multiline parsing corruption**
The `reviews` table contains free-text customer comments, some containing literal line breaks. The initial `COPY INTO` didn't account for this, so Spark's CSV reader treated embedded newlines as row boundaries — silently shifting columns sideways for affected rows (comment fragments ended up in `order_id`, timestamps ended up in `review_score`). Diagnosed by inspecting rows where `review_score` fell outside the valid 1–5 range, and fixed by adding `multiLine`, `quote`, and `escape` options to the ingestion's `FORMAT_OPTIONS`.

**2. Duplicate ingestion / schema merge conflict**
After patching the `reviews` bug with a dedicated fix cell, the *original* ingestion loop still also loaded `reviews` (with the old broken settings) earlier in the same notebook. Running the full pipeline end-to-end — rather than individual cells manually — caused both ingestions to run in sequence, and Delta's `mergeSchema` couldn't reconcile the conflicting inferred schemas (`STRING` vs `INT` for `review_score`), throwing `DELTA_FAILED_TO_MERGE_FIELDS`. Fixed by removing `reviews` from the main loop entirely and keeping exactly one, correctly-configured ingestion path — plus reordering cells so the fix ran *before* any verification step referenced the table.

**Lesson:** both bugs were invisible when testing cells manually and out of order, and only surfaced when the pipeline ran linearly, top to bottom, as a real job. This is exactly why testing full end-to-end runs — not just individual cells — matters.

---

## Data quality gates

Both Silver and Gold layers include an explicit quality-check cell that runs after transformations complete. For each table, it checks for null keys, invalid values (e.g. review scores outside 1–5), and empty tables — and if any check fails, it raises an exception that fails the Databricks job task, preventing downstream layers from running on top of bad data.

```python
if failures:
    raise Exception("DATA QUALITY CHECK FAILED:\n" + "\n".join(failures))
```

---

## Project structure

```
notebooks/
├── 01_bronze_ingestion.py       # Raw CSV → Bronze Delta tables (COPY INTO)
├── 02_silver_transformation.py  # Cleaning, dedup, validation + quality gate
└── 03_gold_transformation.py    # Star schema, aggregates + quality gate
```

---

## How to run

1. Create a Unity Catalog catalog `ecommerce_project` with `bronze`, `silver`, `gold` schemas
2. Download the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and upload the 9 CSVs to a Volume at `ecommerce_project.bronze.raw_files`
3. Import the 3 notebooks into a Databricks workspace
4. Create a Databricks Workflow with 3 tasks (Bronze → Silver → Gold), each depending on the previous
5. Run the job

---

## Future improvements

- [ ] Migrate ingestion to Delta Live Tables with declarative `expect_or_fail` expectations
- [ ] Add CDC/incremental merge logic instead of full-table Gold rebuilds
- [ ] Slowly Changing Dimension (SCD Type 2) on `dim_customers`
- [ ] CI/CD via Databricks Asset Bundles + GitHub Actions
- [ ] Scheduled trigger for fully automated daily runs

---

## Author

Built by Himanshu Mishra as a hands-on Databricks data engineering project.
