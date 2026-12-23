# Olist E-Commerce Data Lakehouse (Databricks)

An end-to-end Bronze / Silver / Gold lakehouse built on **Databricks Free Edition** with PySpark, Spark SQL and Delta Lake, using the public Olist Brazilian e-commerce dataset (9 CSV files, about 1.55M raw rows, 99K orders).

## Architecture

```mermaid
flowchart LR
    A[9 Olist CSVs<br/>Unity Catalog Volume] --> B[Bronze<br/>raw Delta tables<br/>all strings + metadata]
    B --> C[Silver<br/>typed, cleaned,<br/>deduplicated]
    C --> D[Gold<br/>star schema +<br/>aggregates]
    D --> E[Data quality<br/>47 rules]
    D --> F[Spark SQL analysis]
    D --> G[Power BI<br/>3-page dashboard]
    H[3 simulated batches] --> I[Delta MERGE<br/>incremental silver] --> C
```

Orchestrated by a Databricks Job with 7 serverless notebook tasks in a chain:
`01_bronze_ingestion` -> `02_silver_dimensions` -> `03_silver_facts` -> `04_gold_core` -> `05_gold_aggregates` -> `08_gold_extensions` -> `11_data_quality`.

![Job run](screenshots/01_job_run.png)

## Data flow

| Layer | What happens |
|---|---|
| Bronze | CSVs read as-is into Delta tables. All columns are strings, plus `_source_file` and `_ingested_at`. |
| Silver | Typed with `try_cast`, trimmed, deduplicated, invalid rows filtered. Referential checks show 0 orphans. Geolocation is reduced to one row per zip prefix (Brazil bounds). |
| Gold | Star schema (5 dimensions, 3 facts) and 4 aggregate tables for analytics and BI. |

Gold totals: item revenue 13,591,643.70; freight 2,251,909.54; payments 16,008,872.12. Excluding canceled and unavailable orders: 98,207 orders, revenue 13.49M, average order value 137.41, average review score 4.09.

![Catalog](screenshots/02_catalog_tables.png)
![Table description](screenshots/03_table_description.png)

## Table dictionary

| Layer | Table | Rows | Description |
|---|---|---:|---|
| bronze | category_translation | 71 | Raw category_translation CSV as strings with source file and ingestion timestamp |
| bronze | customers | 99,441 | Raw customers CSV as strings with source file and ingestion timestamp |
| bronze | geolocation | 1,000,163 | Raw geolocation CSV as strings with source file and ingestion timestamp |
| bronze | order_items | 112,650 | Raw order_items CSV as strings with source file and ingestion timestamp |
| bronze | order_items_inc | 113,795 | Simulated incremental batches of order items appended raw with batch_id (includes replayed rows) |
| bronze | order_payments | 103,886 | Raw order_payments CSV as strings with source file and ingestion timestamp |
| bronze | order_reviews | 99,224 | Raw order_reviews CSV as strings with source file and ingestion timestamp |
| bronze | orders | 99,441 | Raw orders CSV as strings with source file and ingestion timestamp |
| bronze | orders_inc | 100,441 | Simulated incremental batches of orders appended raw with batch_id (includes 1,000 replayed rows) |
| bronze | products | 32,951 | Raw products CSV as strings with source file and ingestion timestamp |
| bronze | sellers | 3,095 | Raw sellers CSV as strings with source file and ingestion timestamp |
| silver | customers | 99,441 | Cleaned, typed and deduplicated customers |
| silver | geolocation | 19,010 | Cleaned, typed and deduplicated geolocation |
| silver | order_items | 112,650 | Cleaned, typed and deduplicated order_items |
| silver | order_items_inc | 112,650 | Order items built with Delta MERGE from 3 simulated batches; reconciles to silver.order_items |
| silver | order_payments | 103,886 | Cleaned, typed and deduplicated order_payments |
| silver | order_reviews | 99,224 | Cleaned, typed and deduplicated order_reviews |
| silver | orders | 99,441 | Cleaned, typed and deduplicated orders |
| silver | orders_inc | 99,441 | Orders built with Delta MERGE from 3 simulated batches; reconciles to silver.orders |
| silver | pipeline_run_log | 6 | Per-batch MERGE log: source rows, inserted, updated, unchanged duplicates |
| silver | products | 32,951 | Cleaned, typed and deduplicated products (with English category) |
| silver | sellers | 3,095 | Cleaned, typed and deduplicated sellers |
| gold | agg_category_performance | 74 | Orders, items sold, revenue, average price and freight per English product category |
| gold | agg_monthly_sales | 24 | Monthly orders, customers, revenue, freight, average order value and review score |
| gold | agg_seller_performance | 3,053 | Orders, items sold, revenue and average review score per seller |
| gold | agg_state_summary | 27 | Customers, orders, revenue, delivery days, late delivery percent and review score per state |
| gold | dim_customers | 99,441 | One row per customer_id: city, state, zip prefix, lat/lng |
| gold | dim_date | 800 | Calendar table from first purchase date to last estimated delivery date |
| gold | dim_geography | 19,010 | One row per zip prefix: average lat/lng, city, state, Brazilian region |
| gold | dim_products | 32,951 | One row per product_id: Portuguese and English category, dimensions, weight |
| gold | dim_sellers | 3,095 | One row per seller_id: city, state, zip prefix, lat/lng |
| gold | dq_results | 47 | Data quality rule results (PASS, WARN or FAIL) from notebook 11 |
| gold | fact_order_items | 112,650 | One row per order item: product, seller, customer, price, freight, item total |
| gold | fact_orders | 99,441 | One row per order: status, timestamps, totals, review score, delivery days and delay, is_late flag |
| gold | fact_payments | 103,886 | One row per payment: type, installments, value, order status |

## Simulated incremental loading

Olist is a static dataset, so incremental ingestion is **simulated**. This is not streaming, Auto Loader or CDC.

- Orders were split into 3 batches by purchase month, and 1,000 orders were replayed in batch 3.
- Each batch was appended raw to `bronze.orders_inc` / `bronze.order_items_inc`, then upserted into silver with **Delta MERGE**.
- MERGE skipped the 1,000 duplicate orders and 1,145 duplicate items. The result reconciles to `silver.orders` and `silver.order_items` with 0 differing rows.

![Merge log](screenshots/05_merge_log.png)

## Data quality

47 rules in `11_data_quality`, results stored in `gold.dq_results`: **44 PASS, 3 WARN, 0 FAIL**. The job fails if any rule fails.

| WARN rule | Rows |
|---|---:|
| payment_installments >= 1 | 2 |
| delivered_ts not before carrier_ts | 23 |
| delivered orders have delivered_ts | 8 |

![Data quality](screenshots/04_data_quality.png)
![DQ summary](screenshots/04b_dq_summary.png)

## Delta Lake features

Demonstrated on a scratch table: `DESCRIBE HISTORY`, time travel, `RESTORE`, schema enforcement (an extra column was rejected) and schema evolution with `mergeSchema`.

![Delta history](screenshots/06_delta_history.png)

## Query optimization

A 3-table join (fact_order_items, fact_orders, dim_products) ran in about 1.4 s warm, versus about 0.6 s on the pre-aggregated `agg_category_performance`, with identical results. The plan uses Photon, 2 broadcast hash joins and a filter pushdown on `order_status`.

![Query plan](screenshots/07_query_plan.png)

## Lineage

Unity Catalog captures table lineage automatically (silver tables -> `gold.fact_orders` -> aggregates).

![Lineage](screenshots/08_lineage.png)

## Spark SQL analysis

`06_sql_analysis` has 6 queries: month-over-month revenue (LAG), category revenue share, top sellers, late delivery by state, review score for late vs on-time orders, and repeat customers.

## Free Edition limitations

- Serverless compute only, one 2X-Small SQL warehouse.
- No Git folders: notebooks were exported manually as `.py` files.
- No streaming or Auto Loader is used in this project.

## Repository layout

```
notebooks/     00_setup .. 13_documentation (.py source exports)
screenshots/   job run, catalog, data quality, MERGE log, Delta history, query plan, lineage, Power BI pages
README.md
```

## Setup and run

1. Create a Databricks Free Edition workspace.
2. Download the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle.
3. Run `00_setup` to create the schemas `bronze`, `silver`, `gold` and the volume `workspace.bronze.raw_files`.
4. Upload the 9 CSVs to `/Volumes/workspace/bronze/raw_files/olist/` (Catalog -> workspace -> bronze -> raw_files -> Upload to this volume).
5. Create a Job with notebook tasks in order: 01, 02, 03, 04, 05, 08, 11, and run it.
6. Optional: run 06 (analysis), 07 (Delta features), 09 and 10 (simulated incremental load), 12 (query optimization), 13 (documentation).

## Power BI

A 3-page dashboard built in Power BI Desktop (Import mode) on the gold layer through the Databricks SQL warehouse. The model is a star schema with 7 many-to-one relationships; the `agg_*` tables are not used.

**Page 1, Overview:** revenue 13.45M, 97,910 orders, freight 2.23M, average order value 137.37, review score 4.09 and late delivery 6.8%, with monthly revenue, payment type, top categories and top states, and a year slicer. The dashboard covers Jan 2017 to Aug 2018; the few orders from 2016 and Sep 2018 are excluded because those months are nearly empty. Full-dataset totals (13.49M revenue, 98,207 orders) are in the Data flow section.

**Page 2, Customers & Payments:** 94,990 unique customers, 2,888 repeat customers (3.0% repeat rate), customers by state, payment value by installments and monthly unique customers.

**Page 3, Delivery Performance:** 12.5 days average delivery, 6,535 late orders out of 96,478 delivered, late delivery % by state (AL, MA and SE are highest), and review score on time (4.2) against late (2.3).

![Overview](screenshots/09_pbi_overview.png)
![Customers and Payments](screenshots/10_pbi_customers.png)
![Delivery](screenshots/11_pbi_delivery.png)

## Data source

Olist Brazilian E-Commerce Public Dataset (Kaggle).
